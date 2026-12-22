# Reliability Model — Eventboat

**Companion to [architecture-review.md](architecture-review.md).** This
document defines the four distinct reliability concepts the engine implements,
then walks the ten required failure scenarios against (a) the current
implementation and (b) the proposed *source-native durability* mode from
[simplification-proposal.md](simplification-proposal.md). Every scenario names
its failure window, its required guarantee, and whether extra machinery is
justified.

---

## 1. The four concepts, separated

These are frequently conflated in the code's own comments; the separation is
the backbone of every judgment below.

| # | Concept | Definition | Implemented by | Durability |
|---|---|---|---|---|
| 1 | **Message execution completion** | Every required branch of a message reached a terminal state (committed, dead-lettered, or filtered) | `commitTracker` outstanding counts → contiguous-prefix sweep ([commit.go:196](../../internal/engine/commit.go:196)) | none — in-memory |
| 2 | **Durable persistence** | The completion position is recorded such that a restart will not redo work / will know where to resume | checkpoint write ([engine.go:537](../../internal/engine/engine.go:537)); source state write ([sourcecommit.go:118](../../internal/engine/sourcecommit.go:118)) | SQLite |
| 3 | **Source acknowledgement** | The upstream system is told the message(s) may be reclaimed — Kafka offsets, file bytes, SQL cursor | `Source.Commit` side effects ([sourcecommit.go:114](../../internal/engine/sourcecommit.go:114)) | source-specific (broker, or #2) |
| 4 | **Safe data cleanup** | Local copies of terminal data may be deleted without affecting 1–3 | spool retention ([engine.go:564](../../internal/engine/engine.go:564)), DLQ retention ([engine.go:591](../../internal/engine/engine.go:591)), job-run retention ([jobs.go:725](../../internal/jobs/jobs.go:725)) | SQLite |

Two orderings are load-bearing today:

- **1 → 3**: a source is only acked for messages whose execution completed
  (the frontier handed to `Source.Commit` is the tracker's contiguous
  committed prefix). This is invariant 7 for cursor sources and the
  contiguous-offset rule for Kafka.
- **1 → 2 → 4**: the checkpoint is only advanced over completed messages
  (invariant 2), and the spool is only trimmed below *checkpoint − retention*
  so that crash recovery (which replays beyond the checkpoint) never loses its
  input (invariant 3 under retention).

Delivery guarantees of the whole system are **at-least-once** end to end in
durable mode: duplicate delivery is possible at every crash window below,
loss is not. Idempotency is delegated to sinks via the stable
`meta.message_id` (invariant 6; the kafka sink ships it as the
`eventboat-message-id` header and the http sink as `X-Eventboat-Message-Id`;
other sinks carry it in the encoded payload/metadata).

### What changes in source-native mode

Concept 1: **unchanged** (same tracker, same sweep, same callbacks).
Concept 3: **unchanged** (same committers, same ordering).
Concept 2: *shrinks* to source-state persistence only; the checkpoint has no
spool to bound and is not written for new messages.
Concept 4: *shrinks* to DLQ/job-run retention; there is no per-message spool
to trim.

The 1 → 3 ordering is what makes this safe: since a source is never acked past
execution completion, and it holds its own resume position, a crash before ack
means the source re-delivers. The spool's role in this picture is a *local
re-delivery buffer* — indispensable when the source cannot re-deliver
(http_server, cron), redundant when it can (kafka, file, sql).

---

## 2. The ten scenarios

Format per scenario: current behavior → proposed (source-native) behavior →
failure window → required guarantee → complexity verdict.

### S1. Kafka concurrent processing and offset commits

**Current.** One fetch goroutine per reader assigns `srcSeq` in fetch order
across partitions and parks messages in `pending`
([kafka.go:59](../../internal/registry/builtin/kafka.go:59)). DAG workers
process concurrently. The tracker's contiguous committed prefix is posted to
the committer, which calls `Commit(throughSrcSeq)`; the source folds
`pending[lastCommitted+1..frontier]` into one `CommitMessages` batch
([kafka.go:90](../../internal/registry/builtin/kafka.go:90)). Contiguity is
guaranteed by construction; a slow branch holds the frontier and therefore
every later commit — a cross-partition commit barrier that is the price of
"offsets never pass unprocessed work".

**Proposed.** Identical, minus the spool row per message. The Kafka broker is
the durable buffer; `pending` plus the group watermark are unchanged.

**Failure window.** Crash between a sink write and the offset commit → the
broker re-delivers that message → duplicate delivery to the sink. Bounded by
the in-flight window (≤ `max_in_flight`), identical in both modes.

**Guarantee.** At-least-once per partition; offsets committed only over fully
processed contiguous prefixes. Preserved.

**Complexity verdict.** None justified beyond what exists. The only finding is
the *silent* committer error path (§4.3 of the architecture review) — an
observability gap, not a correctness one.

### S2. Kafka partition rebalance during in-flight processing

**Current.** kafka-go's consumer group handles rejoin; a commit from a dead
generation is rejected by the broker. The committer keeps its pending frontier
on error and retries on the next advance or the shutdown flush
([sourcecommit.go:107](../../internal/engine/sourcecommit.go:107)). The
monotonic persisted guard prevents regression. After re-assign, the new owner
re-fetches from the last committed offset; anything the dead generation
processed-but-not-committed is re-delivered → duplicates, never loss. The
`pending` map's stale entries are folded or eventually discarded; they cannot
advance `lastCommitted` incorrectly because `throughSrcSeq` only ever comes
from the (new, correct) tracker.

**Proposed.** Unchanged — this scenario never touched the spool.

**Failure window.** Work lost at rebalance = none; work duplicated =
everything processed above the last committed offset by the departing member.

**Guarantee.** At-least-once across rebalances. Preserved.

**Complexity verdict.** No rebalance callback machinery is warranted: the
frontier-commit model absorbs rebalance by construction. (A dedicated
"rebalance awareness" layer would add state without changing any outcome.)

### S3. DAG fan-out with multiple required branches

**Current.** `fanOut` registers `len(matched)-1` extra branches
([engine.go:1239](../../internal/engine/engine.go:1239)); every matched edge
is delivered; each sink/transform terminal calls `done`; the message commits
when the count reaches 0. Optional edges that fail call `done` and count an
`OptionalDrop` instead of dead-lettering
([nodes.go:308](../../internal/engine/nodes.go:308)) — so optional branches
never block completion. Zero matched edges commit as *filtered* (`NoMatch`,
[engine.go:1233](../../internal/engine/engine.go:1233)). Locked by invariant 5
and the fan-out suites.

**Proposed.** Unchanged (pure in-memory accounting).

**Failure window.** None specific: branch counts are exact by construction;
a worker crash is the process crash of S9.

**Guarantee.** A message is complete iff all required branches are terminal;
optional branches never block. Preserved verbatim.

**Complexity verdict.** Keep as is. This is the engine's core value and it is
already the smallest correct design (an integer counter per message).

### S4. Sink retry and duplicate delivery

**Current.** `writeBatch` merges the strictest per-edge policy (retries, max
interval, timeout, retry-on classes) across the batch
([nodes.go:189](../../internal/engine/nodes.go:189)), retries with backoff,
then dead-letters (required) or drops (optional). Duplicates arriving from any
crash replay carry the original `message_id` (invariant 6), enabling sink-side
dedup (kafka sink header, http `X-Eventboat-Message-Id`).

**Proposed.** Unchanged. In source-native mode duplicates now also arrive from
*source re-delivery* rather than only spool replay — same contract, same
idempotency key.

**Failure window.** Write succeeded but commit/ack not recorded → redelivery
→ duplicate at the sink. Identical in both modes (it is the universal
at-least-once window).

**Guarantee.** At-least-once with stable identity. Preserved.

**Complexity verdict.** None.

### S5. DLQ write failure

**Current.** `writeDeadLetter` retries forever with `DLBackoff` until success
or engine shutdown ([nodes.go:381](../../internal/engine/nodes.go:381)); the
message stays uncommitted meanwhile (invariant 4: degraded, not lossy). On
shutdown the uncommitted message replays from the spool on restart.

**Proposed.** The retry-until-success behavior is unchanged (the DLQ stays in
SQLite in every mode). The restart backstop changes meaning: without a spool,
an un-DLQ-able message at shutdown is re-delivered by its source next run
(same outcome via a different road). For push sources this mode is excluded
by the verify guard anyway.

**Failure window.** Pipeline stalls while the DLQ store is down — deliberate.
No loss window is ever opened by DLQ failure.

**Guarantee.** A terminally failed message is either durably dead-lettered or
re-delivered; never silently dropped. Preserved.

**Complexity verdict.** Keep. This is one of the design's best properties.

### S6. HTTP backpressure and queue saturation

**Current.** Each request's `emit` blocks on the admission gate
(`max_in_flight` uncommitted messages); saturation propagates as request
latency through Go's server backlog; overload beyond the backlog surfaces as
client timeouts. 503 is returned only on refusal (spool append failure or
shutdown, [http.go:66](../../internal/registry/builtin/http.go:66)) — the
honest "not accepted, safe to retry" signal. Memory is bounded: in-flight
accepted-but-uncommitted ≤ `max_in_flight`, each holding one request body
(≤ `max_body_bytes`).

**Proposed.** http_server pipelines are **excluded** from source-native mode
by the verify guard (§5.3 of the proposal), so behavior is unchanged. (If it
were allowed, the gate would still bound memory identically — only the crash
window of S7 would open.)

**Failure window.** None — saturation degrades latency, never correctness.

**Guarantee.** Bounded memory; refusals are explicit and safe to retry.
Preserved.

**Complexity verdict.** The existing model (block, then refuse) is correct;
no queue layers should be added.

### S7. HTTP acknowledgement followed by process crash

**Current.** 202 is written only after the spool append committed
([admission.go:169](../../internal/engine/admission.go:169) →
[http.go:74](../../internal/registry/builtin/http.go:74)). A crash any time
after the 202 leaves the message beyond the checkpoint → replayed on restart
→ delivered. **The 202 is a durability promise, and the spool is what keeps
it.**

**Proposed.** Excluded from source-native mode: a pipeline containing
http_server fails verification for native durability (or requires the
pipeline to stay durable). The alternative "weaken 202 to mean
accepted-not-durable" was considered and rejected: it converts every
client-side retry policy into a guessing game and silently changes a public
contract. A future *per-source synchronous-durability* knob (append just the
http_server rows, kafka rows skip) is technically possible but creates a
mixed seq space and is explicitly deferred (proposal §5.3).

**Failure window.** Durable mode: none after 202. Native mode: not reachable
(guard).

**Guarantee.** "202 ⇒ delivered at-least-once, crash included." Preserved by
exclusion, not by re-engineering.

**Complexity verdict.** The guard is ~30 lines of verify logic; the
alternative (partial per-source spooling) is a real complexity increase for a
scenario the guard already answers.

### S8. Graceful shutdown with in-flight messages

**Current.** Run's shutdown: cancel → `drain` waits `DrainTimeout` for
workers/sources → hard cancel → sink/transform `Close`
([engine.go:836](../../internal/engine/engine.go:836)). Undelivered channel
work is deliberately **not** committed ([engine.go:1245](../../internal/engine/engine.go:1245))
— it stays uncommitted and replays on restart. Sink batches flush their
partial batch on ctx-done ([nodes.go:169](../../internal/engine/nodes.go:169)).
Source committers get a final bounded synchronous flush with a *non-cancelled*
context ([sourcecommit.go:133](../../internal/engine/sourcecommit.go:133)), so
the watermark lands at the last frontier even when the async worker never got
to it. Job runs additionally `Abandon`: write dead letters first, then force-
terminate ([engine.go:1086](../../internal/engine/engine.go:1086)).

**Proposed.** Drain, flush and Abandon sequencing unchanged. The residual
in-flight set is no longer in a spool: for cursor sources the next run's
`Init(state)` resumes from the flushed watermark and re-delivers exactly that
set (duplicates, never loss). Abandon's payload source changes from
`ReplayPage` over the spool to an in-memory outstanding-message registry
(proposal §4.4) — bounded by `max_in_flight`, same data the channels hold.

**Failure window.** A source wedged past `DrainTimeout` loses its un-flushed
watermark tail → widened re-delivery window, still no loss. Identical both
modes.

**Guarantee.** Graceful stop leaves: committed work acked, uncommitted work
re-deliverable, canceled jobs' work dead-lettered. Preserved.

**Complexity verdict.** The in-memory outstanding registry is the one new
piece of state the proposal needs; it is justified because Abandon's audit
trail (DLQ rows for canceled runs) is operator-visible behavior.

### S9. Process crash and recovery

**Current.** Restart: `Run` → `resumeCheckpoint(cp)` seeds the tracker past
the durable checkpoint → `replaySpool` re-dispatches every row beyond it
([engine.go:723](../../internal/engine/engine.go:723)), preserving original
stamps and re-entry points (source fan-out, or `injected_at` internal entry).
Sources `Init` from persisted state. Checkpoint lag widens the duplicate
window, never the loss window (invariant 3; `TestInvariant_Kill9…`).

**Proposed.** Restart: `replaySpool` still drains any pre-transition rows
(the proposal keeps this path — see "transition semantics", proposal §6), then
new admissions are in-memory. Recovery of the native-era uncommitted tail is
the *source's* job: kafka re-fetches uncommitted offsets; file re-reads from
per-file committed bytes; sql re-queries from the keyset cursor. The
`source_state` rows are written by the same committers at the same points.

**Failure window.** Crash between execution completion and watermark persist →
source re-delivers a completed message → duplicate at the sink. Wider than
the checkpoint window by up to the committer's coalescing lag (one advance +
write), which is the same order as today's async watermark lag.

**Guarantee.** At-least-once for every source class admitted to native mode.
Preserved *for those classes* — which is exactly why the guard exists.

**Complexity verdict.** No recovery coordinator, no WAL of its own, no new
handshake: the source interface already carries everything needed
(`Init(state)` / `Commit(frontier) → state`).

### S10. Durable mode recovery

**Current.** This *is* S9's current behavior; durable mode remains the
default and is unchanged by the proposal (spool, checkpoint, replay, retention
all intact).

**Proposed.** N/A — nothing changes.

**Failure window / guarantee / verdict.** As today; every invariant test keeps
running against the default configuration.

---

## 3. Guarantee matrix

| Guarantee | Durable (default) | Source-native (opt-in) | Enforced by |
|---|---|---|---|
| No acknowledged message is lost | ✅ all sources | ✅ **guarded**: only sources owning a resume position | verify guard (proposal §5.2) |
| At-least-once to sinks | ✅ spool replay | ✅ source re-delivery | invariants 3/6 + S9 |
| No offsets/bytes/cursors past unprocessed work | ✅ frontier ordering (1→3) | ✅ identical | invariant 7 / S1 |
| Fan-out completion = all required branches | ✅ | ✅ identical | invariant 5 / S3 |
| Optional branches never block | ✅ | ✅ identical | invariant 5 |
| DLQ failure degrades, never loses | ✅ | ✅ identical (DLQ stays durable) | invariant 4 / S5 |
| 202 ⇒ durable | ✅ | N/A (excluded) | S7 guard |
| Canceled jobs leave an audit trail | ✅ spool-backed Abandon | ✅ memory-backed Abandon registry | S8 / proposal §4.4 |
| Bounded in-flight memory | ✅ gate | ✅ identical gate | S6 |
| Operator replay window of recent history | ✅ 10k rows | ❌ (accepted trade-off, documented) | — |

The single honest regression in source-native mode is the last row: no local
history of recent *successful* messages. Operators needing `replay --spool`
disaster drills keep the default. This is the explicit price of the mode, and
it is surfaced as such in the proposal's config guard rather than hidden.

---

## 4. Explicit distinctions (as required)

- **Message execution completion** is and remains a purely in-memory fact
  (tracker). It never depends on persistence in either mode.
- **Durable persistence** splits into *checkpoint* (spool-bounding only;
  skipped for native admissions) and *source state* (always kept — it is the
  resume position). Do not conflate them: one is disposable with the spool,
  the other is the mode's backbone.
- **Source acknowledgement** is always gated on execution completion
  (ordering 1→3) and is idempotent-superseded (monotonic frontiers). It is
  never gated on *checkpoint* persistence — the committer runs ahead of or
  behind the checkpoint safely.
- **Safe data cleanup** only ever removes data at or below
  (checkpoint − retention) / (now − dlq.retention) / (ended_at −
  run.retention) — all three are terminal-only positions, so cleanup can
  never widen a failure window; in native mode the spool trim is simply inert.

---

## 5. Where additional complexity would NOT be justified

Collected from the scenario verdicts:

1. **Exactly-once delivery** — would require transactional sinks or a
   dedup ledger; the system correctly delegates to sink idempotency keys.
2. **Rebalance-aware Kafka commit machinery** — the frontier model absorbs
   rebalances; callbacks would add state with no outcome change (S2).
3. **Per-source synchronous spooling in native pipelines** — solves S7 for a
   configuration the guard already forbids; deferred, not needed (S7).
4. **A generic pluggable-persistence framework** — two backends (SQLite,
   memory) behind three facets cover the real requirements; the proposal adds
   *no* new store interface.
5. **Dual commit trackers** (spooled vs native) — the single tracker with its
   hole-barrier defenses is correct in both modes; forking it would double
   the subtlest code in the repository for zero behavioral gain.

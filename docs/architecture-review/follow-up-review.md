# Follow-up Review — Sequence Isolation, Source-native Contracts, and Abstinence

**Second read-only round**, scoped to three questions left open by the five
round-one documents in this directory. Nothing here modifies code, tests, APIs
or YAML; every claim is anchored in the current implementation
(v0.4.1 + `d1bfacd`). Companion:
[architecture-review.md](architecture-review.md) ·
[reliability-model.md](reliability-model.md) ·
[persistence-review.md](persistence-review.md) ·
[simplification-proposal.md](simplification-proposal.md) ·
[migration-plan.md](migration-plan.md)

**Verdicts up front.** The source-native design survives this round, but it
acquires **two hard invariants it did not spell out in round one**
(§1.3: checkpoint ≤ durable spool maximum; no native allocation before replay
completes), the round-one seeding rule is refined to need **no new store
method** (§1.4), and the round surfaced **two pre-existing defects unrelated
to the proposal** that must be fixed regardless (§4: Kafka commit retry loses
its retry set; `overlap:all` concurrent runs interfere through the shared
checkpoint and replay).

---

## A. Sequence and Checkpoint isolation

### A.1 The four counters and their semantics

| Counter | Space | Owner / writer | Lifetime | Durability | Code |
|---|---|---|---|---|---|
| **Admission seq** (the tracker's runtime key) | one monotonic `int64` space per pipeline | whoever admits: today `AppendSpool`'s return; proposed native mode, a per-engine counter | across restarts in durable mode (persisted as spool rows); per process in native mode | durable (durable mode) / none (native) | [admission.go:169](../../internal/engine/admission.go:169), [admission.go:190](../../internal/engine/admission.go:190) |
| **Spool seq** | SQLite `INTEGER PRIMARY KEY AUTOINCREMENT` | the single writer goroutine | forever — `AUTOINCREMENT` keeps `sqlite_sequence` above every seq ever used, deletes notwithstanding | durable | [sqlite.go:18](../../internal/store/sqlite.go:18), [writer.go:633](../../internal/store/writer.go:633) |
| **Checkpoint** | a position *in the admission-seq space*, meaningful only where a durable row exists | `persistCheckpoint` under `persistMu` | forever | durable | [engine.go:527](../../internal/engine/engine.go:527), [sqlite.go:31](../../internal/store/sqlite.go:31) |
| **Source watermark** (`src_seq` + opaque state) | a *per-source* seq space, unrelated to admission seqs | `sourceCommitter` via `SetSourceState` | forever | durable | [sourcecommit.go:118](../../internal/engine/sourcecommit.go:118), [sqlite.go:38](../../internal/store/sqlite.go:38) |

Key existing facts, verified:

- **F1 (checkpoint ≤ spool max).** `SetCheckpoint` is only ever called with
  the tracker's contiguous committed prefix, and the prefix can only cross
  seqs that arrived — durable rows. Retention trims at
  `persistedThrough − SpoolRetention` ([engine.go:564](../../internal/engine/engine.go:564)),
  strictly below the checkpoint, so trimming never breaks F1. Consequence:
  `MAX(seq)` over live rows ≥ checkpoint, always.
- **F2 (AUTOINCREMENT monotonicity).** After `DeleteSpoolThrough`, new
  `AppendSpool` calls resume above the historical maximum
  ([sqlite.go:18](../../internal/store/sqlite.go:18)); a restart can never
  re-issue a trimmed seq. The in-memory store mirrors this with a
  monotonic `nextSeq` that survives trims ([store.go:214](../../internal/store/store.go:214)).
- **F3 (fsync nuance).** `synchronous=NORMAL` + WAL: process-crash-safe,
  power-loss may lose recent WAL frames — documented as widening the replay
  window, never losing acknowledged order ([sqlite.go:174](../../internal/store/sqlite.go:174)–189).

### A.2 Existing invariants of the three persistence barriers

[engine.go:342](../../internal/engine/engine.go:342)–345 defines
`persistedThrough` (highest checkpoint **successfully** written) and
`flushAttempted` (highest advance whose persistence was **attempted**);
`durableThrough()` exposes `flushAttempted` ([engine.go:612](../../internal/engine/engine.go:612)).
Verified invariants:

| # | Invariant | Enforced by |
|---|---|---|
| B1 | `persistedThrough ≤ flushAttempted`, both monotonic | single `persistMu` section; failure path advances `flushAttempted` only ([engine.go:540](../../internal/engine/engine.go:540)) |
| B2 | tracker `committedThrough ≤ flushAttempted` is restored before any observer may read it (the *visibility barrier*): the committing goroutine updates `flushAttempted` inside the same `persistCheckpoint` call | call order in `invoke` → `onAdvance` ([commit.go:261](../../internal/engine/commit.go:261)); locked by `TestCommitFlushFailureDoesNotBlockWaitCommit` ([commit_persist_test.go:102](../../internal/engine/commit_persist_test.go:102)) |
| B3 | `WaitCommit`/`Quiesced` return only when `durableThrough ≥ committedThrough` **and** `replayDone && admitting == 0` | [engine.go:941](../../internal/engine/engine.go:941), [engine.go:1318](../../internal/engine/engine.go:1318) |
| B4 | retention cutoff derives from `persistedThrough`, never the in-memory prefix | [engine.go:564](../../internal/engine/engine.go:564) comment; `TestSpoolRetention…` family |
| B5 | restart seeds both barriers from the recovered checkpoint | `resumeCheckpoint` ([engine.go:623](../../internal/engine/engine.go:623)) |

### A.3 Native mode: the two invariants round one under-specified

Round one said "seed the local counter above the store's spool maximum …
replaySpool untouched … SetCheckpoint becomes rare". This round makes the
requirements exact. Two invariants, both **hard**:

- **N1 (checkpoint stays inside the durable seq space).**
  `SetCheckpoint` must never be called with a value beyond the highest
  *durable* spool seq of that pipeline. In native mode, once the replayed
  durable tail is committed, further prefix advances (native seqs) must not
  write the checkpoint. **This is not "skipping checkpoint writes to hide a
  seq-space problem" (the brief's forbidden move) — it is the condition that
  *keeps the seq space sound*.** The failure it prevents is concrete:

  > Suppose native-era advances did write the checkpoint: native seqs
  > 10001–10500 commit, checkpoint = 10500, but the spool's historical max is
  > 10000 (native seqs have no rows). Later the pipeline switches back to
  > durable: `AppendSpool` resumes at `sqlite_sequence` = 10001
  > (F2 guarantees only *historical durable* maxima). Crash. Restart:
  > `ReplayFrom(checkpoint=10500)` skips the new durable rows 10001–10050 —
  > **acknowledged rows lost**. N1 removes the window entirely.

- **N2 (no native allocation before replay completes).** The seed is taken
  as `max(checkpoint, last seq observed by the replay scan)`; native
  allocation may begin only after `replayDone` is set
  ([engine.go:762](../../internal/engine/engine.go:762)). Today a
  ctx-cancellation mid-replay (`errReplayStopped`,
  [engine.go:768](../../internal/engine/engine.go:768)) proceeds to
  `startSources` with an *incomplete* scan; in that state the observed max
  may be below existing rows, and a native seq could numerically equal an
  un-replayed durable row. In practice the gate refuses admissions on a
  cancelled ctx ([admission.go:117](../../internal/engine/admission.go:117)),
  so the collision is unreachable — but reachability-by-accident is not an
  invariant. Spec: if replay did not complete, mark the engine
  `nativeAllocation = disabled` (fail closed); admissions then behave as
  refusals until a restart with a completed replay.

With N1+N2, the state relationships in native mode are:

```
durable rows:      [ … trim … | retained window | cp | …uncommitted durable tail… ] max = S
native seqs:       S+1, S+2, … (per process; dead on exit)
checkpoint:        ≤ S, always (N1)
committedPtr:      starts cp+1 ≤ S+1; crosses native seqs only in-memory
flushAttempted:    tracks the in-memory prefix (so B2/B3 hold) — decoupled
                    from SetCheckpoint, which stops at S
```

The decoupling in the last line is the only semantic change to the barrier
trio: today `flushAttempted` advances exactly when a `SetCheckpoint` was
attempted; in native mode `persistCheckpoint` must advance `flushAttempted`
(and only that) for advances beyond `S`. B1–B5 otherwise hold unchanged —
B2's proof never depended on the store write succeeding, only on the attempt
being registered before the committing goroutine moves on
([commit_persist_test.go:98](../../internal/engine/commit_persist_test.go:98)–123).

### A.4 Seeding needs no new store method

Round one floated "one query, or checkpoint + max-page probe". Sharper: the
replay scan *already* observes every durable row beyond the checkpoint — its
callback receives each `seq` ([engine.go:734](../../internal/engine/engine.go:734)).
The engine records `lastDurableSeq = max(seq seen)` during `replaySpool`
(zero rows ⇒ `cp` itself, by F1). No `SpoolStore.MaxSeq` method, no schema
touch, no facet change. Rows that replay as *not dispatchable*
(`replayEntry !ok`, [engine.go:736](../../internal/engine/engine.go:736)) still
count — the seed must cover every existing row, dispatchable or not.

Cross-check against the brief's A.2 ("can native seqs land before the
recovered checkpoint?"): seed = max observed ≥ cp (F1), and
`resumeCheckpoint` sets `committedPtr = cp+1` ([commit.go:300](../../internal/engine/commit.go:300)),
so the first native seq is `≥ cp+1 = committedPtr` — never a straggler below
the cursor, never swallowed by the hole barrier. The equality case
(`seed+1 == committedPtr`, all durable rows committed) is the normal sweep
path.

### A.5 State-transition and scenario walkthroughs

**Table A — one native run, phase by phase** (durable tail present; S = its max):

| Phase | Transition | checkpoint | committedPtr | native counter | flushAttempted |
|---|---|---|---|---|---|
| Run start | read cp; `resumeCheckpoint(cp)` | cp | cp+1 | — | cp (B5) |
| replaySpool | rows cp+1..S re-admitted, registered | cp | cp+1 (advances as rows commit) | — | advances with commits |
| replay done | seed = S; `replayDone = true` | cp | ≤ S+1 | S | ≤ S |
| sources live | native admissions S+1, S+2… | cp → up to S as durable prefix completes, then **frozen** (N1) | crosses native seqs | S+1… | tracks every advance (decoupled) |
| crash | — | ≤ S | lost | lost | lost |
| restart | replay durable rows in (cp, S] — the durable tail only | advances to S eventually | S+1… | re-seeded = S | re-seeded |

**Table B — scenario matrix** (all seqs concrete, retention = 10,000
irrelevant at these scales; "dup" = duplicate delivery, never loss):

| # | Scenario | Walkthrough | Outcome |
|---|---|---|---|
| S1 | durable crash-restart (today) | rows 1..100, cp=90; crash; restart replays 91..100 | dup ≤ 10 — invariant 3 |
| S2 | native crash-restart | durable max S=100, cp=90; native 101..130 in flight; crash; restart: replay 91..100, sources resume from watermarks (below their acked frontiers) re-delivering 101..130 | dup = durable tail + native window; **no loss** (reliability-model S9) |
| S3 | D→N switch | first native run replays the old un-checkpointed tail once (replaySpool untouched), then stops appending | dup ≤ old tail, once |
| S4 | N→D switch | native era froze cp ≤ S=100; durable appends resume at `sqlite_sequence`=101 ≥ committedPtr=cp+1 | correct; native-era coverage was the watermarks' job, already done |
| S5 | N→D→crash | after S4, rows 101.. exist, cp frozen ≤ 100 until they commit; crash; replay > cp | dup ≤ uncommitted durable rows — standard |
| S6 | consecutive native restarts | run 1: cp converges to S as the tail commits (its rows are durable and *do* advance cp — allowed, ≤ S); run 2 replays nothing, seed = cp = S | stable fixed point; no drift |
| S7 | **historical spool never trimmed** | retention 0-ish / large window: replay scans a long tail; seed = its true max | unchanged semantics; replay cost only |
| S8 | checkpoint write fails (durable rows committing) | failure path advances `flushAttempted` only ([engine.go:540](../../internal/engine/engine.go:540)); retry on next advance; crash meanwhile ⇒ replay from stale cp | dup window widens — invariant 3, locked by existing test |
| S9 | checkpoint write fails (native advances) | N1: beyond S there is nothing to write; `flushAttempted` still advances | `Quiesced`/`WaitCommit` never wedge (B3) |
| S10 | replay interrupted by shutdown | `errReplayStopped` → sources start under a cancelled ctx → gate refuses; N2 additionally disables native allocation | fail-closed; no seq collision |

### A.6 Executable test scenarios (proposals — not added, read-only phase)

To live in `internal/engine` beside the invariant suite; all use the
existing harness (`newHarness`, `fastOptions`, `testkit.StoreWrapper`):

1. `TestNativeSeqSpaceStaysAboveCheckpoint` — SQLite store; emit N messages
   durable; stop; restart engine with `Durability=source_native`; emit M;
   assert every live emission's `CommitSnapshot().arrivedMax` ≥ durable max,
   `st.Checkpoint()` never exceeds the durable max (N1), and
   `eng.WaitCommit` returns.
2. `TestNativeEraFreezesCheckpointAtDurableMax` — with native admissions
   committed, assert `st.Checkpoint() ==` durable max (not the in-memory
   prefix) and `Metrics.CheckpointPtr` likewise.
3. `TestDurableRestartAfterNativeEraReplaysDurableTailOnly` — native run,
   crash-sim (new engine on same DB), assert replay delivers exactly the
   durable tail (S1/S2 outcome), nothing more.
4. `TestNativeAllocationDisabledWhenReplayIncomplete` — wrapper whose
   `ReplayPage` returns `errReplayStopped`-shaped interruption after k rows;
   assert admissions refuse (or allocation stays disabled) and no seq ≤
   un-replayed row max is ever issued.
5. `TestCheckpointWriteFailureInNativeModeDoesNotWedgeQuiesced` —
   `SetCheckpointHook` always errors; native admissions; assert
   `WaitQuiesced` completes and `CheckpointPtr` froze at the durable max.
6. `TestModeSwitchRoundTrip` — S3+S4+S5 chained on one SQLite file with
   crash-sims between legs; assert no loss (sink union ⊇ every emitted
   message id) and bounded duplicates.

### A.7 New finding (pre-existing, surfaced by this analysis): `overlap:all` breaks seq-space isolation *across engines*

`jobs.Manager` runs every run's engine over the **same store**
([jobs.go:565](../../internal/jobs/jobs.go:565)) and `overlap:all` admits
concurrent runs ([jobs.go:373](../../internal/jobs/jobs.go:373)); the shared
admission pool was built for exactly this ([jobs.go:612](../../internal/jobs/jobs.go:612)).
But the spool/checkpoint model is single-engine-per-pipeline, and nothing
serializes the engines' seq spaces:

1. **Startup replay double-dispatch.** Engine B's `replaySpool` reads the
   shared checkpoint and re-dispatches every row beyond it — including
   engine A's *live uncommitted* rows. A's in-flight messages are processed
   twice, concurrently.
2. **Checkpoint prefix wedging.** A's rows that arrive after B's replay
   snapshot are permanent holes in B's tracker: B's contiguous prefix
   ([commit.go:196](../../internal/engine/commit.go:196)) stops at A's first
   post-snapshot seq, so B never advances the pipeline checkpoint; A's prefix
   stops below B's first seq likewise. The durable checkpoint converges to
   ≈ the tail at the newest run's start, and the *next* run replays
   everything above it — a full run's worth of duplicates per overlap
   episode, plus retention lag (B4 ties trimming to the wedged position).
3. **Watermark races across per-engine src-seq spaces.** Each engine builds
   its own source instances ([engine.go:415](../../internal/engine/engine.go:415)),
   so `srcSeq` spaces restart at 1 per engine while `SetSourceState` is
   keyed `(pipeline, source)`; the writer coalesces by max-`srcSeq`
   ([writer.go:419](../../internal/store/writer.go:419), skip at
   [writer.go:561](../../internal/store/writer.go:561)) — with equal seqs
   from different engines, *either* engine's state can win. For file/sql
   (both engines read the same underlying data from the same Init
   watermark) the winner is always safe for the union of processed work:
   **duplicates only, no loss** — verified by walking both engines' commit
   orders. Kafka is immune in a different way: same-group readers split
   partitions, and its state is nil (never persisted,
   [kafka.go:40](../../internal/registry/builtin/kafka.go:40)).

Repro (continuous or job pipeline, `overlap: all`, sql or file source, sink =
mem sink): trigger run A with a slow sink branch (wedged write), trigger run
B, release A's wedge, stop; observe (a) B's startup delivering A's
in-flight rows, (b) `st.Checkpoint()` frozen at B's start tail, (c) a third
run replaying everything above it. **Classification: at-least-once holds, but
the duplicate amplification and retention starvation are defects, not a
contract.** Fix direction (must-fix, independent of native mode): share the
commit tracker across a pipeline's concurrent engines exactly as the
admission pool is shared (one seq space, one prefix — the R17 pattern
applied one layer up), plus replay ownership (only the first live engine of
a pipeline replays; later engines skip `replaySpool`). Until that lands,
native mode must re-use the same rule — and native + `overlap:all` should be
refused by the same verify guard (its interference surface is the shared
`source_state`, which N1 does not protect).

---

## B. Source-native recovery contracts, source by source

Contract table first; the subsections carry the evidence. "Crash window"
means: sink branch completed → source ack persisted.

| Source | `Commit` acknowledges | Recovery position stored where | Crash window | Commit-failure retry | Native-safe? |
|---|---|---|---|---|---|
| **kafka** | broker group-offset commit for the contiguous ≤-frontier set | **the broker** (consumer group); `Init` is nil, local state never written | offsets uncommitted ⇒ re-fetch on restart/rebalance | **broken — see B.1** | yes (after B.1 fix) |
| **file** | per-file byte offsets folded from pending ends | `source_state` (SQLite), v2 JSON per file id | re-read from committed offsets ⇒ dup lines | correct (idempotent re-marshal) | yes |
| **sql** | `{watermark, last_key}` of the frontier row | `source_state` (SQLite) | re-query from keyset ⇒ dup rows | correct (in-memory truth re-marshals) | yes |
| **http_server** | *nothing* (`Commit` returns nil) — the **202 is the ack**, and the spool is what makes it true | nowhere — **the spool is the recovery mechanism** | 202-then-crash: replay covers it (durable) / **loss** (native) | n/a | **no — requires durable** |
| **cron** | nothing | nowhere — the spool covers emitted ticks | tick-in-flight at crash: replayed (durable) / **tick lost** (native) | n/a | **no — requires durable** |

### B.1 Kafka — the Commit retry bug (must-fix, exists today)

[kafka.go:81](../../internal/registry/builtin/kafka.go:81)–108: `Commit`
drains `pending` and advances `lastCommitted` **before** calling
`CommitMessages` (line 104). If the broker commit fails, the function
returns an error — but the retry set is already deleted and the watermark
already advanced. `sourceCommitter` dutifully keeps its frontier and retries
([sourcecommit.go:107](../../internal/engine/sourcecommit.go:107)); the retry
finds `toCommit` empty and returns `(nil, nil)`
([kafka.go:101](../../internal/registry/builtin/kafka.go:101)) — the
committer marks the frontier persisted. **Result: after one transient broker
failure, offsets are never committed again for the life of the process.**
Correctness is preserved only by the failure mode: a crash/restart re-fetches
from the stale committed offset (duplicates, never loss). On a long-lived
process this silently turns every broker blip into an unbounded redelivery
debt at the next restart, and rebalance epochs re-fetch similarly.

Repro: wrap a `kafkaSource` (or the pattern in a unit fake) so
`CommitMessages` fails once; call `Commit` twice with the same frontier;
observe the second call commits nothing and reports success. Fix shape:
advance `lastCommitted`/drain `pending` only after `CommitMessages`
succeeds, or keep failed batches in a retry buffer. Contrast — this is the
contract lesson for native mode:

- **file** ([file_source.go:1005](../../internal/registry/builtin/file_source.go:1005)):
  `Commit` has no external side effect; in-memory `committed` offsets are
  the truth and `marshalStateLocked` re-serializes them on every retry —
  a failed `SetSourceState` retries correctly.
- **sql** ([sql_source.go:270](../../internal/registry/builtin/sql_source.go:270)):
  same shape — in-memory `watermark`/`lastKey` updated once, state re-marshaled
  per retry; a failed persist retries with the *new* values.

**Rule extracted:** a source whose `Commit` mutates durable in-memory state
and returns it is retry-safe for free; a source whose `Commit` performs a
fallible external action must not consume its work before success. This rule
belongs in the `Source.Commit` documentation if native mode ships.

### B.2 File — verified resume path

`Init` restores the v2 per-file document into `carry`
([file_source.go:256](../../internal/registry/builtin/file_source.go:256));
discovery applies carried offsets when a file reappears; rotation, truncation
and fingerprint resets bound duplicates to "lines since the committed
offset". `Close` deliberately does not flush open multiline groups
([file_source.go:1047](../../internal/registry/builtin/file_source.go:1047)) —
the uncommitted group re-reads after restart. Native verdict: **safe** — the
only durability the source needs is `source_state`, which persists in both
modes.

### B.3 SQL — verified resume path

`Init` restores `{watermark, last_key}` ([sql_source.go:100](../../internal/registry/builtin/sql_source.go:100));
each `Pull` pages by keyset from the restored key
([sql_source.go:156](../../internal/registry/builtin/sql_source.go:156));
`Commit` advances only to the frontier row (invariant 7). Job runs bind
`${parameters.from}` to the persisted watermark
([jobs.go:625](../../internal/jobs/jobs.go:625)). Native verdict: **safe**.

### B.4 HTTP — the 202 contract is exactly a durability contract

`emit` returns nil only after the synchronous `AppendSpool`
([admission.go:169](../../internal/engine/admission.go:169)); the handler
answers 202 only then ([http.go:74](../../internal/registry/builtin/http.go:74)).
Every step between 202 and sink delivery is covered by replay. In native
mode the same 202 would cover nothing — which is why the verify guard
excludes http_server rather than redefining the response. (Round one S7;
re-confirmed. The only honest native-mode alternative — a
`synchronous_ack` opt-in that appends just these rows — is the deferred
per-source spooling of round-one §4.1, still not justified.)

### B.5 Cron — ticks are identities, not ranges

A tick is emitted once with wall-clock `scheduled_time`
([cron_source.go:65](../../internal/registry/builtin/cron_source.go:65)); the
next tick is a new identity, so nothing "re-delivers" a lost tick. The spool
is the only durability. **Job pipelines are unaffected**: scheduling,
catchup and tick idempotence live in `jobs.Manager` + `job_run` history
([jobs.go:207](../../internal/jobs/jobs.go:207), `HasSuccessfulRunFor`), not
in the cron source. Native verdict: **excluded** (continuous pipelines only).

### B.6 The universal window: sink completion → source ack

Both modes: sink write → `commit.done` → prefix sweep → `onAdvance` →
committer `post` (coalesced) → async `Source.Commit` → `SetSourceState`.
A crash anywhere in that chain re-delivers the message
(tracker in-memory ⇒ source resumes below its acked frontier). The window is
the whole async chain plus coalescing lag — wider in native mode only by the
absence of the (redundant) local copy; the guarantee (at-least-once, stable
`message_id`) is unchanged. Distinguishing, as the brief asks: **execution
completion** (tracker, instant), **durable persistence** (checkpoint/source
state, async), **source acknowledgement** (broker offset / byte offset /
keyset, gated on execution completion), **safe cleanup** (retention sweeps
on terminal positions only — [engine.go:564](../../internal/engine/engine.go:564),
[engine.go:591](../../internal/engine/engine.go:591), [jobs.go:725](../../internal/jobs/jobs.go:725)).

---

## C. Does the simplification smuggle in new complexity?

Audit of every artifact the proposal (round one + this round's refinements)
actually requires:

| Artifact | Kind | New abstraction? |
|---|---|---|
| `engine.Options.Durability` enum | config field | no — mirrors existing knobs (`SpoolRetention`, `Admission`) |
| per-engine native seq counter + seed from the replay scan | an `atomic.Int64` and a max-tracking variable inside `replaySpool` | no — no store method, no interface (§A.4) |
| one `if` at the `AppendSpool` call site | branch | no |
| `flushAttempted` decoupling beyond the durable max | one condition in `persistCheckpoint` | no — same mutex, same barriers, B1–B5 intact |
| in-memory outstanding registry for `Abandon` | map+mutex beside the existing `acquired` ledger ([admission.go:59](../../internal/engine/admission.go:59)) | no |
| `resumable` capability + verify guard | capability string + diagnostic | no — capabilities already exist (`pull`, `finite`); the round-2 commit `d1bfacd` just used one |
| `durability:` YAML key | config key | additive |

Against the brief's forbidden list: **no Storage Provider** (the store facets
are untouched; both backends unchanged), **no Persistence Strategy type**
(the policy is two enum values consumed at one call site), **no Recovery
Coordinator** (recovery remains: durable mode = `replaySpool`; native mode =
`Source.Init(state)`, which already exists), **no spool lifecycle framework**
(the retention sweep is untouched and simply goes inert). Single engine,
single commit tracker, admission still gate→stamp→(append)→register→dispatch,
persistence still the three durable duties round one kept (watermarks, DLQ,
job history). The round-one claim survives this audit unchanged; the only
additions this round makes are *invariants* (N1, N2), not structures.

The `overlap:all` finding of §A.7 cuts the other way and is worth saying
plainly: the one place a *shared* coordinator-like object is genuinely needed
— a pipeline-global commit tracker for concurrent job runs — already exists
as a missing piece **today, in durable mode**, and fixing it follows the
established shared-pool pattern rather than inventing a new layer.

---

## 4. Must-fix, acceptable limitations, final ruling

**Must fix (ranked; none are caused by the proposal, all are load-bearing for it):**

1. **Kafka `Commit` consumes its retry set before the broker commit succeeds**
   (§B.1, [kafka.go:96](../../internal/registry/builtin/kafka.go:96)–104).
   Exists today; silent unbounded redelivery debt. Small, local fix.
2. **`overlap:all` cross-engine interference** (§A.7): startup replay
   double-dispatch, checkpoint wedging, watermark seq-space races. Fix
   direction: shared per-pipeline commit tracker + replay ownership; until
   then, verify-guard native mode against `overlap:all`.
3. **Silent `sourceCommitter` failures** (round one §4.3,
   [sourcecommit.go:114](../../internal/engine/sourcecommit.go:114)) — the
   observability floor for everything above.
4. **Design requirements for native mode** (this round): N1 + N2 + the
   `flushAttempted` decoupling + the fail-closed replay-incomplete rule, and
   the A.6 test suite. These are implementation-phase obligations, recorded
   here so they cannot be quietly dropped.

**Acceptable limitations (documented, not fixed):**

- Native mode keeps no local history of successful traffic: `replay --spool`
  windows and `Abandon`-from-spool do not exist for native-era messages
  (replaced by the bounded in-memory registry). Operators who need the drill
  keep durable mode.
- Native-era duplicates on crash are re-*pulled* from upstream (broker/files/
  DB) instead of replayed locally — same guarantee, different cost profile
  (upstream load during recovery).
- `synchronous=NORMAL`: power loss (not process crash) can widen the replay
  window ([sqlite.go:174](../../internal/store/sqlite.go:174)) — pre-existing,
  documented, unchanged.
- Cron-source continuous pipelines and http_server pipelines simply stay
  durable — the guard makes the limitation a configuration error, not a
  silent hazard.

**Final architecture ruling.** The round-one recommendation stands, now with
teeth: a single DAG engine with a single commit tracker, one optional
`durability` policy, a capability-gated verify rule, and *zero* new
persistence abstractions — provided N1/N2 and the four must-fixes above land
in the order the migration plan stages them. The seq-space analysis that this
round was asked to perform found no hole in the design that those two
invariants do not close, and found instead two existing defects whose repair
makes the durable mode itself more honest.

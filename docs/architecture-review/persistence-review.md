# Persistence Review — Eventboat

**Companion to [architecture-review.md](architecture-review.md).** This
document evaluates the five persistence components independently — spool,
checkpoint, dead-letter storage, job history, source watermarks — against the
criteria in the brief: actual responsibility, duplication, ownership, necessity
in standard operation, optionality, simplification potential. It also answers
the explicit question: *which guarantees does SQLite provide that cannot be
obtained through source-native recovery?*

---

## 1. The storage layer, as implemented

Two backends satisfy one facet-split interface
([store.go:95](../../internal/store/store.go:95)):

- **SQLite** (`internal/store/sqlite.go` + `writer.go`): five tables —
  `spool` (append-only, `AUTOINCREMENT` seq), `checkpoint` (one row per
  pipeline), `source_state` (one row per pipeline×source), `dead_letter`,
  `job_run` ([sqlite.go:16](../../internal/store/sqlite.go:16)). All writes
  funnel through a **single-writer goroutine with group commit**
  ([writer.go:163](../../internal/store/writer.go:163)): one connection, one
  transaction per drained group (default 256 rows / 2 ms companion window),
  multi-row spool INSERTs, coalesced checkpoint/source-state upserts,
  monotonic high-water marks, and a refusal contract — a failed transaction
  fails every waiter in it, which is precisely the admission-refusal semantic
  ([writer.go:460](../../internal/store/writer.go:460)).
- **In-memory** (`NewMemory`, [store.go:233](../../internal/store/store.go:233)):
  the `--ephemeral` runtime and the test substrate, held to conformance with
  the SQLite behavior (facet assertions at [store.go:602](../../internal/store/store.go:602)).

One cross-process **file lease** per store guarantees a single writer
([owner.go:100](../../internal/store/owner.go:100), [lease.go](../../internal/store/lease.go));
`--ephemeral` uses a no-op lease.

The engine consumes only `SpoolStore + DeadLetterStore`
([engine.go:293](../../internal/engine/engine.go:293)); the jobs manager adds
`JobRunStore` ([jobs.go:70](../../internal/jobs/jobs.go:70)). **The ownership
boundaries are already drawn correctly** — the review does not need to redraw
them.

---

## 2. Component-by-component

### 2.1 Spool

**Responsibility (actual, from code).** Four distinct jobs:

1. **Pre-execution durability** — the append that gates DAG visibility
   (invariant 1, [admission.go:169](../../internal/engine/admission.go:169)).
2. **Crash-replay input** — rows beyond the checkpoint re-enter the DAG on
   restart ([engine.go:723](../../internal/engine/engine.go:723)).
3. **Operator replay window** — `replay --spool --from N`
   ([replay.go:188](../../internal/cli/replay.go:188)), bounded by retention
   (default 10,000 rows behind the checkpoint,
   [engine.go:123](../../internal/engine/engine.go:123)).
4. **Abandon payload source** — dead letters for canceled runs are read back
   from spool rows via `ReplayPage` ([engine.go:1096](../../internal/engine/engine.go:1096)).

**Duplication.** For cursor-holding sources (kafka/file/sql), job 1+2 *doubles*
durability the upstream system already provides: Kafka retains uncommitted
offsets; the file source retains committed byte offsets; SQL re-queries the
keyset. Job 3 has no substitute (it is a product feature). Job 4 has a cheap
in-memory substitute (the engine already holds every outstanding message in
its channels, bounded by the admission gate).

**Ownership.** Persistence layer, driven by the engine — correct as is.

**Required in standard operation?** Only for sources that cannot re-deliver:
`http_server` (the 202 contract) and `cron` (tick identity). Not required for
no-loss with kafka/file/sql.

**Verdict: OPTIONAL** — per-pipeline policy, default remains on. This is the
central recommendation; see [simplification-proposal.md](simplification-proposal.md).

### 2.2 Checkpoint

**Responsibility.** The durable frontier a restart replays beyond
(`SetCheckpoint`, persisted on every contiguous commit advance,
[engine.go:537](../../internal/engine/engine.go:537)). Its *only* consumer is
crash replay (and the retention trim derived from it).

**Duplication.** None — but it is meaningless without the spool: with no rows
to replay, "replay beyond N" is vacuous. Note the checkpoint is deliberately
*not* the source watermark (source states persist separately and possibly
behind it); conflating the two would be a regression (the M2-review split of
`CommittedCount` vs `CheckpointPtr` exists for the same reason).

**Ownership.** Engine (with the store as its durable memory) — correct.

**Required in standard operation?** Only when the spool exists. In
source-native mode new admissions advance no checkpoint; the retention sweep
is inert.

**Verdict: OPTIONAL (rides the spool).** No code should be deleted: the
transition semantics (proposal §6) replay pre-existing rows, and a pipeline
may switch back.

### 2.3 Dead-letter storage

**Responsibility.** The durable record of terminally failed messages:
content, codec, metadata, failure class, backtrace, run attribution
([store.go:35](../../internal/store/store.go:35)); input to operator replay
(`dlq.Select`, [dlq.go:134](../../internal/dlq/dlq.go:134)); retention is
opt-in (`dlq.retention`, [engine.go:591](../../internal/engine/engine.go:591))
because rows are operator data.

**Duplication.** Overlaps the spool only in the sense that both can hold a
failed message's payload — but the spool trims it to history while the DLQ
keeps it until replayed; different lifetimes, different consumers. No merge
worth doing.

**Ownership.** Engine writes (retry-until-success, invariant 4); ops/CLI read.
Correct.

**Required in standard operation?** Yes whenever a message can terminally
fail — i.e., always. It is also *cheap*: writes happen only on terminal
failure, off the happy path.

**Verdict: KEEP**, mandatory, in both modes.

### 2.4 Job history (`job_run`)

**Responsibility.** Run identity and lifecycle for job pipelines: overlap
admission keys on the live map, `skip_if_successful`/catchup key on
`scheduled_for`, crash recovery keys on runnable status
([jobs.go:139](../../internal/jobs/jobs.go:139), [store.go:159](../../internal/store/store.go:159));
retention prunes terminal rows ([jobs.go:725](../../internal/jobs/jobs.go:725)).

**Duplication.** None. Not part of the engine's contract at all (deliberately
excluded, [engine.go:291](../../internal/engine/engine.go:291)).

**Verdict: KEEP**, unchanged.

### 2.5 Source watermarks (`source_state`)

**Responsibility.** The resume position each source needs: per-file byte
offsets (file, v2 JSON document), keyset cursor + last key (sql), opaque
future state (kafka returns nil — offsets live in the broker group;
[store.go:123](../../internal/store/store.go:123) rows stay near-empty).

**Duplication.** For sql/file, the *same information* conceptually exists in
the source system (a `WHERE id > cursor` re-query needs only the value; the
file needs its offset). The value must live *somewhere* durable; central
storage in `source_state` is one row per source, written coalesced
(`sourceCommitter` max-frontier + group-commit upsert). Moving it into the
sources themselves (e.g., the file source writing its own state file) would
scatter fsyncs across plugins for zero gain. **Central is correct.**

**Required in standard operation?** Yes for any resumable source — it is the
backbone of source-native recovery (S9 of the reliability model). In durable
mode it additionally *lags* the checkpoint harmlessly (duplicate-only window,
CONTEXT.md "Source committer").

**Verdict: KEEP**, mandatory in both modes. One improvement: the committer's
silent error path ([sourcecommit.go:114](../../internal/engine/sourcecommit.go:114))
should count and log — watermark lag is the health signal of the whole model.

---

## 3. What SQLite provides that source-native recovery cannot

Answering the brief's explicit question, per guarantee:

| Guarantee | Source-native substitute? | Verdict |
|---|---|---|
| No-loss for kafka/file/sql inputs across crash | Yes — re-delivery above committed watermark (broker offsets / byte offsets / keyset cursor) | Substitutable |
| **No-loss for http_server after 202** | **No** — the client was told "accepted"; nothing upstream retains the body | **Not substitutable → spool stays for http_server pipelines** |
| No-loss for cron ticks | No — a lost tick is not re-emitted (next tick is a new identity) | **Not substitutable → spool stays for cron pipelines** |
| Local operator replay of recent successful traffic | No — sources do not retain what they acked | Not substitutable (product feature, not an invariant) |
| Abandon payloads without live engine state | Substitutable in-memory (outstanding registry) | Substitutable at small cost |
| DLQ durability | Unrelated to the spool | N/A (stays) |
| Bounded recovery time after crash | Partially — recovery re-pulls from upstream, which may be slower than local replay and adds upstream load | Documented trade-off |

The two "not substitutable" rows are push sources. That is the entire basis
for the verify guard in the proposal: **native durability is legal exactly
when every source in the pipeline has a substitutable row.**

---

## 4. The measured cost of mandatory per-message persistence

Benchmarks run on this tree (i5-14600KF, Linux/WSL2; shapes:
4-way sink fan-out, parallel emitters; SQLite = real on-disk store with the
default group-commit settings):

| Configuration | ns/op | ≈ msg/s | Source |
|---|---|---|---|
| In-memory store (`BenchmarkCommitThroughput/mem`) | 8,214 | ~122,000 | pure engine bookkeeping |
| Memory store + 100 µs simulated fsync per checkpoint (`fsync_sim`) | 1,091,947 | ~900 | persistence-dominated regime |
| Real SQLite, 16 sources, sink batch 100 (`…SQLite/sources16/batch=100`) | 50,096 | ~20,000 | durable end-to-end |
| Real SQLite, 16 sources, sink batch 1 | 110,847 | ~9,000 | durable end-to-end |

Reading:

- The engine's in-memory machinery (admission + tracker + fan-out + commit +
  gate release) costs ~8 µs/message. **Durable admission costs 6–13× that**,
  and the gap is dominated by the group-commit fsync, not by bookkeeping.
- The `fsync_sim` row shows the sensitivity ceiling: when persistence latency
  dominates (slow disk, sync `FULL`), throughput collapses toward ~1K msg/s —
  the motivation for the existing out-of-lock flush design
  ([commit.go:261](../../internal/engine/commit.go:261)).
- The group-commit writer already recovers most of the achievable batching
  (256 rows/tx): the remaining tax is *inherent* to "every message durable
  before visibility", not an implementation shortfall. No further writer
  tuning removes it; only removing the requirement does.

Secondary costs of the mandatory spool:

- **Disk churn**: every message row is later deleted by retention — writes
  then deletes, plus WAL growth; bounded, but real on long-running hosts.
- **Complexity interest** on the seam: hole barrier, `removed` marks,
  straggler registration (architecture review §4.2), the replay machinery
  (`replaySpool`/`replayEntry`/`resumeCheckpoint`/`replayDone`), the refusal
  contract's coupling of disk failure to source failure, and the dual-backend
  conformance suite.

---

## 5. Retention and cleanup audit

| Sweep | Trigger | Cutoff invariant | Mode-dependence |
|---|---|---|---|
| Spool trim | every `SpoolRetention` window of durable checkpoint progress ([engine.go:564](../../internal/engine/engine.go:564)) | `persistedThrough − retention`, derived from the *durable* position so a failing checkpoint write never trims ahead of what a restart would replay | inert in native mode (no new rows) |
| DLQ prune | same window, opt-in `dlq.retention` ([engine.go:574](../../internal/engine/engine.go:574)) | `now − retention`, terminal-only rows | both modes |
| Job-run prune | after each finished run ([jobs.go:725](../../internal/jobs/jobs.go:725)) | `ended_at − run.retention`, terminal-only rows | both modes |

All three only ever delete data behind terminal positions; none can widen a
failure window. **No change recommended.**

---

## 6. Findings and verdicts

1. **The storage layer is well-built and correctly factored.** No
   restructuring of `internal/store` is proposed. The facet split, the single
   writer, the lease, and the conformance discipline are exactly the
   "smallest architecture" the constraints ask for.
2. **The mandatory spool is the one component whose necessity is
   source-dependent.** It is required for http_server/cron pipelines and
   redundant-for-no-loss (retaining only product value) for kafka/file/sql.
   → OPTIONAL per pipeline, default on (proposal).
3. **The checkpoint and spool retention ride the spool** — they become inert
   (not deleted) in native mode. → OPTIONAL, coupled to 2.
4. **DLQ, job history, source watermarks stay mandatory and durable in every
   mode** — they are small (rows scale with failures / runs / sources, not
   messages) and carry guarantees SQLite uniquely provides (or, for
   watermarks, provides most cheaply).
5. **`--ephemeral` is not the answer to "no SQLite on the hot path"**: it
   discards watermarks and DLQ too, i.e., it removes *all* recovery, not just
   the per-message copy. The native-durability mode is the precise cut:
   drop only the per-message write, keep the per-source resume position.
6. **The remaining hot-path write in native mode is `source_state`** — one
   upsert per frontier advance, coalesced twice (committer max + group
   commit). At extreme rates this can be paced (advance the persisted
   watermark at most every N messages / T ms, widening only the duplicate
   window); the proposal lists this as an optional follow-up, not a
   prerequisite.

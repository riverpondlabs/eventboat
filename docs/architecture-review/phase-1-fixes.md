# Phase 1 Reliability Fixes — Kafka Commit Retry, overlap:all Safety, SourceCommitter Observability

Implementation round, scoped to the three pre-existing defects the
[follow-up review](follow-up-review.md) flagged as must-fix regardless of the
source-native proposal (§4: items 1–3). **Source-native durability is NOT
implemented here** — no `Durability` enum, no store change, no new
persistence abstraction; every change is inside the existing Durable mode and
its public surface (API and YAML keys) is untouched.

| Task | Defect (follow-up-review) | Fix |
|---|---|---|
| A | Kafka `Commit` consumed its retry set before the broker commit succeeded (§B.1) | pending and the watermark are consumed only after `CommitMessages` succeeds |
| B | `overlap: all` concurrent engines interfere through the shared spool/checkpoint/source-state (§A.7) | the combination is refused — at config validation AND at runtime admission in `jobs.New` |
| C | `sourceCommitter` dropped Commit/SetSourceState errors silently (§4.3) | per-attempt stage counter + transition-gated logs + an explicit shutdown-flush failure report |

---

## Task A — Kafka Commit retry (`internal/registry/builtin/kafka.go`)

**The defect.** `Commit` drained `pending` and advanced `lastCommitted`
*before* calling `CommitMessages`. After one transient broker failure the
retry (the `sourceCommitter` keeps its frontier and calls `Commit` again)
found an empty submission set and returned `(nil, nil)` — the committer
marked the frontier persisted. For the rest of the process lifetime no offset
was ever committed again; every broker blip silently became unbounded
redelivery debt at the next restart or rebalance (correctness held only
through the at-least-once failure mode).

**The fix — consume after success.**

1. `Commit` collects the submission range `(lastCommitted, throughSrcSeq]`
   from `pending` **without deleting** it.
2. `CommitMessages` runs outside the source mutex (no lock across broker
   I/O). On failure the function returns the wrapped error with `pending`
   and `lastCommitted` untouched.
3. On success the submitted range is deleted and the watermark advances —
   monotonic under the mutex, so a regressed or racing caller can never walk
   it back.
4. A repeat call with the same frontier re-collects and re-submits the
   identical batch (offset re-commit is idempotent); a higher frontier
   re-includes the failed batch — the watermark never skips over
   unacknowledged messages, so a later commit cannot mask a failed one.
5. Partitions: `kafka-go` derives per-partition offsets from the submitted
   messages; the fix submits the full contiguous prefix, so a multi-partition
   failure is re-submitted with every partition's messages intact.
6. Empty-submission fast path (frontier already folded) still advances the
   watermark — nothing unacknowledged sits behind it. A nil committer with a
   non-empty `pending` (unreachable in production: only `Run` populates
   `pending`, and `Run` installs the committer) refuses instead of folding.

The O(new-work) scan property is preserved: the scan starts at the watermark
on the happy path; a failure regrows the window to exactly the
unacknowledged range.

**Test seam.** `kafkaCommitter` is the one-method interface
(`CommitMessages`) `*kafka.Reader` already satisfies; tests inject a fake
instead of a broker. `Source.Commit`'s public contract is unchanged (still
`(nil, nil)` on success — offsets live in the consumer group).

**Tests** (`internal/registry/builtin/kafka_commit_test.go`, plus the
rewritten `TestKafkaSourceCommitScanBoundedByWatermark` in `builtin_test.go`):

- first commit fails / same-frontier retry succeeds, batch re-submitted intact
- higher frontier re-includes the failed batch
- multi-partition batch failure retried with all partitions' messages
- success clears `pending` exactly; repeat frontier is a clean no-op
- concurrent `Commit` calls over overlapping frontiers (race suite)
- no-committer state refuses to fold unacknowledged messages
- the engine-shaped retry loop (fail, fail, succeed) recovers

## Task B — `overlap: all` safety (`internal/config`, `internal/jobs`)

**The defect** (§A.7). `jobs.Manager` runs every run's engine over the same
Store while each engine owns an independent commit tracker and source
instances: engine B's startup replay re-dispatches A's live uncommitted rows
(double delivery, concurrently); A's post-snapshot seqs become permanent
holes in B's contiguous prefix, so the pipeline checkpoint wedges ≈ at the
newest run's start tail (every overlap episode then replays a full run's
worth of rows, and retention lags behind the wedged position); per-engine
`src_seq` spaces race in `SetSourceState`. At-least-once holds, but the
duplicate amplification and retention starvation are defects, not a
contract.

**The fix — refuse, twice, with the reason.** Phase 1 takes the minimal
safe measure: no pipeline-global commit tracker, no cross-engine
coordinator; the configuration is rejected instead.

1. **Config validation** (`internal/config/loader.go`, diagnostic code
   `cfg_run_overlap`): `run.overlap: all` is an error —
   *"...is incompatible with the durable spool/checkpoint model: concurrent
   runs would replay each other's in-flight rows, wedge the pipeline
   checkpoint and race the source state"*, hint: use `skip` (default) or
   `latest`; concurrent runs return once they share one commit tracker.
   Every surface that loads a document (`run`, `verify`, `deploy`, the LSP's
   loader-backed diagnostics) fails at authoring time.
2. **Runtime admission** (`internal/jobs.New`): a programmatically assembled
   config (the only path that bypasses the loader) still cannot build a
   Manager — belt and suspenders; no Manager means no second concurrent
   engine can ever start.
3. **Surfaced vocabulary updated**: the JSON schema's `run.overlap` enum
   drops `all` (`schemas/pipeline.schema.json`, regenerated via
   `eventboat schema --with-plugins --out`), the LSP completion doc and the
   developer docs (01-architecture, 02-engine, 04-config-pipeline) now state
   the refusal and the reason.

`skip` and `latest` semantics are untouched (loader acceptance pinned by
`TestOverlapAllRefusedSkipLatestUnaffected`; runtime behavior still locked by
`TestJobOverlapSkip` / `TestJobOverlapLatestCancelsAndReruns` / the two
atomic-admission races). Two tests that used `overlap: all` *incidentally*
were updated (`TestAdmissionPoolSharedAndStable` → `skip`; the admin
async-trigger test → `latest`): neither asserted overlap semantics, and the
shared admission pool wiring is overlap-independent (it now serializes
sequential runs).

**Tests**: `TestJobOverlapAllCannotStartConcurrentEngines` (both gates),
`TestOverlapAllRefusedSkipLatestUnaffected`, plus the new loader validation
row.

## Task C — SourceCommitter observability (`internal/engine/sourcecommit.go`)

**The defect.** `commit()` dropped both failure paths on the floor: a failed
`Source.Commit` or `Store.SetSourceState` kept the pending frontier (the
retry semantics were correct) but left no trace — an operator could not tell
a persistently failing state write from a healthy pipeline.

**The contract now** (retry semantics unchanged — same coalescing, same
next-advance/shutdown-flush retry, same monotonic guard):

1. **Every failed attempt ticks**
   `eventboat_source_commit_failures_total{pipeline, node, stage}` —
   `stage="source_commit"` (Source.Commit failed, e.g. a Kafka broker offset
   commit) vs `stage="state_write"` (SetSourceState failed). The counter is
   the per-retry signal.
2. **Logs are transition-gated, not per-retry**: the failure line fires when
   the error *text* changes (first failure of an episode, or a new error
   replacing it) and says explicitly "**NOT persisted**, retrying on the
   next advance"; one recovery line fires when the frontier finally lands
   ("persisted after N failed attempt(s)"). A store failing on every retry
   therefore produces O(distinct failures) log lines, not O(retries).
3. **The shutdown flush reports its own failure** — the last attempt of the
   process: "...shutdown flush could not persist watermark frontier N ...;
   messages beyond the persisted state will be re-delivered on the next
   start". Never silence the final attempt behind the episode gate.
4. **Never misreported as persisted**: `persisted` advances only on a
   successful state write; a nil-state acknowledgement (Kafka: offsets live
   in the broker) closes a failure episode and logs "acknowledged by the
   source", but does NOT advance `persisted` — every later frontier still
   wakes the worker, exactly as before.

Mechanism: the existing `obs.Obs` (new counter created in the static set,
nil-safe helper `RecordSourceCommitFailure`) and the existing
`Options.Logf` (wired per source as `[source <name>] eventboat: ...`).
No new monitoring abstraction.

**Tests** (`internal/engine/sourcecommit_observability_test.go`): engine-level
wiring for both stages (Prometheus-scraped counter values, exactly-one
episode log, recovery line, store left empty on flush failure) and direct
committer unit tests for the log gate (same text once, new text again,
recovery re-arms), the nil-state acknowledgement, and the flush report.

---

## Verification

- `gofmt -l` — clean; `go vet ./internal/...` — clean.
- `go test ./... -count=1` — all packages pass.
- `go test -race ./... -count=1` — all packages pass (includes the new
  concurrent-Kafka-Commit test).

## Modified files

Code: `internal/registry/builtin/kafka.go` · `internal/config/loader.go` ·
`internal/jobs/jobs.go` · `internal/engine/sourcecommit.go` ·
`internal/engine/engine.go` (committer wiring) ·
`internal/engine/admission.go` (comment) · `internal/obs/obs.go` ·
`internal/schema/document.go` · `internal/lsp/completion.go`
Tests: `kafka_commit_test.go` (new) · `builtin_test.go` ·
`job_test.go` (config) · `jobs_test.go` ·
`sourcecommit_observability_test.go` (new) · `obs_test.go` ·
`admin_test.go` (incidental `overlap: all` removals)
Docs/schema: `schemas/pipeline.schema.json` (regenerated) · developer docs
01/02/04/06.

## Remaining limitations (deliberately not addressed in phase 1)

- **`overlap: all` is refused, not fixed.** The real repair — a
  pipeline-global commit tracker shared by concurrent engines plus replay
  ownership (only the first live engine replays), following the established
  shared-admission-pool pattern — is future work, together with the
  source-native verify guard that must refuse native + any concurrent-run
  shape for the same reason (§A.7).
- **No commit retry backoff.** A failing `Source.Commit`/`SetSourceState`
  is retried on the next frontier advance or the shutdown flush; a quiet
  pipeline with a failing store still retries only when progress happens.
  The counter makes the condition visible; pacing retries is not in scope.
- **Kafka commit failures still surface only via the committer path**: the
  source itself does not self-retry between advances (unchanged by design —
  Commit is engine-driven), and a failure persisting to shutdown widens the
  next start's redelivery window by design (at-least-once, never loss).
- **The `state == nil` fast path keeps `persisted` at 0 for Kafka-shaped
  sources** (pre-existing): correct for wake semantics, but it means
  `pending > persisted` is the normal state for them — the flush-failure
  log is gated on an actual error, not on that inequality.
- **Power-loss caveat unchanged**: `synchronous=NORMAL` + WAL may lose
  recent frames on power loss, widening the replay window
  ([persistence-review](persistence-review.md)) — pre-existing, documented.
- **Source-native durability is not implemented**; the follow-up review's
  implementation-phase obligations (N1/N2, `flushAttempted` decoupling, the
  A.6 test suite) remain open for the phase that opts into it.

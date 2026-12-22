# Migration Plan — Source-Native Durability

**Companion to [simplification-proposal.md](simplification-proposal.md).**
Staged, incremental, each phase independently shippable and revertible. The
current public configuration and API are preserved: every change is additive,
and the default behavior (`durability: spool`) is byte-identical to today's.

Guiding order: **observability fixes → capability plumbing → engine mechanics
→ configuration surface.** No phase rewrites a subsystem; no phase mixes
unrelated changes.

---

## Phase 0 — correctness-of-record fixes and capability plumbing

**Scope.** Three small, independent changes that stand on their own and are
prerequisites (or hardening) for everything after:

1. Surface `sourceCommitter` failures: today a failed `Source.Commit` or
   `SetSourceState` returns silently
   ([sourcecommit.go:114](../../internal/engine/sourcecommit.go:114)) — no
   log, no metric. Add a retry/failure counter (`eventboat_source_commit_failures_total`)
   plus a rate-limited `Logf` line.
2. Fix the invariant-count mismatch: [engine.go:5](../../internal/engine/engine.go:5)
   says "seven invariants"; README and
   [invariants_test.go](../../internal/engine/invariants_test.go) say eight.
3. Declare the `resumable` capability on the three sources that own a resume
   position: kafka, file, sql (capability strings already exist as a mechanism
   — `pull`, `finite` — [registry.go:406](../../internal/registry/registry.go:406)).
   http_server and cron deliberately do not declare it.

**Files.** `internal/engine/sourcecommit.go`, `internal/obs/obs.go`,
`internal/engine/engine.go` (doc comment), `internal/registry/builtin/{kafka,file_source,sql_source}.go`,
related tests.

**Dependencies.** None.

**Behavioral changes.** New metric/log output only. Capability strings are
informational today (surfaced in `plugin catalog`); nothing consumes them
yet.

**Tests.** A committer-failure injection test (wrap a source whose `Commit`
errors; assert counter increments and the pending frontier still flushes on
the next advance); catalog golden updates for capabilities.

**Acceptance.** CI green; `plugin catalog` shows `resumable` on kafka/file/sql
and not on http_server/cron.

**Risks / rollback.** Negligible; revert commits individually.

---

## Phase 1 — engine mechanics (Options-only, no config surface)

**Scope.** Everything the engine needs to run without per-message spool
writes, exposed only through `engine.Options` (testkit/testrun consume it;
no YAML yet):

1. `engine.Options.Durability` (`DurabilitySpool` default /
   `DurabilitySourceNative`).
2. In-memory seq allocation in `admit` when native
   ([admission.go:169](../../internal/engine/admission.go:169) call site),
   seeded above the store's spool maximum at `Run` start; refusal branch
   (spool failure) is unreachable in native mode by construction.
3. `replaySpool` untouched — native runs still drain durable-era rows first
   (transition semantics, proposal §6).
4. `persistCheckpoint`: ensure `flushAttempted` advances with every commit
   advance in native mode so `Quiesced`/`WaitCommit` never wedge
   ([engine.go:612](../../internal/engine/engine.go:612)); `SetCheckpoint`
   remains called (rare, replayed-era rows only).
5. Bounded in-memory outstanding registry `seq → msg` for `Abandon` payloads
   (set in `admit`, cleared on terminal; consulted before the spool page walk
   in [engine.go:1096](../../internal/engine/engine.go:1096)).

**Files.** `internal/engine/{admission,engine}.go`,
`internal/engine/{admission,engine}_test.go`, new
`internal/engine/native_durability_test.go`, `internal/testkit` (expose the
option in harness builders).

**Dependencies.** Phase 0 item 1 (health signal used by new tests).

**Behavioral changes.** None by default. With
`Options.Durability = DurabilitySourceNative`: no `spool` rows for new
messages; no `AppendSpool` latency; identical commit/ack/DLQ behavior.

**Tests** (the acceptance core — each mirrors an existing invariant test in
native mode):

- Native variant of invariant 3 → replaced by *S9 semantics*: kill the
  engine mid-flight with kafka/file/sql-style resumable fake sources
  (`testkit` fakes already implement watermark state); assert re-delivery
  from `Init(state)` covers the unacked tail (duplicates allowed, no loss).
- Native variant of invariant 4: DLQ write failure still blocks commit (the
  DLQ store is untouched by the mode).
- Native fan-out/optional-branch test (invariant 5 shape) — should pass
  unchanged, proving the tracker is mode-blind.
- Abandon-in-native: cancel a run with outstanding messages; assert DLQ rows
  are written from the in-memory registry and the gate fully releases.
- Mode-switch tests: durable→native replays the old tail exactly once;
  native→durable resumes appending.
- `Quiesced`/`WaitCommit` complete in native mode (no wedge on
  `durableThrough`).
- Seq-space test: replayed durable-era rows + native seqs keep the
  contiguous-prefix sweep advancing (no phantom holes).

**Acceptance.** All existing tests pass unmodified (default mode untouched);
the new native suite passes under `-race`; a before/after micro-benchmark
(`BenchmarkCommitThroughputSQLite`-style with `DurabilitySourceNative`)
demonstrates the admission-latency drop.

**Risks / rollback.**
- *Risk:* seq-space mixing bugs (holes) — mitigated by the seeding rule and
  the dedicated seq-space test; the hole barrier still defends the boundary.
- *Risk:* `Abandon` registry leaks (map entries not cleared) — bounded by the
  gate; add a leak assertion to the abandon test.
- *Rollback:* the option defaults to spool; removing the feature flag reverts
  to phase-0 state. No schema or config involved.

---

## Phase 2 — configuration surface, verify guard, documentation

**Scope.** Make the policy operator-visible and safe:

1. YAML: optional top-level `durability: spool | source_native` (default
   `spool`). Loader, strict-mode vocabulary, diagnostics code
   (`cfg_durability`), schema doc update
   (`schemas/pipeline.schema.json`, `internal/schema/document.go`).
2. Verify guard: `source_native` requires every source node's plugin to
   declare the `resumable` capability; error lists offending nodes and the
   reason. Surfaces identically on CLI verify, MCP, admin, LSP (they all
   share the one composition).
3. CLI/daemon passthrough: `run`, `trigger`, daemon deploys inherit the
   config policy; no new flags.
4. Observability: pipeline metrics labeled by durability mode.
5. Docs: README reliability section gains one paragraph ("durable by default;
   source-native mode for pipelines whose sources own recovery — no spool
   rows, no local replay window"); `docs/developer/02-engine.md` mode notes;
   CHANGELOG entry.

**Files.** `internal/config/{config,sections,diagnostics}.go`,
`internal/schema/document.go`, `schemas/pipeline.schema.json`,
`internal/verify/verify.go` (+ tests), `internal/cli/{run,trigger,mcp}.go`,
`internal/obs/obs.go`, docs.

**Dependencies.** Phases 0 (capability) and 1 (engine mechanics).

**Behavioral changes.** Opt-in only. Old binaries reject the new key loudly
(strict loader) — acceptable pre-1.0 per the compatibility note in the
proposal §5; the schema ships in the same release.

**Tests.** Verify-level: guard accepts kafka/file/sql pipelines, rejects
http_server/cron/mixed with actionable messages; strict-loader round-trips;
LSP completion for the new key; config migrate/show handle it.

**Acceptance.** A kafka→file pipeline with `durability: source_native` runs,
crashes (kill -9), restarts, and delivers every message at-least-once with
zero `spool` rows written (assert store row counts); the same YAML with an
http_server source fails verification with a message naming the node.

**Risks / rollback.**
- *Risk:* operators misread the missing replay window as a bug — mitigated by
  the guard error text and docs.
- *Rollback:* default unchanged; the feature can be hidden by reverting the
  config-key commit alone (engine machinery from phase 1 remains dormant).

---

## Phase 3 — optional follow-ups (independently valuable, not on the critical path)

1. **Watermark pacing** for extreme-rate native pipelines: persist
   `source_state` at most every N messages / T ms (widens only the duplicate
   window). Knob under `limits:`; default off.
2. **Per-source synchronous durability** for mixed pipelines (http durable,
   kafka native) — only if a real workload demands it; requires the mixed
   seq-space design explicitly deferred in proposal §4.1.
3. **Small SIMPLIFY items** from the survey: share the engine-lifecycle
   boilerplate between `ops.DeadLetterReplay` and `cli replay`'s standalone
   transport; unify the three job-history read routes behind one helper.
4. **Publish the benchmark pair** (durable vs native admission) in
   `docs/tuning.md` so operators can predict their ceiling.

**Dependencies.** Phase 2. **Rollback.** Each item independent.

---

## Cross-phase invariants

- The **default configuration's** observable behavior never changes in any
  phase; all eight `TestInvariant_*` tests run unchanged in every CI pass.
- No public interface (`Source`, `Sink`, `Transform`, `Codec`, `Engine`,
  `Store` facets) changes signature; the only API additions are
  `engine.Options.Durability` and one YAML key.
- No database schema migration in any phase (native mode writes *fewer*
  rows; old rows remain valid and replayable).
- Every phase is a revertible commit series; phase 1's flag and phase 2's key
  default to today's semantics.

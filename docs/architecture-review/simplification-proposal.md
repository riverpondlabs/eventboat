# Simplification Proposal — Eventboat

**Companion to [architecture-review.md](architecture-review.md),
[persistence-review.md](persistence-review.md),
[reliability-model.md](reliability-model.md).** This document validates (and
bounds) the working hypothesis, proposes the smallest architecture that
satisfies the required guarantees, and delivers the final decision matrix.

---

## 1. The hypothesis, validated against the implementation

| Hypothesis | Verdict | Evidence |
|---|---|---|
| 1. Eventboat should primarily be a DAG event processing engine | **Confirmed** | The DAG/commit/delivery core ([engine.go](../../internal/engine/engine.go), [nodes.go](../../internal/engine/nodes.go)) is the product; persistence is one facet behind `Store` ([engine.go:293](../../internal/engine/engine.go:293)) |
| 2. Message lifecycle should be independent of persistence | **Confirmed, nearly true already** | `admission.admit` isolates the spool append to one call site ([admission.go:169](../../internal/engine/admission.go:169)); the tracker is pure in-memory |
| 3. Sources should own ack + recovery semantics | **Confirmed — they already do** | `Source.Init(state)/Commit(frontier)` ([registry.go:93](../../internal/registry/registry.go:93)); kafka/file/sql each implement resume positions |
| 4. Engine manages execution/concurrency/backpressure/fan-out/completion | **Confirmed — already so** | gate, `commitTracker`, `writeBatch` retry merge |
| 5. SQLite should be optional per message | **Confirmed with a boundary** | Optional for kafka/file/sql; **not** for http_server/cron (persistence-review §3) |
| 6. Durable processing stays available | **Confirmed — it stays the default** | Nothing is removed |

The hypothesis is directionally right but its naive form ("remove the spool")
would break the 202 contract and cron tick delivery. The boundary is the
*source class*, which is exactly what the `Source` interface already models.

## 2. Why not "two execution modes"

The brief proposed Standard Mode (in-memory admission, no per-message SQLite)
and Durable Mode (today's behavior) and asked whether two modes are necessary
or a simpler configuration model achieves the same. Findings:

- A mode pair implies mode-conditional behavior *inside* the engine (two
  admission paths, two recovery paths) — precisely the fork the constraints
  forbid, and the code needs none of it: **admission already funnels the spool
  append through one call site, and `Run`'s replay works whether or not new
  rows appear.**
- "Standard vs durable" is the wrong axis: the correct axis is *which sources
  can recover themselves*. A pipeline mixing kafka and http_server is neither
  standard nor durable — it is "durable for http's rows only", a shape that
  per-source spooling would support but which we defer (§5.3).
- Therefore: **one engine, one optional config key, one verify guard.**
  `durability: spool` (default — today's behavior) or
  `durability: source_native` (allowed only when every source owns a resume
  position). No new interfaces, no mode dispatch outside two `if`s.

The name is chosen to state the mechanism, not a marketing tier:
*source-native durability* = the sources' own positions are the durability.

## 3. The change, precisely

### 3.1 Admission (the only hot-path change)

In [admission.go](../../internal/engine/admission.go), live/inject modes:

```go
// today
seq, err = e.Store.AppendSpool(...)   // refusal on error

// proposed
if e.Opts.Durability == DurabilitySpool {
    seq, err = e.Store.AppendSpool(...)      // unchanged, incl. refusal
} else {
    seq = e.nextSeq.Add(1)                   // in-memory, monotonic
}
```

Seq-space safety: the local counter is seeded above the store's current spool
maximum at `Run` start (one query, or `checkpoint + max-page probe`), and
`replaySpool` — which still runs — registers all pre-existing rows *before*
`startSources` (the existing phase order, [engine.go:685](../../internal/engine/engine.go:685)).
Arrival order therefore remains: replayed rows (≤ seed), then native seqs
ascending. The contiguous-prefix sweep, hole barrier, `removed` marks and
straggler registration ([commit.go](../../internal/engine/commit.go)) remain
correct — the barrier simply never trips for native seqs because allocation
and `arrived` share the admission critical section.

Replay/inject semantics in native mode: inject mode (operator replay of dead
letters, `InjectAt`) also allocates locally — dead-letter payloads already
live in the DLQ, so nothing is lost; the injected row's re-failure re-records
a DLQ entry as today.

### 3.2 What deliberately does NOT change

- `commitTracker` — untouched, both modes.
- `sourceCommitter` — untouched.
- `replaySpool` — untouched and still runs (drains any durable-era rows;
  no-op when there are none). This also makes **mode switching safe**:
  durable→native replays the old tail once; native→durable simply starts
  appending again.
- `persistCheckpoint` — still called on advance; `SetCheckpoint` becomes
  cheap-and-rare (only replayed-era rows advance it). Retention sweeps
  become inert. `durableThrough`/`flushAttempted` must still track advances
  so `Quiesced`/`WaitCommit` do not wedge (one-line attention point, listed
  in the migration plan).
- Store schema, writer, facets, lease — untouched.
- All eight invariant tests keep running against the default (durable) mode.

### 3.3 The verify guard

`durability: source_native` verifies only if every source node's plugin
declares the capability `resumable` (the registry already carries capability
strings — [registry.go:406](../../internal/registry/registry.go:406), used by
`pull`/`finite` today). Builtins: kafka/file/sql declare it; http_server/cron
do not. Error message names the offending nodes and the reason ("no
client-visible retry contract"). Third-party sources opt in by declaring the
capability and implementing `Init`/`Commit` resume correctly — the contract
already documented on `Source`.

### 3.4 Abandon in native mode

`Engine.Abandon` currently reads outstanding payloads from the spool
([engine.go:1096](../../internal/engine/engine.go:1096)). Native mode adds a
bounded in-memory registry `seq → msg` (set in `admit`, removed on
commit/forceTerminal; capacity ≤ `max_in_flight` by the gate — the same
messages the DAG channels already hold). `Abandon` consults the registry
first, the spool second (durable-era rows). Cost: one map + mutex in
`admission`, mirroring the existing `acquired` ledger.

### 3.5 Observability

New/changed signals: `eventboat_spool_append` and `spool_depth` naturally
idle in native mode (no code change); add `eventboat_durability_mode` info
gauge or a config label on existing pipeline metrics, plus the committer
failure counter (phase 0 fix — today `Source.Commit` errors are silent,
[sourcecommit.go:114](../../internal/engine/sourcecommit.go:114)).

## 4. What we deliberately do NOT do

1. **No per-source spooling in v1 of this** (http rows durable, kafka rows
   not, one pipeline). It requires a mixed seq space or per-source namespaces,
   reopening the hole-barrier problem. Deferred until a real workload asks.
2. **No generic persistence SPI / pluggable stores.** Two backends behind
   three facets suffice; the policy lives above the store, not inside it.
3. **No forked commit tracker, no mode-conditional recovery code.**
4. **No removal of CESQL/Starlark/WASM/LSP/plugins** — see §7 matrix; the
   peripheral survey found thin, purposeful layers, not duplicated
   abstractions (the one flagged item, CESQL, is frozen rather than removed).
5. **No change to the default.** Every existing pipeline keeps byte-identical
   behavior; native durability is opt-in and guarded.

## 5. Compatibility

- **YAML:** one optional key (proposal: top-level `durability:
  spool|source_native`, default `spool`). Strict loaders reject unknown keys,
  so absence = old binaries' behavior unchanged; old binaries reading a new
  config fail loudly at the unknown key — acceptable pre-1.0, and the schema
  doc (`schemas/pipeline.schema.json`) ships in the same release.
- **Go API:** `engine.Options` gains one field (`Durability`); no signature
  changes. `Engine`, `Store`, `Source`, `Sink` interfaces unchanged.
- **Store schema:** unchanged; native mode simply writes fewer `spool` rows.
- **CLI:** no new flags required; `run`/`trigger` inherit the config's
  policy. (`--ephemeral` remains a separate, orthogonal switch: no store at
  all.)

## 6. Transition semantics (mode switching)

| Switch | Behavior |
|---|---|
| durable → native | First native `Run` still replays un-checkpointed durable rows (replaySpool unchanged) — at-least-once preserved; thereafter no new rows |
| native → durable | Spool appends resume; the checkpoint is behind (last durable position), so pre-switch native messages are **not** in the spool — they were covered by source watermarks at the time; no action needed |
| native, crash | Sources `Init(state)` from the last persisted watermark and re-deliver above it (S9) |

## 7. Final decision matrix

| Component | Verdict | Rationale / action |
|---|---|---|
| **SQLite Spool** | **OPTIONAL** | per-pipeline `durability` policy; default on; required-class sources (http_server, cron) force durable via guard |
| **Checkpoint** | **OPTIONAL** | rides the spool; becomes inert, never deleted |
| **Commit Tracker** | **KEEP** | in-memory core; correct in both modes; do not fork |
| **Source Committers** | **KEEP** | ack gating + watermark persistence; add failure counter/log (phase 0) |
| **Source watermarks (`source_state`)** | **KEEP** | backbone of source-native recovery; 1 row/source, coalesced |
| **DLQ + retention** | **KEEP** | invariant 4; terminal-only; both modes |
| **Replay (crash)** | **OPTIONAL** | rides the spool; stays correct for transitions |
| **Replay (operator: `replay --dlq/--spool/--job`)** | **KEEP** | product feature; `--spool` window absent in native mode (documented trade-off) |
| **Job History** | **KEEP** | jobs domain; unchanged |
| **Group-commit writer** | **KEEP** | the single write path; serves all remaining writes |
| **In-memory store (`--ephemeral`)** | **KEEP** | tests + ephemeral runs; orthogonal to the policy |
| **Plugin runtime (gRPC + compile-in)** | **KEEP** | extension ladder; no dlopen runtime exists to remove |
| **CEL host** | **KEEP** | default predicate language; also order_key/--where/repl |
| **CESQL host** | **KEEP (frozen)** | isolated behind `WhenPredicate`; TCK-tested; no feature growth; revisit if CloudEvents interop proves load-bearing |
| **Starlark host** | **KEEP** | core transform tier |
| **WASM host** | **KEEP** | sandbox tier; documented budget model |
| **Jobs manager + schedule** | **KEEP** | well-factored; owns job-mode scheduling (cron *source* stays for continuous pipelines) |
| **Ops service** | **KEEP** | single implementation behind all shells |
| **Admin REST / MCP / CLI shells** | **KEEP** | deliberate agent-native strategy; thin by construction |
| **LSP** | **KEEP (defer enhancements)** | zero deps; reuses verify/schema |
| **verify / overlay / explain** | **KEEP** | single composition; recent features |
| **testkit/testrun/recipes** | **KEEP** | `eventboat test` is a product feature |
| **Observability (obs)** | **KEEP** | nil-safe OTel surface; add durability label + committer error counter |
| **Hole barrier / removed marks / straggler code** | **KEEP (no action)** | load-bearing in durable mode, inert in native mode |
| **Silent committer failures** | **FIX** | count + rate-limited log (phase 0) |
| **Invariant-count doc mismatch (7 vs 8)** | **FIX** | one-line doc fix (phase 0) |

## 8. Peripheral survey summary (evidence for §7)

Non-test line counts from the subsystem surveys:

- **Expression/scripting:** celhost 148; cesqlhost 262 (+1,155 vendored TCK;
  deps `cloudevents/sdk-go` v2 + sql/v2); starhost 872; wasmhost 542
  (wazero). Exactly two `when:` dialects (CEL default, CESQL via
  `when: {lang: cesql}` — [sections.go:524](../../internal/config/sections.go:524),
  dispatch [ir.go:274](../../internal/ir/ir.go:274)); Starlark/WASM are
  transform-only, mutually exclusive. No Go-dlopen plugin runtime exists;
  gRPC runtime 989 lines + 1,247 generated.
- **Ops/services:** ops 2,162 (deploy/rollback, instance state machine,
  leases, status, tail, DLQ query/replay, dry-run diff, label selectors);
  admin 625 (REST+SSE+UI, one security middleware); mcpserver 253 (16 tools,
  official Go SDK); lsp 1,539 (hand-rolled JSON-RPC, reuses verify);
  cli 3,629 (14 verbs); jobs 845 + schedule 29; obs 544.
  Duplication found: two DLQ-replay transports (daemon-live vs
  CLI-standalone) sharing `dlq.Select`; job history read via three routes —
  both acceptable, noted as small SIMPLIFY candidates only.

None of these carries the systemic cost of the mandatory spool; none warrants
removal under the review's constraints.

## 9. Expected effects

- **Performance:** native-mode admission removes the group-commit round from
  every message — the durable-path measurements (persistence-review §4:
  ~9–20K msg/s SQLite vs ~122K msg/s in-memory bookkeeping on the same box)
  bound the gain; realistic pipelines see sink-write costs too, so the
  admission tax share varies.
- **Simplicity:** no code removed in v1; the *systemic* simplification is
  that the subtlest durability machinery becomes opt-in pressure rather than
  mandatory for every deployment, and the concept model ("who re-delivers
  this message?") becomes explicit in configuration.
- **Maintainability:** one policy dimension, one guard, zero new interfaces.
- **Extensibility:** third-party sources gain a declared path to
  high-throughput ingestion (declare `resumable`, implement resume).

The staged implementation with files, tests, acceptance criteria and rollback
is in [migration-plan.md](migration-plan.md).

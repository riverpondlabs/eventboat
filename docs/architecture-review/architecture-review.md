# Architecture Review — Eventboat

**Scope:** full-repository architecture review, read-only. Every claim below is
anchored in the current implementation (v0.4.1, commit `156d131`), not in the
design documents. Companion documents:
[reliability-model.md](reliability-model.md) ·
[persistence-review.md](persistence-review.md) ·
[simplification-proposal.md](simplification-proposal.md) ·
[migration-plan.md](migration-plan.md)

---

## 1. Question under review

> Can Eventboat remain a reliable DAG event processing engine without requiring
> every message to pass through SQLite before execution?

Short answer, developed over the rest of this document:

**Yes for pipelines whose sources own a durable resume position (kafka, file,
sql) — at-least-once is preserved by source-native redelivery and the spool is
redundant for reliability there. No for push sources without a client-visible
retry contract (http_server, cron) — for those, the local spool is the only
durability for the acknowledged-but-unprocessed window.** Therefore the right
architecture is not "remove SQLite" and not "two engines", but a per-pipeline
durability policy in which the mandatory per-message spool write becomes
opt-in-by-source-class, while everything else (commit tracker, source
committers, DLQ, job history, watermarks) stays exactly as it is.

---

## 2. Current architecture, as implemented

### 2.1 The execution spine

```
                ┌────────────────────────────────────────────────────────┐
                │                       Engine                            │
                │                                                        │
  Source ──emit─▶ admission.admit ──▶ commit.arrived ──▶ dispatchFrom     │
  (Run/Pull)     │  1. gate slot      │  (outstanding=1,   │  decode      │
                │  2. stamping        │   srcRef FIFO)     │  fanOut      │
                │  3. AppendSpool ◀───┼─── SQLite (durable,└────chans────▶ transforms
                │     (SYNCHRONOUS)   │     group-commit)        │         │
                │                     │                          ▼         │
                │                     │                       sinks (batch)│
                │                     │                          │         │
                │   commitTracker ◀───┴────── done(seq) per terminal branch│
                │   contiguous prefix sweep                              │
                │      │                                                 │
                │      ├── onCommit ─▶ release gate slot, metrics, span   │
                │      └── persistCheckpoint                             │
                │             ├── Store.SetCheckpoint (durable)          │
                │             ├── spool/DLQ retention sweeps             │
                │             └── sourceCommitter.post(frontier)          │
                │                    ├── Source.Commit (ack: Kafka        │
                │                    │   offsets, file bytes, SQL cursor) │
                │                    └── Store.SetSourceState (durable)   │
                └────────────────────────────────────────────────────────┘
```

Message lifecycle today (live mode), with the code path:

| Step | Where | Durable? |
|---|---|---|
| 1. Backpressure gate slot | [admission.go:117](../../internal/engine/admission.go:117) (`admit`) | no |
| 2. Stamp identity (`message_id`, `ingest_time`, `source`, `MetaStamps`) | [admission.go:128](../../internal/engine/admission.go:128) | no |
| 3. **Spool append** | [admission.go:169](../../internal/engine/admission.go:169) → `Store.AppendSpool` | **yes — synchronous, blocks visibility** |
| 4. Commit registration | [admission.go:198](../../internal/engine/admission.go:198) → `commitTracker.arrived` | no |
| 5. Dispatch into DAG | [admission.go:203](../../internal/engine/admission.go:203) → `dispatchFrom` | no |
| 6. Branch execution (fan-out, transforms, sinks, retries) | [nodes.go](../../internal/engine/nodes.go) | no |
| 7. Terminal branch events | `commitTracker.done` ([commit.go:183](../../internal/engine/commit.go:183)) | no |
| 8. Contiguous-prefix sweep → commit | [commit.go:196](../../internal/engine/commit.go:196) `advanceLocked` | no |
| 9. Checkpoint persist | [engine.go:527](../../internal/engine/engine.go:527) `persistCheckpoint` | yes (attempted) |
| 10. Source ack + watermark persist | [sourcecommit.go:107](../../internal/engine/sourcecommit.go:107) `commit` | yes (async, coalesced) |
| 11. Spool trim below checkpoint − retention | [engine.go:564](../../internal/engine/engine.go:564) | yes |

The seven (README says eight — see §6.4) reliability invariants are locked by
`TestInvariant_*` in [invariants_test.go](../../internal/engine/invariants_test.go):
spool-before-visible, checkpoint-after-commit, kill-9 replay, DLQ-write-blocks-
commit, optional-branch isolation, stable message id across redelivery, cursor
watermark ≤ committed, and branch map isolation.

### 2.2 Component inventory (what exists, how big)

Non-test Go lines, measured on this tree:

| Component | Files | Non-test lines | Role |
|---|---|---|---|
| Engine core | `internal/engine/{engine,admission,commit,sourcecommit,nodes}.go` | 2,684 | DAG execution, admission, commit tracking, delivery |
| Store (SQLite + memory) | `internal/store/` | 2,425 | spool, checkpoint, source_state, dead_letter, job_run |
| — of which group-commit writer | `internal/store/writer.go` | 688 | single write path, batching, coalescing |
| Registry + builtins | `internal/registry/` | ~4,775 | plugin model + 5 sources, 5 sinks, 4 transforms, 5 codecs |
| Expression hosts | `internal/lang/{celhost,cesqlhost,starhost}` | 1,282 | CEL 148, CESQL 262, Starlark 872 |
| WASM host | `internal/wasmhost/` | 542 | wazero sandbox |
| gRPC plugins | `internal/rpcplugin/` + generated proto | 989 + 1,247 gen | out-of-process plugins |
| Jobs runtime | `internal/jobs/` + `internal/schedule/` | 874 | scheduling, catchup, overlap, run history |
| Ops service | `internal/ops/` | 2,162 | deploy/lifecycle/status/DLQ/replay |
| Admin REST + UI | `internal/admin/` | 625 | HTTP shell over ops |
| MCP server | `internal/mcpserver/` | 253 | 16 tools over ops |
| LSP | `internal/lsp/` | 1,539 | editor diagnostics/completion/hover |
| CLI | `internal/cli/` + `cmd/` | 3,629 | 14 verbs |
| Observability | `internal/obs/` | 544 | OTel metrics/traces |
| verify / overlay / explain | `internal/{verify,overlay,explain}` | 987 | config gates |
| testkit / testrun / recipes | `internal/{testkit,testrun,recipes}` | 1,114 | `eventboat test` machinery |

The reliability core (engine + store) is ~5,100 lines for the whole durable
spine — **not** bloated in absolute terms. The review question is therefore not
"delete a monster" but "which of these writes are load-bearing for which
guarantee, and is the mandatory one on the hot path of every message the
smallest architecture that satisfies them?"

---

## 3. Review area A — admission and message lifecycle

### 3.1 What admission does today

`admission.admit` ([admission.go:109](../../internal/engine/admission.go:109))
is one function with three modes (live/replay/inject) differing only in request
fields. Its responsibilities, in order:

1. acquire a backpressure slot (gate `chan struct{}`, capacity `HighWatermark`
   = `limits.max_in_flight`, default 10,000 — [engine.go:117](../../internal/engine/engine.go:117));
2. stamp identity and metadata;
3. append to the durable spool **and treat failure as refusal** — the message
   is never dispatched ([admission.go:175](../../internal/engine/admission.go:175));
4. register with the commit tracker (`arrived`);
5. dispatch into the DAG.

The separation of these five responsibilities is clean. The only one that
touches persistence is (3), and it is isolated to a single call site plus its
error branch. **The admission module is already shaped exactly like the
proposed "simplified" admission; the only change a lighter mode requires is
making step 3 conditional.** That is a strong signal that the hypothesis
("admission should assign identity, enforce limits, dispatch, track lifecycle —
persistence optional") matches how the code already wants to be structured.

### 3.2 What the synchronous spool actually buys on this path

Invariant 1 ("not visible before durable") is the load-bearing guarantee of the
202-response the http_server source returns ([http.go:66](../../internal/registry/builtin/http.go:66):
`emit` returns nil only after `AppendSpool` succeeded, then the handler writes
`202 Accepted`). It also converts a spool failure into a *source* failure
(refusal → `SourceErrors` → engine stop), which is the documented "loud over
silent" policy ([registry.go:93](../../internal/registry/registry.go:93)).

For sources that hold their own durable position — kafka (consumer-group
offsets), file (byte offsets per file id), sql (keyset cursor) — the same
guarantee (no loss) is already provided by *the source re-delivering everything
above its committed watermark*. In those pipelines the spool is a second,
redundant durable copy of data that the upstream system already retains. The
only additional properties it provides are (a) a local operator replay window
(`replay --spool`, retention 10,000 rows — [engine.go:123](../../internal/engine/engine.go:123))
and (b) a payload source for `Abandon`'s dead letters. Neither is a reliability
invariant; both have substitutes (DLQ rows; an in-memory outstanding registry).

Detailed evidence is in [persistence-review.md](persistence-review.md) §2–3.

### 3.3 Lifecycle diagrams

Current (durable, every pipeline):

```
emit ─▶ gate ─▶ stamp ─▶ SQLite append (fsync'd group commit) ─▶ arrived ─▶ dispatch
                     │              ▲
                     └── refusal ───┘  (append fails: message never visible;
                                        source decides retry/fail)
terminal: all branches done ─▶ sweep ─▶ commit ─▶ checkpoint write ─▶ source ack
```

Proposed (standard mode, sources that own recovery — see
[simplification-proposal.md](simplification-proposal.md)):

```
emit ─▶ gate ─▶ stamp ─▶ local seq (in-memory counter) ─▶ arrived ─▶ dispatch
                     │
                     └── (no refusal path: nothing to refuse; gate/shutdown
                          still produce the ctx-error verdict)
terminal: all branches done ─▶ sweep ─▶ commit ─▶ source ack (unchanged)
```

Everything between `arrived` and `commit` — the DAG, retries, fan-out
accounting, DLQ, backpressure release — is byte-for-byte the same code in both
modes.

---

## 4. Review area B — commit tracker and source committers

### 4.1 The five concepts, current colocation

The task asks whether these are unnecessarily combined:

| Concept | Where it lives today | Coupled to SQLite? |
|---|---|---|
| Branch completion | `commitTracker.outstanding` deltas ([commit.go:121](../../internal/engine/commit.go:121)) | no |
| Message execution completion | contiguous-prefix sweep, `justCommit` ([commit.go:196](../../internal/engine/commit.go:196)) | no |
| Source acknowledgement | `sourceCommitter.commit` → `Source.Commit` ([sourcecommit.go:107](../../internal/engine/sourcecommit.go:107)) | no |
| Durable checkpoint | `Engine.persistCheckpoint` ([engine.go:527](../../internal/engine/engine.go:527)) | yes |
| Persistence cleanup | spool/DLQ retention inside `persistCheckpoint` ([engine.go:564](../../internal/engine/engine.go:564)) | yes |

The coupling is real but already localized: the tracker itself is pure
in-memory; persistence hangs off two callbacks (`onCommit`, `onAdvance`). The
invocation order (sweep → onCommit releases the gate slot → onAdvance persists)
is what makes "execution completion" imply "persistence attempted"
(`durableThrough`, [engine.go:612](../../internal/engine/engine.go:612)).

**Assessment: the concept separation is better than the task's framing
assumes.** The genuinely entangled pieces are:

- the checkpoint's identity as a *spool* position (it only means "replay
  beyond this row"), which makes it meaningless without the spool;
- the retention sweeps riding the checkpoint flush;
- `Abandon` reading outstanding payloads from the spool via `ReplayPage`
  ([engine.go:1096](../../internal/engine/engine.go:1096)).

Fan-out semantics are correct and must be preserved verbatim: a message
completes only when all required branches reach terminal state
(`commit.add(seq, len(matched)-1)` at [engine.go:1239](../../internal/engine/engine.go:1239));
optional branches that fail call `done` and count `OptionalDrops` instead of
dead-lettering ([nodes.go:308](../../internal/engine/nodes.go:308)); injected
replays always travel a synthetic *required* edge so a re-failure dead-letters
rather than silently drops ([engine.go:1311](../../internal/engine/engine.go:1311)).
Invariant 5 and the adversarial suites lock this.

### 4.2 Complexity that exists only because the spool is mandatory

Three of the subtlest mechanisms in `commit.go` exist to defend the seam
between the *durable append* and the *in-memory registration*:

1. **The hole barrier** (`advanceLocked`, [commit.go:196](../../internal/engine/commit.go:196)):
   an absent seq is a hole (appended but `arrived` not yet run), not a
   committed message — because `AppendSpool` (store goroutine, group commit)
   and `arrived` (source goroutine) are separated by a scheduling gap.
2. **`removed` marks** for `forceTerminal` ([commit.go:167](../../internal/engine/commit.go:167)):
   intentional absence vs. hole, same seam.
3. **Straggler registration** ([commit.go:133](../../internal/engine/commit.go:133)):
   the `forceTerminal`-vs-`arrived` race, same seam.

With in-memory seq allocation, allocation and registration happen in the same
critical section and the seam disappears — but these defenses remain correct
(inert) when the spool is off and required when it is on. **Recommendation:
keep them untouched.** Forking the tracker into spooled/native variants would
be the "large generic framework" the design constraints forbid. See
[simplification-proposal.md](simplification-proposal.md) §3.

### 4.3 Source committers

`sourceCommitter` ([sourcecommit.go](../../internal/engine/sourcecommit.go)) is
342 lines implementing: coalesced max-frontier, monotonic persisted guard,
async worker, shutdown flush with a bounded non-cancelled context, and the
deliberate decoupling that lets the file source hold its lock across `emit`
([file_source.go:146](../../internal/registry/builtin/file_source.go:146)).

**Assessment: correct, necessary in every mode, keep.** One defect worth
fixing regardless of any architectural change: a failed `Source.Commit` or
`SetSourceState` is silently dropped ([sourcecommit.go:114](../../internal/engine/sourcecommit.go:114)–
`if err != nil || state == nil { return }` — no log, no metric). During a Kafka
rebalance or a store hiccup this makes the watermark lag invisible. A counter
plus a rate-limited log is a ~10-line fix; listed in the migration plan
(phase 0).

---

## 5. Review areas C & D — sources and persistence

Summarized here; full analysis in [persistence-review.md](persistence-review.md).

### 5.1 Per-source reliability semantics (verified from code)

| Source | Acquisition | Ack | Recovery mechanism | Ordering | Needs local spool for no-loss? |
|---|---|---|---|---|---|
| **kafka** ([kafka.go](../../internal/registry/builtin/kafka.go)) | serial `FetchMessage` loop; per-fetch `srcSeq`; `pending[srcSeq]` map | `CommitMessages` of the contiguous ≤-frontier set ([kafka.go:81](../../internal/registry/builtin/kafka.go:81)) | consumer group offsets — broker redelivers uncommitted | per-partition from broker; cross-partition order not guaranteed (and not claimed) | **No** |
| **http_server** ([http.go](../../internal/registry/builtin/http.go)) | handler goroutines; per-request `srcSeq` under mutex | 202 only after durable emit | **the spool is the recovery mechanism**; client retry on 503 only | none (concurrent handlers) | **Yes** (or redefine the 202 contract) |
| **file** ([file_source.go](../../internal/registry/builtin/file_source.go)) | poll loop; per-file byte offsets; rotation/truncation fingerprints | `Commit` folds pending ends into per-file `committed` ([file_source.go:1005](../../internal/registry/builtin/file_source.go:1005)); state v2 JSON | persisted per-file offsets (`source_state`) — re-read from watermark | per-file, offset order | **No** |
| **sql** ([sql_source.go](../../internal/registry/builtin/sql_source.go)) | keyset-paginated `Pull`; `pending[srcSeq]` rows | `Commit` advances `{watermark, last_key}` to frontier row ([sql_source.go:270](../../internal/registry/builtin/sql_source.go:270)) | persisted keyset cursor — re-query from watermark | key order | **No** |
| **cron** ([cron_source.go](../../internal/registry/builtin/cron_source.go)) | scheduler goroutine; per-tick `srcSeq` | none (Commit is nil) | **the spool**; next tick is not a re-delivery of a lost one | wall clock | **Yes** (bounded loss otherwise: one tick) |

The decisive asymmetry: three of five sources can always re-deliver their
uncommitted tail from their own durable position; two cannot. Job pipelines do
not use the cron *source* for scheduling at all — `jobs.Manager` owns
schedules, catchup and run identity ([jobs.go:207](../../internal/jobs/jobs.go:207)) —
so the cron source's spool dependency only affects continuous pipelines.

### 5.2 Kafka specifics requested by the brief

- **Concurrent processing:** consumption is serial per reader
  (`FetchMessage` in one goroutine, [kafka.go:52](../../internal/registry/builtin/kafka.go:52));
  concurrency happens downstream in DAG workers. The commit frontier
  (contiguous committed prefix) is therefore a *cross-partition* barrier: a
  message from a lagging partition or a slow sink branch holds the frontier
  and with it every later offset commit. This is correct (contiguity is what
  keeps `CommitMessages` legal) and unchanged by the proposal.
- **Contiguous offset commits:** guaranteed by construction — `Commit` only
  ever receives the tracker's contiguous frontier, and folds `pending` from
  `lastCommitted+1` through it ([kafka.go:90](../../internal/registry/builtin/kafka.go:90)).
- **Rebalance / stale commits:** kafka-go's generation fencing rejects commits
  from a dead generation; the committer's monotonic guard plus
  keep-pending-and-retry covers it, at the cost of the silent-error gap noted
  in §4.3. No explicit rebalance callback exists or is needed.
- **Fan-out completion before ack:** structurally guaranteed — the frontier
  only reaches a message when all its required branches are terminal.

### 5.3 HTTP specifics requested by the brief

- 202 is written after `emit` returns nil, i.e. **after** the durable spool
  append ([http.go:66](../../internal/registry/builtin/http.go:66)).
- Saturation: `emit` blocks on the admission gate; Go's server backlog then
  applies backpressure to clients as latency. 503 is only for refusals
  (spool failure / shutdown) — correct queue-saturation behavior.
- Crash-after-202: recovered by spool replay (invariant 3).
- Client retry: only after 503 or transport failure — the durability of 202 is
  what makes "no retry needed" honest.
- Optional synchronous durability in a lighter mode: see
  [simplification-proposal.md](simplification-proposal.md) §5.3 — recommendation
  is to *exclude* http_server pipelines from the lighter mode via a verify
  guard rather than to weaken the 202 contract.

---

## 6. Review area E — other architectural complexity

Findings from the full subsystem survey (details in the survey notes embedded
in [simplification-proposal.md](simplification-proposal.md) §7):

### 6.1 Already simple — recommend KEEP unchanged

- **Engine/store facet split** (`SpoolStore` / `DeadLetterStore` /
  `JobRunStore`, [store.go:95](../../internal/store/store.go:95)): the engine's
  `Store` interface deliberately excludes job history; the jobs manager never
  touches spool methods. This is the "engine independence" the brief asks for,
  already present.
- **verify as the single composition**: every surface (CLI, MCP, admin, LSP,
  jobs, testrun, explain) enters through `internal/verify` — no duplicate
  validation stacks.
- **Single ops service under three shells** (admin REST, MCP, CLI): the
  duplication is deliberate product strategy for an agent-native tool; the
  shells are genuinely thin (admin 625, MCP 253 lines over ops' 2,162).
- **Group-commit writer** ([writer.go](../../internal/store/writer.go)):
  688 lines, but it is *the* write path — one goroutine, one connection — and
  its complexity (batching, coalescing, high-water marks, refusal semantics)
  is inherent to synchronous-durable SQLite appends. It stays useful in the
  lighter mode for checkpoint/watermark/DLQ writes at far lower rates.
- **In-memory store** (`NewMemory`, [store.go:233](../../internal/store/store.go:233)):
  backs `--ephemeral` and every test; must keep conformance with the SQLite
  facet contracts.

### 6.2 Genuinely questionable weight (ranked)

1. **The mandatory spool for self-recovering sources** — the core finding of
   this review; measured cost and remedy in
   [persistence-review.md](persistence-review.md) §4 and
   [simplification-proposal.md](simplification-proposal.md).
2. **CESQL as a second edge-predicate dialect** — 262 host lines + 1,155
   vendored TCK lines + two `cloudevents/sdk-go` dependencies, overlapping CEL
   on the same `when:` surface with a documented *subset* semantics (meta-key
   mapping limits, depth-4 payload rewrite). It is isolated behind the
   `WhenPredicate` interface and off by default, so it costs little at runtime
   — but it is the one place where the "multiple expression languages" smell
   is real. Recommendation: **KEEP but freeze** (no feature growth); revisit
   only if CloudEvents interop proves load-bearing. Removing it now would save
   a dependency and ~1.4K lines but breaks a documented, TCK-tested feature —
   not justified by the constraints of this review.
3. **Two DLQ-replay transports** — `ops.DeadLetterReplay` injects into the
   daemon's live engine; `cli replay --dlq` builds a standalone engine under
   its own store lease ([replay.go:251](../../internal/cli/replay.go:251)).
   Both share `dlq.Select`. The split is justified (no daemon may be running),
   but the CLI path re-implements engine lifecycle boilerplate (~60 lines).
   Candidate for a small shared helper; low priority.
4. **testkit ships in the binary** (576 lines) — required by `eventboat test`,
   which is a product feature, so this is inherent; noting only that
   fault-injection wrappers (`SinkWrapper`, store hooks) are compiled into
   production builds via `engine.Options` fields ([engine.go:102](../../internal/engine/engine.go:102)).
   Acceptable; a build-tag split would be churn without value.

### 6.3 Assessed and cleared

- **Starlark host (872 lines)**: the core transform story; sandboxing, step
  budgets, COW bindings are all load-bearing (invariant 8 exists because of
  the shared-map hazard). KEEP.
- **WASM host (542 lines + wazero)**: the extension ladder's sandbox tier;
  memory caps + timeouts documented; no kill-switch caveat is documented and
  linted. KEEP.
- **gRPC plugin runtime (989 + generated)**: out-of-process extension in any
  language; restart supervision included. No dlopen Go-plugin runtime exists
  (compile-in registration via `pkg/plugin` is the only native route), so
  there is no redundant plugin machinery to remove. KEEP.
- **LSP (1,539 lines, zero deps)**: reuses verify + schema; the hand-rolled
  JSON-RPC exists because the protocol libraries require Go 1.26 > module's
  1.25. KEEP; defer enhancements.
- **jobs.Manager (845 lines)**: scheduling, bounded catchup via bisection,
  overlap admission in one critical section, shared admission pool across
  overlapping runs. Well-factored; KEEP.
- **overlay / explain / recipes / testrun**: each is a thin, single-purpose
  package with one consumer. KEEP.

### 6.4 Minor defects found during review (fix regardless)

- Invariant count mismatch: [engine.go:5](../../internal/engine/engine.go:5)
  says "seven invariants", README says eight, `invariants_test.go` defines
  eight (`TestInvariant_BranchIsolation` being the eighth). One-line doc fix.
- `sourceCommitter` silent failure (§4.3).
- `Options.SinkWrapper`/test hooks on the production `Options` struct (§6.2.4)
  — cosmetic.

---

## 7. Conclusion of the review

The architecture is *not* generally over-engineered. The invariant structure is
testable, the concept boundaries (admission / tracker / committer / facets)
are where the brief wants them, and the peripheral systems are mostly thin,
purposeful shells. The one place where complexity is systemic rather than
incidental is the **mandatory synchronous SQLite append on every message's
admission path**, which:

- is redundant for the majority of built-in sources (kafka, file, sql), whose
  own durable positions already provide at-least-once;
- is load-bearing only for http_server and cron (push sources with no
  re-delivery);
- taxes every message with a group-commit fsync round (measured in
  [persistence-review.md](persistence-review.md) §4: ~9–20K msg/s ceiling
  single-node vs. ~10× that for in-memory admission on the same box);
- and is the root cause of the subtlest commit-tracker defenses (hole barrier,
  removed marks, straggler registration) — which, however, should stay.

The recommended architecture is a **per-pipeline durability policy**: default
unchanged (durable spool), opt-in "source-native" durability for pipelines
whose every source owns recovery, enforced by a verify-time guard so the
http_server/cron classes can never silently lose acknowledged data. The change
is small (≈4 touch points in the engine), preserves all eight invariants where
they apply, adds no new abstraction layer, and requires no schema migration.
Details in [simplification-proposal.md](simplification-proposal.md); staging in
[migration-plan.md](migration-plan.md).

---
title: "Observability & operations"
order: 6
---

# Observability & operations

Eventboat exposes three operations surfaces that share one implementation:
the MCP tools, the Admin REST endpoints (plus SSE and an embedded read-only
UI), and the `--json` CLI outputs are all thin shells over
`internal/ops.Service` — REST, MCP and CLI emit the same Go structs and JSON
shapes. Telemetry is OpenTelemetry with dual export (Prometheus pull +
OTLP/HTTP push); the metric set is fixed and enumerated in
`internal/obs/obs.go`.

## Metrics

One MeterProvider, two readers (`internal/obs/obs.go`): Prometheus
exposition at `/metrics` and, when `telemetry.otlp_endpoint` is set, an
OTLP/HTTP push reader (10s interval). Fully disabled telemetry costs nothing
(noop providers; every `Obs` helper is nil-receiver safe). Every instrument
carries the `eventboat_` prefix (the static set below, plus the per-source
counters created lazily on first use):

### Counters

| Metric | Labels | Counts |
|---|---|---|
| `eventboat_messages_in_total` | pipeline, source | messages accepted into the spool |
| `eventboat_messages_committed_total` | pipeline | messages reaching a terminal state |
| `eventboat_dead_letter_total` | pipeline, node, reason_class | dead-lettered messages |
| `eventboat_dlq_write_failures_total` | pipeline | failed dead-letter writes (commit blocked) |
| `eventboat_cel_eval_errors_total` | pipeline, edge, lang | predicate evaluation errors (treated as not-passed); `lang` is `cel` or `cesql`, the name keeps "cel" for M2 continuity |
| `eventboat_fanout_no_match_total` | pipeline, node | messages filtered by zero matching edges (incl. zero transform outputs) |
| `eventboat_delivery_retries_total` | pipeline, node | delivery retry attempts |
| `eventboat_optional_drops_total` | pipeline, edge | drops on failed `required: false` edges |
| `eventboat_decode_errors_total` | pipeline, source | decode failures at entry |
| `eventboat_spool_failures_total` | pipeline | spool append failures (message not delivered) |
| `eventboat_source_commit_failures_total` | pipeline, node, stage | source watermark persistence failures; `stage` is `source_commit` (Source.Commit failed, e.g. a Kafka broker offset commit) or `state_write` (Store.SetSourceState failed). Counted per retry attempt — the committer's log line is transition-gated, the counter is the per-retry signal |
| `eventboat_backpressure_events_total` | pipeline, source | admissions blocked by the high watermark |
| `eventboat_script_step_budget_exhausted_total` | pipeline, node | Starlark executions hitting the 100k step budget |
| `eventboat_wasm_timeouts_total` | pipeline, node | WASM invocations killed by `timeout_ms` |
| `eventboat_jobs_started_total` | pipeline, trigger | job runs started |
| `eventboat_jobs_overlap_skipped_total` | pipeline | triggers rejected by `overlap: skip` |
| `eventboat_jobs_catchup_skipped_total` | pipeline | catch-up episodes whose missed ticks fell outside `catchup_window` (counted once per episode: the catch-up locates the newest in-window tick by bisection and never walks the missed list — candidate 08) |
| `eventboat_jobs_completed_total` | pipeline, status | runs completed by terminal status |
| `eventboat_job_rows_read_total` | pipeline | rows read by job runs |
| `eventboat_job_rows_delivered_total` | pipeline | rows delivered by job runs |
| `eventboat_plugin_restarts_total` | plugin | supervisor respawns of crashed gRPC plugin processes (`grpc.restart: restart`) |
| `eventboat_source_<counter>_total` | pipeline, node | per-source health counters, created lazily on first use: the `file` source's `lines_read`, `lines_skipped`, `lines_truncated`, `rotations` and `multiline_merges` (ops diffs the plugin's monotonic totals on each status snapshot and writes only positive deltas; a source restart re-baselines) |

`reason_class` is the dead-letter class the engine **recorded with the
message** (`store.DeadLetter.Class`) — `decode`, `codec`, `encode`,
`delivery`, `canceled`, or a transform failure kind (`steps`, `timeout`,
`guest`, `compile`, `runtime`, `other`). It is never re-derived from the
reason text: candidate 07 deleted the prefix-matching `obs.ReasonClass`, so
the label values changed (`"script"` became the failure kind, `"encoder"`
became `codec`, and an `"encode:"` failure is now `encode`, never `other`).

### Histograms (unit: seconds)

| Metric | Labels | Observes |
|---|---|---|
| `eventboat_script_duration_seconds` | pipeline, node | Starlark script execution |
| `eventboat_wasm_transform_duration_seconds` | pipeline, node | WASM invocations (killed calls never reach it) |
| `eventboat_sink_write_duration_seconds` | pipeline, node | sink batch writes (each attempt) |
| `eventboat_job_duration_seconds` | pipeline, status | job run wall-clock |
| `eventboat_commit_latency_seconds` | pipeline | accept-to-commit latency |
| `eventboat_spool_append_seconds` | pipeline | durable spool append latency, group-commit wait included (P1) |

### Gauges

| Metric | Labels | Reports |
|---|---|---|
| `eventboat_in_flight_messages` | pipeline | uncommitted messages in execution |
| `eventboat_spool_depth` | pipeline | spooled messages beyond the checkpoint (`arrivedMax - committedThrough`) |
| `eventboat_pipeline_paused` | pipeline | 1 when paused, else 0 |

Gauges are pushed on every `ops.Status()` snapshot (the SSE stream and UI
poll status; `/metrics` scrapes the recorded values).

## Tracing

- **One span per job run**: `eventboat.job.run`, attributes
  `pipeline`/`run_id`/`trigger`, ended with the terminal status and recorded
  errors (`internal/jobs`). Script backtraces ride dead-letter records and
  span error events.
- **Per-message spans are opt-in**: `telemetry.span_sample_rate` (default 0
  = none, zero cost; 1 = all). Roots are named `eventboat.message` with
  `pipeline`/`message_id`/`source`/`spool_seq` attributes and end at a
  terminal state — `eventboat.terminal_state` = `committed` or
  `dead_letter` (`internal/engine/engine.go`, `startMessageSpan`/`finishSpan`).
  Rationale (review R16): no per-message spans at routing rates. The span
  context is deliberately **not** propagated through the DAG — correlation
  rides the attributes.
- Trace export goes through OTLP/HTTP when `telemetry.otlp_endpoint` is
  configured, sampled by `telemetry.sample_ratio` (default 0.1); otherwise
  the global noop tracer.

## OTel wiring

`obs.Setup(ctx, cfg)` builds the providers from the Runtime config
(`internal/runtimecfg`): `telemetry.prometheus` (default true) registers the
Prometheus reader served by the admin listener at `/metrics`;
`telemetry.otlp_endpoint` adds the OTLP metric reader (push every 10s) and
the trace exporter. Single-pipeline `eventboat run` gets OTLP only (no HTTP
surface); `run --config-dir` and `mcp --http` serve both readers.

## The admin surface

`internal/admin` serves the whole surface on one mux — Admin REST + SSE +
UI, `/metrics`, `/mcp` — behind one security middleware. Auth: an optional
bearer token resolved as `--admin-token` flag > `EVENTBOAT_ADMIN_TOKEN` env
> `admin.token` in the Runtime config (`internal/cli/mcp.go`,
`internal/runtimecfg`). With a token set, every request needs
`Authorization: Bearer <token>` (the `?token=` query form exists only for
the UI's EventSource and first navigation — it then appears in browser
history/proxy logs; use the header from curl/agents). A non-loopback
`admin.listen` **refuses to start without a token** — the write surface can
deploy pipeline YAML whose grpc plugin `command:` executes on the host
(`internal/admin/security.go`). Set `plugins.allow_exec: false` (optionally
with `plugins.allowed_commands`) in the Runtime config when the caller is not
fully trusted; `ops.Deploy` and `ops.Rollback` then reject process plugins
before writing anything. Loopback binds additionally enforce a Host
allowlist (DNS-rebinding defense); wildcard binds skip it and rely on the
mandatory token. JSON request bodies are capped at 8 MiB
(`maxBodyBytes`, `internal/admin/admin.go`).

| Method | Path | Purpose |
|---|---|---|
| GET | `/admin/status.json?labelSelector=` | status snapshot of deployed pipelines (mode, labels, config hash/generation/deployed-at, per-node list, in-flight, checkpoint, counters, msg/s, recent runs); optional `metadata.labels` filter |
| GET | `/admin/jobs/{pipeline}?limit=` | job run history |
| GET | `/admin/tail/{node}?n=` | recent sampled deliveries for one node |
| GET | `/admin/dlq/{pipeline}?since=&where=` | dead-letter query (`since` duration, `where` CEL predicate over `{payload, meta}` compiled with the pipeline's constants); response is **redacted** |
| GET | `/admin/catalog.json` | the plugin catalog with versions and schemas |
| POST | `/admin/deploy` | body `{"config": <yaml>, "dry_run": bool}` or `{"configs": [<yaml>, ...], "dry_run": bool}`; verify-first, deploy rejected on any verify error. A `configs` batch is one release: every document verifies before any starts, and a failure midway restores the pipelines already applied. `dry_run` returns the semantic diff(s) (nodes, edges, labels, pipeline fields) without writing or restarting |
| POST | `/admin/trigger/{pipeline}` | body `{"parameters": {...}, "wait": bool}`; fires a job run |
| POST | `/admin/replay` | body `{"pipeline", "ids", "at"}`; re-injects dead letters |
| POST | `/admin/drain/{pipeline}` | stop sources, wait for in-flight commit; stays deployed |
| POST | `/admin/pause/{pipeline}` | stop the instance (resume from persisted states) |
| POST | `/admin/resume/{pipeline}` | restart a paused pipeline |
| POST | `/admin/remove/{pipeline}` | stop a pipeline, delete its deployed config file and rollback copy, and drop it from status; store data is retained |
| POST | `/admin/rollback/{pipeline}` | verify and redeploy the copy saved before the last changed deploy; repeated calls toggle versions |
| GET | `/admin/sse` | Server-Sent Events: `deploy`/`job`/`status` events plus a full status snapshot every second (one payload shape per event type: `status` always carries the snapshot) |
| GET | `/live` | liveness: 200 `ok` while the process serves; token-exempt for kubelet probes |
| GET | `/ready` | readiness: 200 `ready`, 503 `stopping` once shutdown began; token-exempt for kubelet probes |
| GET | `/metrics` | Prometheus exposition |
| GET/POST/DELETE | `/mcp` | MCP Streamable HTTP — registered only when `mcp.enable` is true (candidate 06); the explicit `eventboat mcp --http` command always serves it |
| GET | `/admin/` | the embedded read-only UI (`/admin` redirects) |

The **admin UI** is a single embedded HTML page (`internal/admin/ui.go`):
read-only status console fed by the SSE stream; on a 401 it serves a sign-in
prompt that verifies the token against `/admin/status.json` and keeps it in
`sessionStorage`.

The same operations exist as **16 MCP tools** (`internal/mcpserver`):
`catalog`, `verify`, `test`, `explain`, `status`, `jobs`, `tail`,
`dlq_query`, `deploy`, `trigger`, `dlq_replay`, `drain`, `pause`, `resume`,
`remove`, `rollback` —
over stdio (`eventboat mcp --stdio`) or HTTP (`--http`). `verify` returns the
same composition the CLI runs (candidate 05: one diagnostic sequence, one
strict verdict), and `explain` accepts `at` — the entry node behaves
identically on CLI, MCP and Admin. `deploy` also accepts `dry_run`: the
returned diff names nodes/edges added, removed or changed, label and
constant keys, and the pipeline areas that differ — never config values,
which may carry substituted credentials.

`deploy` also accepts `configs` (REST: a `configs` array in the body; MCP:
the `configs` field) to deploy a **set** as one release. Verification and the
execution policy run for every document before anything is written, so one
invalid document rejects the whole batch with all diagnostics; duplicates in
the set are rejected too. Documents then deploy in order, and a failure
midway restores the pipelines already replaced to their pre-batch bytes
(removing ones the batch created) — a compensating transaction, not
cross-process atomicity, since each pipeline is its own engine. If the
restore itself fails (for example a store lease held by another process) the
error says which pipelines it could not put back. `dry_run` on a batch
returns the per-document diff list under `pipelines` and writes nothing.

Every deployed instance carries a deployment identity in the status snapshot:
`pipeline` is the deployment **key** — `metadata.name`, or
`metadata.namespace/metadata.name` when the document sets a namespace — and
`namespace` repeats the scope for filters that do not want to split the key.
The key is the handle every pipeline-scoped surface takes: MCP tool arguments
and the admin routes (`POST /admin/pause/team-a/orders`; Go's wildcard path
segment carries the slash). `config_hash` is the SHA-256 of the submitted YAML
bytes (before env/secret substitution, so no credential value is hashed),
`generation` counts successful deploys of that key in this process (a Resume
keeps the instance's identity; a Deploy after Remove starts a new lifecycle at
1), and `deployed_at` is when the instance started. The same values ride the
deploy response and event, so an agent can tell a no-op redeploy from a
changed one without comparing files. Each changed deploy copies the previous
document to `<dataDir>/pipelines/<base>.yaml.previous` before replacing it
(`<base>` is the name, or `namespace@name`); `rollback`
verifies and redeploys that copy (the displaced current document becomes the
next rollback target, so repeated calls toggle). SIGHUP reload deploys only
changed files; pruning is opt-in (`eventboat run --config-dir ... --prune`),
and one unreadable or unnamed document suppresses it for that reload. Without
it, removal is the explicit `remove` operation, which deletes the deployed
and rollback copies while retaining the pipeline's store.

A reload that rejects a file for an already-deployed pipeline leaves the old
version running and records why: `last_reload_error` (with `last_reload_at`)
in that pipeline's status, attributed only when the document names a
pipeline. It is not an instance failure — `status` stays `running` — and any
successful write path (`deploy`, `rollback`, `remove`, or a later reload that
finds the file matching the deployed bytes) clears it. Without this, an agent
could only answer “the new config did not take effect” from the daemon's
stderr.

`metadata.labels` ride the same status snapshot, and `status` accepts a label
selector in both surfaces: `GET /admin/status.json?labelSelector=env%3Dprod`
or the MCP `status` tool's `labelSelector`. Terms are comma-separated
`key=value`, `key!=value`, `key` (exists) and `!key` (does not exist); an
invalid term is a 400/tool error, never a silently empty result. The selector
is presentation-only — it does not affect scheduling, stores or routing.

## Log tailing

`ops.Tail` samples the most recent deliveries **per sink node** (bounded
ring of 100 entries, payloads truncated at 512 bytes, `is_replay` flagged)
via a sink wrapper installed on every managed engine. Entries show the
payload document as delivered (`msg.Out`, falling back to `Raw`). Consume it
via `GET /admin/tail/{node}`, the MCP `tail` tool, or the UI.

## Redaction

The pipeline-level `telemetry.redact` section lists dot-separated field
paths where every segment is a `path.Match` glob (`payload.user.email`,
`meta.authorization`). Compilation and matching live in
`internal/ops/redact.go`. Coverage is deliberately presentation-only:

- **Tail entries** are masked (`"***"`) before the 512-byte truncation;
- **DLQ display** masks both roots — payload patterns against the raw
  document, `meta.*` patterns against the meta map — before letters cross
  the admin REST or MCP `dlq_query` surface (`ops.redactDeadLetters`).

The **stored rows stay raw**: the spool, dead letters and deliveries are the
data path and are never altered, so `DeadLetterReplay` re-injects the
original bytes. Non-JSON tails pass through unmasked. A redact pattern that
cannot compile is a verify error (`telemetry_redact_pattern`) — a bad
pattern must not silently never match.

## Engine counters (the non-OTel layer)

Beside the OTel instruments, the engine keeps atomic counters in
`engine.Metrics` (`internal/engine/engine.go`): `MessagesIn`,
`CommittedCount` (split from the checkpoint pointer, review R5),
`CheckpointPtr`, `DeadLettered`, `CelEvalErrors`, `NoMatch`, `Retries`,
`DlqFailures`, `OptionalDrops`, `DecodeErrors`, `TransformRuns`,
`Backpressured`, `SpoolFailures`. These are the M1 bookkeeping layer and the
source of the `--json` CLI/status output — the OTel instruments record the
same events for Prometheus/OTLP consumers. `ops.Status()` reads them per
pipeline (`messages_in`, `committed`, `dead_lettered`, `checkpoint`,
`in_flight`, `messages_per_sec` as a delta over the last snapshot window).

## Run outcomes and exit codes

Every runner derives its terminal state from one engine decision point
(candidate 02): `Engine.Wait` classifies the run — `completed` (quiesced
cleanly), `partial` (quiesced with dead letters), `failed` (the engine
stopped itself: worker-fatal or a source failure) or `interrupted` (the
caller canceled) — and each process maps that onto its own contract:

| Runner | completed | partial | failed | interrupted |
|---|---|---|---|---|
| `run --config` (batch) | 0 | 1 | 1 | 1 |
| `run --config` (continuous) | 0 | 0 | 1 | 0 (SIGTERM/SIGINT) |
| `trigger` (one-shot job) | 0 (success) | 1 (partial) | 1 (failed) | 1 (canceled) |
| job scheduler (`run`, long-lived) | — | — | — (a failed run is history, not a process exit) | 0 (SIGTERM/SIGINT) |
| daemon status | `completed` | `completed` | `failed` + error | shutdown owns the status |

The exit-code split follows the process shape, not the status: a one-shot
run that did not complete exits non-zero, while a long-lived process treats
SIGTERM as a graceful stop. A failed **source** stops the engine in every
mode (no silent "alive but not consuming"); restart resumes from the source
watermarks — duplicate delivery, never loss. The daemon's `failed` status
carries the outcome's failure text (worker-fatal first, then the first
source error); a batch that fails no longer sits at `running` with an error.

## SSE event types

`GET /admin/sse` emits `hello` on connect, then typed events — `deploy`
(pipeline deployed or removed, replaced instance, config hash/generation),
`job` (job run state), `status`
(pause/resume/drain and a full status snapshot every second, which is also
what pushes the gauges). Slow consumers drop events; snapshots repeat.

## HTTP server posture

The admin listener (`admin.Serve`) sets `ReadHeaderTimeout` 10s,
`ReadTimeout` 60s, `IdleTimeout` 120s — and a deliberately loose
`WriteTimeout` (15m) because SSE responses are long-lived streams; it caps
their lifetime instead of erroring mid-request (the UI's EventSource
reconnects).

## Operations runbook pointers

- Status polling: `GET /admin/status.json` or watch `/admin/sse`; job runs
  via `GET /admin/jobs/{pipeline}` (the status embeds the 5 most recent runs,
  surfacing `run:<status>` for job pipelines).
- A wedged WASM worker (fast mode) shows as one transform node stalled with
  a slow-call watchdog log line; restart clears it.
- Backpressure is visible as `eventboat_backpressure_events_total` climbing
  with `eventboat_in_flight_messages` pinned at the high watermark.
- Checkpoint lag is `eventboat_spool_depth`; a growing lag with a failing
  store indicates checkpoint writes failing (replay window widening — the
  engine keeps committing in memory and retries durability).

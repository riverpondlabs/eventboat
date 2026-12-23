---
title: "Configuration & diagnostics"
order: 4
---

# Configuration & diagnostics

A pipeline is one YAML file loaded by `internal/config` and compiled by
`internal/ir`. Loading is deliberately strict: unknown keys, unknown plugins
and un-compilable expressions are errors, not warnings — the config is a
contract with agents as much as with humans. Every finding surfaces as a
`config.Diagnostic` with a stable `code`, severity, file/line, a JSON Pointer
`path` when the finding is anchored to a YAML key, message and hint
(`internal/config/config.go`); `--json` output, the LSP, the MCP verify tool
and the admin UI all render the same structs. The pointer is filled once in
verify from the loader's key index, so agents can address
`/sinks/victorialogs/batch/size` instead of re-parsing the file.

## The load pipeline

`LoadBytes(file, data)` (`internal/config/loader.go`) runs four passes:

1. **Parse + env substitution.** The document parses into a `yaml.Node`;
   every string scalar goes through `${VAR}`, `${?VAR}` and `${VAR:-default}`
   substitution (unset `${VAR}` is a `cfg_env_unset` error; unset `${?VAR}`
   omits the key; unset `${VAR:-default}` uses the fallback; `$$` is a literal
   `$`, so `$${...}` survives both passes; substituted values are *never*
   re-scanned — single-pass, ruling D1). The same pass resolves read-only
   `${secret:env:NAME}` and `${secret:file:/path}` references (below).
2. **Structural decode** into generic maps.
3. **Constants substitution.** `${constants.x}` expands (unknown constant =
   error). A scalar that is exactly one reference keeps the constant's YAML
   type (int/bool/list/map), so numeric constants work in typed fields;
   embedded references interpolate scalars only (`cfg_constant_embed_type`
   for list/map/null). `${parameters.x}` passes through untouched only in job
   pipelines (`run.mode: job`) — anywhere else it is a `cfg_scope_unknown`
   error. The optional marker `?` and `:-` defaults are only legal for plain
   environment variables (`cfg_default_scope`). `$$` protects load-time
   substitution; `${parameters.x}` is resolved later by the job runner, so
   escaping a parameter token in a job pipeline is not supported.
4. **Structural validation with whitelists**: top-level keys, `metadata.name`
   validation (metadata is a strictly checked mapping: unknown keys and a
   non-mapping value are errors), the `limits`/`run`/`parameters`/`hooks`/`telemetry`/`codecs`/`dlq`
   sections, the three node sections with their framework-field whitelists,
   and finally manifest reads for every external (`grpc:`) node. The
   whitelists, the top-level keys, the edge attributes, the reserved plugin
   names and the node-level default constants all come from the single leaf
   package `internal/schema` (candidate 06) — config, registry and the LSP
   read one vocabulary, so a name like `grpc` or `version` cannot register as
   a plugin that config would parse as a framework field.

`metadata.name` is a conservative identifier (`cfg_name_invalid`): 1–64
characters of `[a-zA-Z0-9._-]`, starting alphanumeric, no `..` (path
traversal), and no Windows reserved device name (CON, PRN, AUX, NUL,
COM1-9, LPT1-9) — the name becomes the deployed file name and the store key.

`metadata.namespace` is an optional deployment scope with the same character
rules (`cfg_namespace_invalid`). It qualifies the identity without changing
the displayed name: a document with `namespace: team-a` and `name: orders`
is `team-a/orders` in status, admin routes (`POST /admin/rollback/team-a/orders`),
MCP tools and `config diff --deployed`, and it gets its own deployed file
(`<data-dir>/pipelines/team-a@orders.yaml`), store database
(`stores/team-a@orders.db`) and single-writer lease. Two documents may
therefore share `metadata.name` in different namespaces; they are independent
pipelines. A **bare name keeps the historical key unchanged** — adopting a
namespace starts a new identity with a fresh store, which is why it is
opt-in, and `run --config-dir` prune reconciles by key.

`metadata.labels` is a flat `string → string` map for operational identity
(`env`, `team`, `app.kubernetes.io/name`). Keys are 1–63 characters of
`[A-Za-z0-9._-/]`; values are at most 63 characters of `[A-Za-z0-9._-]` and
may be empty. Labels are selectable in `status` (`env=prod`, `team`,
`!debug`) and never affect the deployed file name, store key or namespace.

`Pipeline.Order` is the YAML **document order** of node declarations
(candidate 06), preserved from the node stream: jobs binds `cursor` to the
first source in that order, explain picks its default entry node from it and
the diagnostics iterate it, so a shuffled document still behaves like the one
a human reads.

`run.timezone` names an IANA zone for `run.schedule` (for example
`Europe/Berlin`). Unset keeps the historical parser behavior: `time.Local`,
and the cron `CRON_TZ=`/`TZ=` prefix still works. The prefix is deprecated
(`cfg_deprecated`, a warning) because the modeled field is what the schema,
status and scheduler understand; `eventboat config migrate --write` rewrites
it without changing comments. Setting both the field and a prefix is
`cfg_run_timezone`; an unknown zone is the same code. Verify and the jobs
scheduler share `internal/schedule.Parse`, so validation and firing can never
disagree about the zone.

## Secrets

Credentials can be referenced without copying them into YAML:

```yaml
sinks:
  victorialogs:
    depends_on: [stamp]
    victorialogs:
      url: "https://user:${secret:env:VL_PASSWORD}@logs.example.test"
```

- `${secret:env:NAME}` reads the environment; an unset variable is
  `cfg_secret_unset`.
- `${secret:file:/run/secrets/token}` reads a file. Relative paths resolve
  against the config's base directory (`--config` file's directory, or the
  explicit base for content-based callers), and one trailing newline is
  stripped. A read failure is `cfg_secret_read`.
- Sources are deliberately limited to `env` and `file`; there is no command
  form and no default/optional syntax (`cfg_secret_syntax`). Values are
  always strings, even when they look numeric, and a secret may be embedded
  in surrounding text.
- `$$` escapes a secret reference like any other substitution.
- `config show` masks every value that came from a secret, even under a key
  that does not look like a credential; `--no-redact` is the explicit opt-out.
  Diagnostics name the variable or file path, never the value.

## Base + overlays

One environment-neutral base file can be combined with ordered overlay files
instead of copying a pipeline per environment:

```bash
eventboat config merge base.yaml overlays/prod.yaml [--out effective.yaml]
eventboat verify  --config base.yaml --overlay overlays/prod.yaml
eventboat run     --config base.yaml --overlay overlays/prod.yaml
eventboat explain --config base.yaml --overlay overlays/prod.yaml
```

`--overlay` is repeatable and applies in the order given. It is mutually
exclusive with `--config-dir` (exit 2): the daemon loads every YAML in a
directory, so there is no single base for an overlay. Admin/MCP deployment
takes one document; for those surfaces generate a file with
`config merge` first.

**Merge semantics** (`internal/overlay`):

- mappings merge deeply; a key merges recursively only when both values are
  mappings, otherwise the overlay value replaces the base value;
- scalars replace;
- lists replace wholesale, never append — an appended element cannot be
  removed by a later overlay, and the owner of each element would be unclear;
- `<<remove>>` as a mapping value deletes the key. It is rejected in list
  elements and at the root (`overlay_remove_position`);
- `null` is an ordinary value, not a deletion;
- the merge clones nodes and never mutates its inputs, so one base can be
  merged repeatedly and deterministically;
- changing `metadata.name` is allowed but warns (`cfg_overlay_name`): the
  name is the deployment and store identity, so an accidental rename is worth
  surfacing. Setting or changing `metadata.namespace` does **not** warn — one
  base pipeline scoped per environment (`namespace: prod`) is the intended
  use of overlays, and the namespace equally qualifies the identity.

`config merge` is a pure document operation: it does not perform `${VAR}` or
`${constants.x}` substitution and does not validate plugins. The loader runs
those passes exactly once on the merged document, so overlays may contain
references like any other config. Node-level merging does not preserve YAML
comments or the base's exact layout; when comments matter, edit the base.

**Diagnostics keep their source.** `config.LoadMerged` consumes the merged
document plus per-node origins, and the loader's line index carries a file
and line for every key. A bad field introduced by an overlay points at the
overlay file and line; untouched base fields still point at the base. Merge
failures (`overlay_read`, `overlay_parse`, `overlay_root`,
`overlay_remove_position`) carry the failing file directly. Job pipelines
reload the same merged document for every run through `jobs.Options.Load`,
so trigger-time substitution sees the effective configuration.

## Effective view and starter recipes

Two commands make the resolved document visible without running anything:

```bash
eventboat config show --config pipeline.yaml [--overlay prod.yaml] [--effective] \
  [--format yaml|json] [--no-redact]
eventboat config migrate pipeline.yaml [--write]
eventboat init --list
eventboat init --recipe file-victorialogs --name collector [--out DIR|FILE|-] [--force]
```

`config show` prints the merged, substituted document. With `--effective` it
also materializes the framework defaults the loader already put on the typed
config: source `decoder: json`, sink `encoder: json`, transform `workers: 1`,
an existing sink `batch.size`, the pipeline `edge_defaults`, and each edge's
resolved `delivery`/`required`/`buffer` (a list-form `depends_on` is
normalized to the multi-key mapping so those values have somewhere to live).
The output is shaped to pass `verify` again. Plugin-level defaults are not
materialized: the registry applies them during IR build, so the effective view
stops at the framework boundary.

`config show` redacts values whose key matches `(?i)token|password|secret` by
default, because its output is meant for terminals, CI logs and review.
`--no-redact` is an explicit opt-in for local inspection. The stored document
is never mutated; both views clone it.

`config migrate` currently performs one rewrite: a `run.schedule` with a
`CRON_TZ=`/`TZ=` prefix becomes `run.timezone` plus the bare cron expression.
It edits the YAML node tree, so comments and flow style survive; without
`--write` it prints the result. A conflicting `run.timezone`, an unknown zone
or a prefix without an expression is refused rather than guessed.

`init` renders one of the embedded starter recipes (`file-victorialogs`,
`kafka-to-file`, `http-fanin`) and verifies the result before writing. An
unknown recipe, an invalid pipeline name, an existing file without `--force`
or a recipe that fails verify leaves the filesystem untouched. `--out DIR`
writes `<DIR>/<name>.yaml`, `--out FILE` writes that file, and `--out -`
prints to stdout.

## Comparing configs (drift and review)

`config diff` loads both sides through the same verify composition as a
deploy and reports the semantic difference — not a textual diff:

```bash
eventboat config diff before.yaml after.yaml
eventboat [--json] config diff pipeline.yaml --deployed orders --data-dir data
```

The second form compares a source file with the copy the daemon deployed at
`<data-dir>/pipelines/<name>.yaml`, answering "is the file on disk what is
running?". Output lists nodes and edges added, removed or changed (with
field groups such as `plugin`, `config`, `workers`), label and constant keys,
and pipeline areas (`run`, `limits`, ...). Values are never printed: a
plugin block may carry substituted credentials. `identical` distinguishes
byte-identical files from semantic equality. The Admin/MCP `deploy` dry run
returns the same diff shape against the live instance without writing or
restarting anything.

## Whole-document JSON Schema

`internal/schema/document.go` generates one JSON Schema for the entire
pipeline document. It is registry-free (registry imports `schema`, not the
other way round): callers hand it the plugin schemas they already have from
`registry.Catalog()`.

```bash
eventboat schema                       # skeleton: plugin names known, blocks unvalidated
eventboat schema --with-plugins        # plugin schemas embedded in $defs / $ref
eventboat schema --with-plugins --out schemas/pipeline.schema.json
```

The default skeleton keeps plugin blocks as `true` and is valid standalone —
no dangling `$ref`. `--with-plugins` copies each plugin's schema into
`$defs/plugin_<section>_<name>` (stripping the nested `$schema` so the
dialect does not reset), and the node property points at it. Framework
vocabulary comes from `internal/schema`'s lists, so the generator has no
second hand-written field inventory; a test pins every list against the
generated tree.

The committed golden is [`schemas/pipeline.schema.json`](../../schemas/pipeline.schema.json).
Regenerate it after changing the framework vocabulary or a plugin config
struct:

```bash
go run ./cmd/eventboat schema --with-plugins --out schemas/pipeline.schema.json
```

The schema rejects unknown top-level keys, multiple or unknown plugin keys at
one node, and malformed `depends_on` shapes (`{}`, a list element with several
keys, non-mapping attributes). A `grpc:` node's plugin key is statically
unknown, so only that branch relaxes the plugin-key check; verify still
enforces exactly one plugin key and validates the block against the manifest.
Framework numeric/boolean fields accept a `${...}` string because constants
and env substitution run before the loader sees the value — the schema
validates the authored document, not the post-substitution one.

Editors can attach it with:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/riverpondlabs/eventboat/main/schemas/pipeline.schema.json
```

The LSP builds the same tree at startup (`--with-plugins` equivalent) and uses
it for nested completion and hover (`batch.size`, `delivery.retries`,
`run.mode`, `when.lang`, ...), falling back to the flat plugin projection when
a path cannot be resolved. The schema is an authoring aid: `eventboat verify`
remains the final authority for topology, expressions, cross-field rules and
runtime semantics.

## The three-section topology

`sources`, `transforms`, `sinks` — each node is `name: {plugin block, ...framework
fields}`. `depends_on` edges join them. Sources and sinks are required; the
transforms section is optional. Exact node-level whitelists
(`internal/schema`, read by `internal/config/sections.go`) —

| Section | Allowed framework fields |
|---|---|
| `sources` | `decoder` (default materialized to `json`), `grpc`, `version` (never `depends_on`) |
| `transforms` | `depends_on`, `workers`, `version` |
| `sinks` | `depends_on`, `encoder` (default `json`), `order_key`, `batch`, `grpc`, `version` |

— everything else at node level must be exactly one plugin key. `workers` is
transform-only: `sinks.workers` was accepted and ignored before and is now
rejected with `cfg_sink_workers` (sink concurrency is engine-owned; implement
or refuse). Edge attributes on a `depends_on` element: `when`, `route`,
`buffer`, `delivery`, `required`. `when` accepts a string (CEL) or
`{lang: cel|cesql, expr: "..."}`; `route` is sugar compiled to
`meta.route == "<name>"` and is mutually exclusive with `when`.

A `depends_on` mapping may list several upstreams in one block; `null` or
`{}` means "no attributes". Map keys are sorted for deterministic IR/explain
output (the YAML decoder has already lost their source order); the list form
keeps document order and its elements stay single-key:

```yaml
depends_on:
  enrich: { when: 'meta.region == "eu"' }
  audit:  null
```
`delivery` carries `retries`, `backoff` (`exponential`/`constant`),
`timeout_ms`, `max_interval_ms`, `jitter` (`none`/`full`) and `retry_on`.
The cap bounds the computed delay (0 = the engine's 30s ceiling); full jitter
then picks a uniform delay in `[0, computed]`, so retrying clients do not
synchronize.

`retry_on` narrows retries to sink failure classes: `timeout`, `connection`,
`rate_limited`, `unavailable`, `rejected`, `other`. A failure whose class is
not listed dead-letters immediately instead of repeating the same payload
(the dead-letter reason names the class). Omit the field to retry every class
— the historical rule — and never write an empty list, which the loader
rejects. Builtin HTTP sinks classify status codes (408 `timeout`, 429
`rate_limited`, 5xx `unavailable`, other 4xx `rejected`) and transport errors
(deadline → `timeout`, other net errors → `connection`); a payload the sink
itself refuses (VictoriaLogs jsonline validation) is `rejected`. Third-party
gRPC plugins report `other` — include it to keep retrying them.

A mixed sink batch takes the largest cap and jitter if any inbound edge asks
for it, the union of the edges' `retry_on` classes (one edge without the field
means retry-all for the batch), and disagreeing backoff kinds fall back to
`exponential`.

`edge_defaults` accepts only `delivery`, `required` and `buffer` — a global
default predicate is a footgun and a default route is meaningless, so
`when`/`route` there are `cfg_edge_defaults_field` errors (candidate 06).
Pipeline-level defaults (decoder/encoder `json`, delivery `retries: 3` /
`backoff: exponential` with a 30s cap when `max_interval_ms` is unset,
`required: true`, buffer `max_events: 128`, workers 1)
are **materialized into the typed config at load**: downstream layers read the
typed field instead of re-applying a default (the `json` fallback used to be
copied in ten places).

## Runtime configuration

Deployment-level settings live in a separate `kind: Runtime` document
(`internal/runtimecfg/runtimecfg.go`), resolved from `--runtime`, then
`./eventboat.yaml`, then defaults; CLI flags override. The decode is **typed
and strict** (candidate 06): unknown keys AND type errors are errors
(`data_dir: 123`, `enable: "yes"`, `sample_ratio: -1` used to fall through to
the defaults), and `sample_ratio` must be in `[0, 1]` (`0` = tracing off).

| Key | Default | Meaning |
|---|---|---|
| `storage.data_dir` | `data` | SQLite storage directory; each pipeline's store is `<dir>/stores/<sanitized name>.db` (candidate 04) |
| `storage.ephemeral` | `false` | in-memory store, nothing persists |
| `storage.spool_retention` | `10000` | spool rows kept behind the checkpoint |
| `admin.listen` | `127.0.0.1:7788` | admin listener bind address |
| `admin.enable` | `true` | serve the admin surface (config-dir daemon mode) |
| `admin.token` | "" | bearer token (mandatory for non-loopback binds) |
| `mcp.enable` | `true` | register `/mcp` next to the admin surface; `false` means the daemon does not serve MCP at all (the explicit `eventboat mcp --http` command always does) |
| `plugins.allow_exec` | `true` | allow `grpc:` nodes to launch their `command` argv at deploy time; `false` rejects them before anything is written |
| `plugins.allowed_commands` | `[]` | `path.Match` globs against `grpc.command[0]`; empty = any command while execution is allowed |
| `telemetry.otlp_endpoint` | "" | OTLP/HTTP push endpoint (empty = off) |
| `telemetry.sample_ratio` | `0.1` | trace sampler ratio |
| `telemetry.prometheus` | `true` | serve Prometheus exposition at `/metrics` |

**Pipeline config is code-shaped and trusted by default.** A `grpc:` node
launches an arbitrary process; the Admin/MCP bearer token authenticates the
caller, but it does not constrain what that caller can deploy. When configs
come from agents, tenants, or a shared control plane, set
`plugins.allow_exec: false` (and, if process plugins are needed, narrow
`plugins.allowed_commands` to the absolute paths or PATH names you ship).
The check runs in `ops.Deploy`/`ops.Rollback` after verify and before the
deployed file is written; `eventboat run --config` runs locally and is not
governed by this runtime boundary. Starlark (`script:`) and wasm transforms
are sandboxed and are not affected.

## Verify and IR resolution

Production code builds pipelines only through `internal/verify` (candidate
05): `verify.File`/`verify.Bytes` load, build and judge in one call and
return a `Result` with the built `*ir.Pipeline`, the merged diagnostics and
the strict verdict; `verify.LoadBytes` + `verify.Build` is the two-stage form
for consumers with a middle step (jobs substitutes parameters between the
stages). `ir.Build(cfg, reg, starOpts, parameters)` is the build stage it
wraps. Per node, in order:

1. **Plugin lookup** — the plugin key must resolve in the registry
   (`plugin_unknown`) or, for external nodes, match its manifest
   (`grpc_manifest_name`, `grpc_builtin_conflict` for compiled-in names).
2. **Version pin check** — a node `version:` must equal the registered or
   manifest version (`plugin_version_mismatch`); this is the §6.5 rule that
   makes "documented but absent" impossible.
3. **JSON Schema validation** — the plugin block validates against the
   generated/manifest schema (`plugin_schema`).
4. **Factory instantiation** — the registry factory builds a real instance
   at verify time: the script plugin compiles the Starlark program
   (`expr_starlark_compile`), the wasm plugin compiles the module and checks
   ABI exports (`expr_wasm_compile`), sources/sinks run their typed build
   functions (cross-field rules JSON Schema cannot express live here).

Transform instances declaring `explain-safe` are retained on the IR for
explain dry-runs — but only in the retaining build (`verify.Options.ForExplain`,
used by the CLI/`ops` explain entries and `replay --dry-run`); the default
verify-only build validates every instance and closes it immediately, failure
paths included, so nothing outlives a verify. An explain caller owns the
pipeline and closes the retained instances with `ir.Pipeline.Close` when the
walkthrough is done. Others (wasm — explain never executes guest code) are
always closed immediately. Then: codec resolution
(`codec_unknown`, `codec_config`), order-key compilation, topological sort,
job semantics, telemetry pattern checks and lint.

`explain` renders the **resolved** semantics (candidate 09), never a
per-plugin re-derivation: the sample message is decoded with the entry
source's declared decoder (the same codec instance the engine resolves — a
`raw`/csv source is not fed JSON), each edge predicate is evaluated once per
walk, every inbound edge of a sink is rendered with its own delivery policy
plus the engine's mixed-batch rule (max retries, max explicit timeout, max
interval, jitter if any edge requests it, the union of `retry_on` classes;
the default timeout applies only when no edge in the batch sets one), and a
`required: false` edge shows its terminal drop — the engine drops and commits
the message instead of dead-lettering it. A wasm symbolic line shows the
resolved per-invoke mode (`fast mode (no per-invoke kill switch)` when
`timeout_ms` is unset).

## The diagnostics table

Every diagnostic code that exists in the code, by emitting layer. Severity
`error` fails verify; `warning` is lint (upgraded to error by
`verify --strict`). Example messages are abbreviated.

### Loader: file, syntax, document shape

| Code | Sev | Fires when | Example |
|---|---|---|---|
| `io_read` | error | the config file cannot be read | `open p.yaml: The system cannot find the file specified.` |
| `yaml_parse` | error | YAML syntax error, top level not a mapping, or decode failure | `top level must be a mapping` |
| `empty_config` | error | the document is empty | `configuration is empty` |
| `cfg_unknown_top_section` | error | unknown top-level key | `unknown top-level key "codecs2"` |
| `cfg_api_version` | error | `apiVersion` is not `eventboat/v1` | `apiVersion must be "eventboat/v1"` |
| `cfg_kind` | error | `kind` is not `Pipeline` | `kind must be "Pipeline"` |
| `cfg_metadata_name` | error | `metadata.name` missing/blank | `metadata.name is required` |
| `cfg_metadata_type` | error | `metadata` is not a mapping | `metadata must be a mapping` |
| `cfg_metadata_labels` | error | `metadata.labels` is not a mapping, or a value is not a string | `metadata.labels["env"] must be a string, got int` |
| `cfg_label_invalid` | error | a label key/value violates the selector-safe charset or length | `metadata.labels key "has space" must be 1-63 characters...` |
| `cfg_name_invalid` | error | name violates charset/`..`/reserved-name rules | `metadata.name "con" must be 1-64 characters of [a-zA-Z0-9._-]...` |
| `cfg_namespace_invalid` | error | namespace is not a string or violates the name rules | `metadata.namespace "../evil" must be 1-64 characters of [a-zA-Z0-9._-]...` |
| `cfg_env_unset` | error | `${VAR}` references an unset variable | `environment variable TOKEN is not set` |
| `cfg_env_syntax` | error | `${?VAR:-default}` combines the optional marker with a default, or a default contains a nested `${...}` reference | `${?TOKEN:-x} combines the optional marker '?' with a default` |
| `cfg_default_scope` | error | `:-` used on a scoped reference (`${constants.x:-y}`) | `${constants.tier:-x}: the :- default is only valid for environment variables` |
| `cfg_constant_unknown` | error | `${constants.x}` names an undeclared constant | `unknown constant "vip"` |
| `cfg_constant_embed_type` | error | a list/map/null constant is embedded in text instead of standing as the whole scalar | `constant "tags" is a []interface {}; only scalars can be embedded in text` |
| `cfg_scope_unknown` | error | unknown scope, `${parameters.*}` outside a job pipeline, or `?` on a scoped reference | `unknown scoped reference ${parameters.x}: parameters are only available in job pipelines` |
| `cfg_secret_syntax` | error | malformed secret reference, unknown source, invalid env name, or a default/optional marker | `malformed secret reference: use ${secret:env:NAME} or ${secret:file:/path}` |
| `cfg_secret_unset` | error | `${secret:env:NAME}` names an unset variable | `secret environment variable VL_PASSWORD is not set` |
| `cfg_secret_read` | error | the secret file cannot be read | `secret file "..." cannot be read: ...` |
| `overlay_read` | error | an overlay file cannot be read | `open overlays/prod.yaml: no such file or directory` |
| `overlay_parse` | error | base or overlay is not valid YAML | `yaml: line 3: did not find expected key` |
| `overlay_root` | error | the base or overlay root is not a mapping | `base and overlay roots must be mappings` |
| `overlay_remove_position` | error | `<<remove>>` appears as a list element or at the root | `<<remove>> is only allowed as a map value` |
| `cfg_overlay_name` | warning | an overlay changes `metadata.name` | `overlay changes metadata.name from "base" to "prod"` |

### Loader: sections

| Code | Sev | Fires when |
|---|---|---|
| `cfg_limits_type` | error | `limits` not a mapping; `drain_timeout` not a duration string |
| `cfg_limits_range` | error | `max_in_flight < 1`; `drain_timeout` not positive |
| `cfg_run_type` | error | `run` not a mapping |
| `cfg_run_mode` | error | `run.mode` not `continuous`/`job`/`batch` |
| `cfg_run_schedule` | error | empty schedule, or schedule without `mode: job` |
| `cfg_run_timezone` | error | `run.timezone` is not a known IANA zone, is empty, or conflicts with a `CRON_TZ=`/`TZ=` schedule prefix |
| `cfg_deprecated` | warning | `run.schedule` still uses a `CRON_TZ=`/`TZ=` prefix; migrate it to `run.timezone` |
| `cfg_run_overlap` | error | `run.overlap` not `skip\|all\|latest`, or `overlap: all` — concurrent runs share one spool/checkpoint but hold independent commit trackers, so they would replay each other's in-flight rows and wedge the checkpoint (refused until concurrent runs share a commit tracker; use `skip` or `latest`) |
| `cfg_run_catchup` | error | `catchup_window` not a valid duration |
| `cfg_run_skip` | error | `skip_if_successful` not a boolean |
| `cfg_run_retention` | error | `retention` shape/type/range errors |
| `cfg_dlq_type` | error | `dlq` not a mapping |
| `cfg_dlq_retention` | error | `dlq.retention` missing/not a duration/not positive |
| `cfg_telemetry_type` | error | `telemetry` not a mapping |
| `cfg_telemetry_redact` | error | `redact` not a list of non-empty strings |
| `cfg_telemetry_span_rate` | error | `span_sample_rate` not a number in [0,1] |
| `cfg_codecs_type` | error | `codecs` or a declaration not a mapping |
| `cfg_codec_type` | error | codec declaration missing `type` |
| `cfg_parameters_type` | error | `parameters`/a declaration not a mapping |
| `cfg_parameters_not_job` | error | `parameters:` present without `run.mode: job` |
| `cfg_parameters_decl` | error | any parameter-declaration rule: type mismatch, bad enum/pattern/min/max, default violating constraints, `required` + `default` |
| `cfg_hooks_type` | error | `hooks` not a mapping |
| `cfg_hooks_sink` | error | unknown hook name, or hook not exactly one inline sink block |
| `cfg_unknown_field` | error | unknown field inside `metadata`, `limits`, `run`, `retention`, `dlq`, `parameters`, `grpc`, `batch`, edge attribute blocks, `when` objects, `buffer`, `delivery` |

### Loader/sections: nodes and edges

| Code | Sev | Fires when |
|---|---|---|
| `cfg_missing_section` | error | `sources:` or `sinks:` absent |
| `cfg_section_type` | error | a section is not a mapping |
| `cfg_empty_section` | error | a section present but empty |
| `cfg_node_type` | error | a node is not a mapping |
| `cfg_source_with_depends_on` | error | a source declares `depends_on` (sources have no in-edges) |
| `cfg_sink_workers` | error | a sink declares `workers` (not implemented; sink concurrency is engine-owned) |
| `cfg_from_renamed` | error | node still uses the old `from` key, renamed to `depends_on` (migration diagnostic) |
| `cfg_missing_plugin` | error | node has no plugin block |
| `cfg_multiple_plugins` | error | node has more than one plugin block |
| `cfg_plugin_block_type` | error | source/sink plugin block is not a mapping |
| `cfg_missing_depends_on` | error | transform/sink without `depends_on` |
| `cfg_bad_depends_on` | error | `depends_on` not a name/list/mapping; empty name or block; multi-key list element; attrs that are neither a mapping nor `null` |
| `cfg_when_type` | error | `when` empty, not a string/object, or `expr` empty |
| `cfg_when_lang` | error | `when.lang` not `cel`/`cesql` |
| `cfg_when_route_exclusive` | error | `when` and `route` on one edge |
| `cfg_edge_defaults_field` | error | `edge_defaults` is not a mapping, or declares `when`/`route` (only `delivery`/`required`/`buffer` are allowed) |
| `cfg_route_type` | error | `route` not a non-empty name |
| `cfg_required_type` | error | `required` not a boolean |
| `cfg_buffer_type` | error | `buffer` not a mapping; `type` not `memory` |
| `cfg_buffer_range` | error | `buffer.max_events < 1` |
| `cfg_delivery_type` | error | `delivery` not a mapping |
| `cfg_delivery_range` | error | `retries < 0`; `timeout_ms < 1`; `max_interval_ms < 0` |
| `cfg_delivery_backoff` | error | `backoff` not `exponential`/`constant` |
| `cfg_delivery_jitter` | error | `jitter` not `none`/`full` |
| `cfg_delivery_retry_on` | error | `retry_on` not a non-empty list of known failure classes |
| `cfg_decoder_type` | error | source `decoder` not a codec name string |
| `cfg_encoder_type` | error | sink `encoder` not a codec name string |
| `cfg_order_key_type` | error | sink `order_key` not a CEL string |
| `cfg_batch_type` | error | `batch` not a mapping; unknown batch fields |
| `cfg_batch_range` | error | `batch.size < 1`; `timeout_ms < 1` |
| `cfg_workers_range` | error | `workers < 1` |
| `cfg_version_range` | error | node `version: < 1` |
| `cfg_grpc_type` | error | `grpc` not a mapping |
| `cfg_grpc_command` | error | `grpc.command` not a non-empty string argv |
| `cfg_grpc_env` | error | `grpc.env` value not a string |
| `cfg_grpc_schema` | error | `grpc.schema` not a manifest path |
| `cfg_grpc_restart` | error | `grpc.restart` not `fast-fail`/`restart` |
| `topo_dup_name` | error | duplicate node name within a section (loader) or across all three sections (ir) |
| `grpc_manifest_read` | error | manifest file unreadable, or path references job parameters |
| `grpc_manifest_parse` | error | manifest is not valid JSON |
| `grpc_manifest_kind` | error | manifest kind mismatches the node's section |
| `grpc_manifest_version` | error | manifest version < 1 |
| `grpc_manifest_schema` | error | manifest has no `config_schema` (loader) or schema marshal fails (ir) |

### IR: topology, plugins, expressions, jobs, lint

| Code | Sev | Fires when |
|---|---|---|
| `topo_missing_ref` | error | `depends_on` references an unknown node |
| `topo_sink_as_upstream` | error | `depends_on` references a sink (sinks have no out-edges) |
| `topo_cycle` | error | the DAG has a cycle |
| `topo_no_path` | error | no source-to-sink path exists |
| `topo_orphan` | error | source with no downstream; non-source with no in-edges |
| `plugin_unknown` | error | plugin key not in the registry (all kinds; transform hint notes gRPC transforms are future work) |
| `plugin_version_mismatch` | error | node `version:` ≠ registered/manifest version |
| `plugin_schema` | error | plugin block fails its JSON Schema (also hook sink validation) |
| `grpc_builtin_conflict` | error | `grpc:` block on a compiled-in plugin name |
| `grpc_manifest_name` | error | manifest name ≠ plugin block key |
| `codec_unknown` | error | decoder/encoder names an unknown codec |
| `codec_config` | error | a codec needing configuration is referenced bare instead of via `codecs:` |
| `cfg_codec_shadow` | error | `codecs:` declaration name shadows a registered codec |
| `expr_cel_env` | error | the CEL environment cannot be built |
| `expr_cel_compile` | error | a CEL predicate or order key fails to compile |
| `expr_route_compile` | error | a `route:`-sugared edge's compiled CEL fails |
| `expr_route_dangling` | error | `route:` edge whose upstream transform never assigns `meta.route` |
| `expr_cesql_compile` | error | a CESQL `when` fails to parse |
| `expr_starlark_compile` | error | script plugin: Starlark resolve failed (via `TransformError.DiagCode`, with backtrace context) |
| `expr_wasm_compile` | error | wasm plugin: module unreadable, not a reactor, or missing ABI exports (via `TransformError.DiagCode`) |
| `wasm_no_kill_switch` | warning | wasm transform without `timeout_ms`: no kill switch (escalated by `--strict`) |
| `run_retention_unset` | warning | job pipeline without `run.retention.history`: run history keeps forever (escalated by `--strict`) |
| `batch_no_finite_source` | warning | `run.mode: batch` but no source declares finite exhaustion: the run hangs until cancelled (escalated by `--strict`) |
| `job_file_source_no_eof` | warning | job pipeline file source without `on_eof: stop`: the run never completes (escalated by `--strict`) |
| `job_bad_schedule` | error | `run.schedule` is not a valid 5-field cron |
| `job_source_not_pull` | error | job pipeline source lacks the `pull` capability |
| `job_multiple_pull_sources` | warning | job pipeline with >1 pull source (`cursor` binds the first) |
| `job_parameters_in_continuous` | error | `parameters.*` referenced in a continuous pipeline |
| `job_parameter_unknown` | error | `${parameters.x}` names an undeclared parameter (verify; also the runtime backstop in `SubstituteParameters`) |
| `telemetry_redact_pattern` | error | a `telemetry.redact` pattern is not a valid field-path glob |
| `lint_when_literal` | warning | edge condition is literally `true`/`false` |
| `lint_constant_unused` | warning | a declared constant is never referenced |
| `lint_sql_continuous` | warning | a pull source (sql / pull-capable plugin) used in a continuous pipeline |
| `lint_line_bytes_over_vl` | warning | file source with `max_line_bytes > 262144` in a pipeline with a `victorialogs` sink: VL's `-insert.maxLineSizeBytes` default would skip longer lines server-side |
| `lint_multiline_no_timeout` | warning | file source with multiline `timeout_ms` explicitly `0`: no time-based flush, so an isolated trailing group waits for the next group-starting line |
| `lint_collector_batch_one` | warning | file source plus a non-`drop`/`debug` sink whose effective `batch.size` is 1 (unset, or explicit `1`): the collection shape should batch |

### Retired codes

Spec v1.19 retired the hand-parsed transform diagnostics —
`cfg_transform_main_field`, `cfg_script_type`, `cfg_split_type`,
`cfg_wasm_type`, `cfg_wasm_module`, `cfg_wasm_range`, `cfg_wasm_allow` —
their checks now surface as `cfg_missing_plugin`/`cfg_multiple_plugins` or
`plugin_schema` issues like every other kind. `expr_starlark_compile`,
`expr_wasm_compile` and `wasm_no_kill_switch` survive via error
classification (see [Plugins](03-plugins.md)).

## Where diagnostics are consumed

- `verify` / `run` / `test` CLI verbs print `severity[code] file:line:
  message` plus hints; `--json` emits the structs, including `path` when the
  diagnostic is anchored to a YAML key.
- The LSP converts the same diagnostics into editor squiggles
  (`internal/lsp/diagnostics.go`).
- The MCP `verify` tool returns them with an `ok` verdict so agents iterate;
  `deploy` fails the tool call when verification fails — verify-first has no
  bypass.

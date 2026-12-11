# Deploying Eventboat on Kubernetes

Eventboat's primary deployment shape is deliberately boring
(redesign-v3.md §6.7): **one Go binary, one Deployment, pipelines mounted
from a ConfigMap**. There is no Operator and no control plane — the M4
review ruled one redundant (R14): the binary already owns
verify-first-reload (`POST /admin/deploy`, SIGHUP), health surfaces
(`/live`, `/ready`) and crash recovery (spool replay + source watermarks),
which is precisely the reconciliation an operator would re-implement.

See [examples/k8s/deployment.yaml](../examples/k8s/deployment.yaml) for a
ready manifest. The essentials:

- **Replicas: 1, strategy: Recreate.** The spool (SQLite) is local-disk
  per-pipeline state; two active instances over one spool volume is
  meaningless. Single-active per pipeline group is the v3 HA model (§6.7);
  rescheduling relies on at-least-once recovery, not multi-active sharing.
- **Probes.** `/live` for the process, `/ready` for readiness (503 while the
  service drains). Both return fixed strings with no data and are exempt from
  the bearer token — a kubelet probe cannot carry a Secret — while the Host
  allowlist still applies (wildcard binds, the usual in-cluster shape, carry
  none).
- **Config rollout.** Mount the pipeline directory from a ConfigMap, then
  either POST the new config to `/admin/deploy` (it verifies first and
  refuses invalid configs — the no-bypass rule), send **SIGHUP** (the daemon
  re-scans the directory and deploys the new or changed files; a file whose
  bytes match the deployed copy is skipped). `--recursive` also scans
  subdirectories (hidden directories such as `.git` are skipped) for
  per-team layouts; pipelines are keyed by `metadata.name`, or by
  `metadata.namespace/metadata.name` when a document sets a namespace, so
  teams can either keep names unique globally or scope the same name with a
  namespace (each namespace gets its own deployed file and store). A file that fails verification does not
  touch the running instance — it appears as `last_reload_error` (with
  `last_reload_at`) in that pipeline's status, so `kubectl exec ... curl
  /admin/status.json` explains a rollout that did not take effect. A changed
  deploy keeps the previous document, so
  `POST /admin/rollback/{pipeline}` (or MCP `rollback`) verifies and restores
  it if a rollout is bad. When a release changes several pipelines at once,
  POST `{"configs": [...]}` to `/admin/deploy`: the whole set verifies before
  any starts, and a failure midway restores the ones already applied. SIGHUP does not
  prune by default, so either start the daemon with `--prune` (the mounted
  directory becomes authoritative) or undeploy a removed pipeline explicitly
  with `POST /admin/remove/{pipeline}` (or the MCP `remove` tool), which also
  deletes the deployed and rollback copies while retaining the pipeline's
  store; otherwise restart the pod (`kubectl rollout restart`). Sources
  resume from committed watermarks, so the gap is covered at-least-once.
- **State.** `emptyDir` disappears with the pod — fine for at-least-once
  sources with committed offsets (Kafka groups), but attach a
  PersistentVolumeClaim when the spool/dead-letter history must survive
  rescheduling (the common case for job pipelines with watermarks). The
  single-writer lease relies on the filesystem honoring advisory locks: use
  local disk or a block-backed PVC; on NFS/RWX the lock may not protect
  across nodes, so keep `Recreate` and one replica.
- **Admin surface.** Binds 127.0.0.1 by default (`kind: Runtime` config
  changes the listener). It authenticates with a bearer token
  (`--admin-token` / `EVENTBOAT_ADMIN_TOKEN` / `admin.token` in the Runtime
  config): with a token set, every request — including `/admin/deploy` —
  needs `Authorization: Bearer <token>`, except the token-exempt `/live`
  and `/ready` probes. Non-loopback listens (the usual in-cluster shape)
  **refuse to start without a token**; keep the token out of the ConfigMap
  (an env var from a Secret fits the resolution order). Pipeline YAML is
  code-shaped (a `grpc:` node launches a process), so set
  `plugins.allow_exec: false` in the Runtime config when agents or other
  tenants can reach the write surface; add `plugins.allowed_commands` only
  if process plugins are actually needed.

## Why no Operator (recorded trim, M4 review R14)

An Operator adds a controller loop, CRDs and RBAC to do what the binary
already does natively: validate configs (gate 1), replace pipelines
gracefully (drain + start), expose status, and recover state. If a
GitOps-style reconciler is ever wanted, `eventboat verify` in CI plus the
deploy API already compose into one. The spec's own non-goals (§2.3) list
"K8s Operator / control plane" as out of scope; M4 honors that with this
manifest + document instead.

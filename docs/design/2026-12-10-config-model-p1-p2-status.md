# v1.1 配置模型 P1/P2 实施状态与决策记录

| 状态 Status | 日期 Date | 关联 Links |
|---|---|---|
| Implemented — P1/P2 已交付项与不做清单 | 2026-12-10 | [配置模型调研](2026-12-10-config-model-research.md) · [v1.1 P0 实施计划](2026-12-10-config-model-v1.1-p0-plan.md) · [Configuration & diagnostics](../developer/04-config-pipeline.md) · [Kubernetes deployment](../k8s.md) |

本文收口调研文档 §9.3 的 P1 与 P2：逐项记录**已交付**的能力及其提交、
**明确不做或延后**的项与理由、以及少数**残留**项。调研文档的“不做则明确写入
不做清单”在这里兑现——路线图上的每一项，要么有提交，要么有裁决。

---

## 1. 结论

P0（W0–W3）之后，P1 与 P2 的**全部语法层、诊断层与单机运维层**能力已经落地，
没有留下“半实现”的配置语义：新增字段都向后兼容，老配置行为不变。P2 中
**只有外部死信路由与 CRD/OpAMP 没有做**；命名空间与按错误类重试已补齐，
剩下两项的共同点是**终态设计与车队控制面**，而不是单机日志采集的缺口。
调研文档 §9.4 的判断继续成立：差距在工程化，不在范式；这两项的推迟不改变结论。

---

## 2. 已交付

### 2.1 P1 — 诊断、生命周期、信任、时区

| 能力 | 缺口 | 提交 |
|---|---|---|
| 诊断 JSON Pointer `path`、列号与 related 位置；`run.timezone`（IANA，默认 UTC，verify 校验） | G11、G6 | `163ba14` |
| 只读密钥引用 `${secret:env:NAME}` / `${secret:file:/path}`，无效即报错；诊断与 `config show` 按值脱敏 | P1 secrets | `c78af18` |
| `PipelineStatus` 暴露 `config_hash` / `generation` / `deployed_at`；显式 `remove` 删除部署与回滚副本、保留 store | G2 | `ca828cd` |
| 变更部署保留上一版为已验证的回滚目标；`POST /admin/rollback/{pipeline}` 与 MCP `rollback` | G2 | `2fde80c` |
| 部署期执行策略：`plugins.allow_exec` / `plugins.allowed_commands` 拒绝 `grpc:` 进程插件 | G3 | `bf6bd89` |
| SIGHUP 目录 reload 的 opt-in `--prune`（默认保留，掉出目录的管道不隐式删除） | G2 | `2523099` |
| cron 时区前缀弃用告警 + `eventboat config migrate` | G6 迁移 | `f5678a7` |

`config diff`（见 2.2）同时补上了 G2 里“状态可比较”的一半：部署副本与源文件
的漂移不再只能靠重启发现。

### 2.2 P2 — 车队协作、投递深度、配置作为数据

| 能力 | 缺口 | 提交 |
|---|---|---|
| `metadata.labels`（校验键/值、确定性排序诊断）+ `/admin/status.json?labelSelector=` 与 MCP `status` 选择器（`key=value` / `key!=value` / `key` / `!key`） | G4 | `0a2b431` |
| `delivery.retry_on`：按 sink 失败类（`timeout`/`connection`/`rate_limited`/`unavailable`/`rejected`/`other`）限定重试；`internal/delivery` 统一分类，HTTP/VictoriaLogs 按状态码与传输错误归类，混合批次取并集，DLQ 原因写明类名 | G7 | `1845fc8` |
| `metadata.namespace`：限定身份 `namespace/name`，贯穿部署文件（`team-a@orders.yaml`）、store/lease、状态（`pipeline` + `namespace`）、Admin 通配路由、MCP 参数、`config diff --deployed` 与 reload/prune；裸名保持历史 key，采用 namespace 即新身份 | G4 | `028ecaa` |
| 插件级 `description` / `examples`；`plugin catalog` 输出摘要；`eventboat plugin docs` 生成 `docs/plugin-reference.md` | G5 | `0c8d7d6` |
| 插件 schema 内嵌经校验的 `examples`；字段级 `examples=` schema tag；golden schema 同步 | G9 | `7f0778c` |
| 部署 dry run：不落盘地 verify + 拓扑/边/key 的语义 diff，`deploy` 增加 `dry_run`（REST 与 MCP） | G8 | `06de354` |
| `eventboat config diff`：两个文件，或 `--deployed NAME --data-dir DIR`；输出 `changed` / `identical` 与结构差异 | G8 | `7ba7327` |
| 投递 `max_interval_ms` 与 `jitter: none\|full`（全抖动，0..cap）；混合 sink 批次取上界的规则写入文档与 `explain` | G7 | `ba4edc3` |
| `--config-dir` / `mcp` 的 `--recursive`：按团队子目录组织管道，隐藏目录跳过；同名管道可用 namespace 共存 | G4 | `e341ae2` |

### 2.3 验收

每个提交在推送前都跑过：`go test ./... -count=1`、受影响包的 `-race`、
`go vet ./...`、`go mod tidy -diff`、`git diff --check`、schema golden 再生成
无差异、`sitegen` 链接检查；CLI 帮助快照在用法变更后用 `-update` 重新生成。
新增测试覆盖每条能力，包括选择器解析、dry-run 的新建/变更/仅边差异、
`config diff` 的退出码、抖动上下界、递归 reload 的隐藏目录跳过、reload 失败
状态、批量部署的拒绝/补偿、retry_on 的类选择与混合批次并集，以及 namespace
的 key/文件/store 分离、限定路由与命名空间内作业历史。

---

## 3. 决策记录：不做或延后

| 项 | 裁决 | 理由 | 重新评估的前置 |
|---|---|---|---|
| **`dlq.sink`**（G7 剩余） | 不做 | 引擎级死信是 Eventboat 的一致性锚点：`replay --dlq`、作业历史、store 内的死信计数都依赖它。外置死信需要第二条投递路径、独立的背压与顺序语义，还要解决 replay 来源标记；收益是把死信“再送一次”，代价是两套终态。`retention` + `replay` 已覆盖单机场景 | 只有在死信必须离开实例（合规留存、跨系统告警）时才设计；届时优先做“死信导出”而不是替换引擎 DLQ |
| **CRD / Operator**（P2 尾项） | 不做 | [k8s.md](../k8s.md) 已记录 M4 裁决 R14：二进制自己完成 verify-first reload、状态暴露与崩溃恢复，Operator 会把同一套协调逻辑再实现一遍。CRD 若没有控制器只是“另一种 YAML 存储”，还会引入 `status` 子资源与 RBAC 的双维护 | 出现多集群 GitOps 车队的明确需求；届时 CRD 从 `internal/schema` 同源生成，控制器只调用现有 `/admin/deploy` |
| **OpAMP** | 不做 | 它是车队管理协议（远程配置下发、健康上报），单机与单 Deployment 形态没有消费者；Eventboat 的远程面已经是 Admin/MCP + SIGHUP | 与 CRD 同期评估；namespace 身份已具备，但远程下发仍缺控制面、RBAC 与冲突解决语义 |
| **`config fmt`** | 不做（保持） | 调研 §7.6 的结论：收益是 diff 噪音，成本是格式化器要理解注释与 anchors；`config show` 输出的是规范化视图而不是改写源文件 | 若开始承接外部生成的、格式不可控的配置再看 |
| **`include:`** | 不做（保持） | 会让行号、管道身份与 LSP 单文档模型复杂化；overlay 已覆盖“复用 + 环境差异”，且合并发生在解析后，语义可解释 | 不计划重新评估 |

---

## 4. 残留项

**`last_reload_error`**（G2 的最后一半）在本记录之后补齐：SIGHUP reload 拒绝
的文档不改动运行实例，只在该管道的状态里留下 `last_reload_error` /
`last_reload_at`；成功写入（deploy、rollback、remove，或 reload 发现文件与
部署副本一致）即清除。无法解析出管道名的文档仍然只写 stderr——没有身份就无法
归属。

**多管道原子部署**也随后补齐：`deploy` 接受 `configs`（REST body 数组或
MCP `deploy` 的 `configs` 字段），先对全部文档做 verify + 执行策略 + 重名
检查（任一失败则整批拒绝、什么都不写），再按顺序部署；中途失败时把已替换的
管道恢复为批次前的字节、删除本批新建的管道，并报告恢复本身是否失败。这不是跨
进程的严格原子性——每条管道是独立引擎——而是补偿事务；SIGHUP 的逐文件隔离
语义保持不变（一个坏文件不阻塞其他文件仍是刻意的可用性选择）。

**命名空间**也已补齐（`028ecaa`）：`metadata.namespace` 把部署身份限定为
`namespace/name`，部署文件、store/lease、状态、Admin 路由、MCP 参数、漂移
diff 与 reload/prune 全部按 key 工作；裸名保持历史 key，所以不需要存储迁移，
采用 namespace 是显式的新身份。原先担心的“存储键迁移”通过“裸名不变、命名空间
另起新 key”的设计绕开了——代价是给既有管道加 namespace 会从空 store 开始，这
写在文档里。

`retry_on` 的裁决也随之更新：它原以为必须先改插件 ABI，实际用**叶子包分类 +
内置 sink 显式标注**就完成了；外部 gRPC 插件仍然只能报告 `other`（ABI 不传
类），配置层已把 `other` 暴露为可选类，等 ABI 升版再补真实分类即可，不阻塞
内置路径。

P1/P2 清单至此全部落地或有明确裁决，没有遗留的“半实现”能力。

---

## 5. 与调研文档的关系

- 调研文档 §9.2 的 12 个缺口中，G1、G2、G3、G4、G6、G9、G10、G11 关闭；
  G5、G8 关闭；G7 部分关闭（`max_interval_ms`/`jitter`/`retry_on` 已做，
  `dlq.sink` 不做，见 §3）。
- §9.3 的 P1/P2 优先级表**仍然有效**，本文件只是把每一项落到提交或裁决上；
  P0 的完成状态见 [v1.1 P0 实施计划](2026-12-10-config-model-v1.1-p0-plan.md)。
- 若未来重启车队路线，顺序应是 **namespace → CRD/控制器 → OpAMP**：没有限定
  身份，后两者都无法定位管道。

# 配置模型竞品调研与 v1.1 演进建议

| 状态 Status | 日期 Date | 关联 Links |
|---|---|---|
| Research — P0–P2 shipped; deferrals recorded | 2026-12-10 | [v1.1 P0 实施计划](2026-12-10-config-model-v1.1-p0-plan.md) · [P1/P2 状态与决策](2026-12-10-config-model-p1-p2-status.md) · [redesign-v3 §5](../../redesign-v3.md) · [Configuration & diagnostics](../developer/04-config-pipeline.md) · [competitor-research.md](../../competitor-research.md) |

本文回答一个问题：**Eventboat 的配置模型有没有更优的设计？** 方法是对 2026 年
主流采集/管道代理的配置做一次横向调研，再用 Eventboat 的硬约束（轻量、单二进制、
配置即数据、Agent 可生成、严格校验、边是一等对象）过滤候选方案。结论先行：

1. **不需要换范式。** 三段式 `sources` / `transforms` / `sinks` + 命名组件 +
   `depends_on` 显式连边 + 插件名即键，已经是 2026 年数据面配置的主流正确解，
   而且 Eventboat 在边级投递、job 模式、explain/test 等语义层比多数竞品更靠前
   （每条边可带 `when` / `delivery` /
   `required` / `buffer`，有 per-edge 投递语义、插件级 JSON Schema、CEL + Starlark、
   pipeline 级 job 模式）。
2. **真正的差距在“配置作为数据”的工程化**，不在拓扑语法：整文档 JSON Schema、
   base + overlay 组合、类型一致的字面量替换、替换转义、有效配置视图、弃用/迁移
   机制；若配置交给 Agent 或车队，还要补运行时生命周期与信任边界。
3. **建议做 v1.1 增量演进，不做 v2。** 六项 P0 全部向后兼容（其中三项是把现在的
   “报错”变成“可用”：多键 `depends_on`、数值 constants、字面量 `${...}`），
   不触碰引擎与运行时语义；不建议引入 Alloy 式表达式语言、OTel Collector 配置
   兼容、TOML/HOCON 或隐式链式语法。

---

## 1. 评估基线：Eventboat 现在是什么

### 1.1 现行模型

一个管道 = 一个 YAML 文档，三个拓扑段 + 若干框架段：

```yaml
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: collector }

constants:
  app: nginx

sources:
  logs:
    decoder: json
    file: { path: logs/*.jsonl }

transforms:
  stamp:
    depends_on: [logs]
    fields: { fields: { app: "${constants.app}" } }

sinks:
  victorialogs:
    depends_on: [stamp]
    encoder: json
    batch: { size: 500, timeout_ms: 2000 }
    victorialogs: { url: http://127.0.0.1:9428 }
```

关键决策（详见 `redesign-v3.md` §5.2）：

| 维度 | Eventboat 的选择 | 竞品对照 |
|---|---|---|
| 格式 | 仅 YAML 1.2（天然接受 JSON） | Vector 推荐 YAML；Fluent Bit 3.2 起 YAML；OTel/Filebeat/Alloy 均 YAML/HCL |
| 拓扑 | 按角色分三段 + 下游声明 `depends_on` | Vector/OTel/Flume 同属“按角色分段”范式 |
| 组件引用 | 插件名即键：`kafka: { ... }` | Vector/OTel 需要 `type` + 配置两层；Fluent Bit 需要 `name` |
| 连线 | `depends_on` 是边，可带属性 | Vector `inputs` 只是名字列表；OTel pipeline 是线性列表；主流 log/event agent 中少见把边做成属性容器的实现 |
| 谓词 | CEL（可选 CESQL） | Vector VRL、OTel OTTL、Fluent Bit 无通用谓词 |
| 映射 | Starlark | Vector VRL、Benthos Bloblang、Alloy 表达式 |
| 校验 | 严格白名单 + 插件 JSON Schema + 稳定诊断码 | Vector 三层 validate；OTel `validate`；Fluent Bit 基本无 schema |
| 组合 | `--config` / `--config-dir` | Vector 多文件/目录；OTel 多 `--config` 合并 + provider；Fluent Bit includes |
| 作业 | pipeline 级 `run`（job/batch） | 采集代理里少见；dagu 一类作业系统才有 |

### 1.2 已经领先的地方（不要改掉）

- **边是一等对象**：`when` / `route` / `delivery` / `required` / `buffer` 都挂在边上，
  路由和投递策略不需要额外节点。这是 Eventboat 相对 Vector/OTel 的核心表达力优势。
- **插件名即键 + 两层命名空间**：节点层只有框架字段白名单，插件块内零保留字，
  `type` / `config` 撞名问题结构性消失（`internal/schema/schema.go`）。
- **Schema 同源**：插件配置结构体同时生成 JSON Schema、默认值和严格校验
  （`plugin schema`、LSP、MCP catalog 共用）。多数竞品仍在“文档 + 运行时解析”。
- **默认值在加载期物化**：下游不再各自补默认，`explain` 看到的是真实生效值。
- **诊断是一等值**：稳定 code + file/line + hint，CLI/LSP/MCP/Admin 同一份。
- **可解释性**：`explain` 能按真实 codec 解码样例消息、逐边求值、渲染
  mermaid/ASCII 拓扑（`internal/explain/topology.go:11`）。
- **作业语义在引擎**：调度、重叠、补偿、历史、参数绑定不进源插件（§5.8）。

### 1.3 可验证的摩擦点

以下是写这份调研时在仓库里实际验证过的，不是猜测：

| # | 现象 | 证据 | 影响 |
|---|---|---|---|
| 1 | `${constants.x}` 不能用于数值/布尔字段 | `batch: { size: "${constants.batch_size}" }` → `cfg_batch_range`；同样位置用环境变量 `${EB_BATCH}` 却通过（env 替换会把标量重新打 tag，constants 替换只是 `fmt.Sprintf("%v")`） | 常量只能当字符串用；与 env 行为不一致（`internal/config/loader.go:1213` vs `:1335`） |
| 2 | 多上游带属性时 `depends_on` 写法别扭 | 顶层多键 map 被拒：`depends_on object elements ... must have exactly one key`（`internal/config/sections.go:366`） | 只能写 `[{a: {...}}, {b: {...}}]`，不符合 YAML 直觉 |
| 3 | overlay 已写进设计但未实现 | `redesign-v3.md` §5.5 承诺 `verify a.yaml + prod.yaml`；CLI 只有单个 `--config`，grep 无 overlay 实现 | 多环境只能复制文件或堆 `${ENV}` |
| 4 | 没有整文档 Schema | `eventboat plugin schema` 只导出单插件；`docs/developer/04-config-pipeline.md` 的校验是手写白名单 | 编辑器/Agent 无法对“整份文档”做补全与校验 |
| 5 | 没有“有效配置”视图 | `explain` 解释语义，但不输出合并/替换/默认值后的文档 | 排查“为什么生效值是 X”只能读代码 |
| 6 | 没有弃用/迁移机制 | 只有一次性的 `cfg_from_renamed` | 字段演进只能硬切 |
| 7 | 密钥只有 `${VAR}` | 无文件/密钥管理器引用 | K8s Secret 之外的场景要自己做 wrapper |
| 8 | 诊断没有结构化路径 | `Diagnostic` 只有 File/Line（`internal/config/config.go:24`） | Agent/LSP 难以精确定位嵌套字段 |

注意第 1 条不是“功能缺失”，而是**类型系统的不一致**：环境变量替换会
`retagScalar` 成 `!!int` / `!!bool`，constants 替换却发生在解码之后，永远是
Go `string`。这正好说明“配置即数据”不能只做一半。

---

## 2. 竞品扫描（2026-12）

### 2.1 Vector（Datadog）

**格式与结构。** Vector 读取 YAML / TOML / JSON，官方当前推荐 YAML 作为默认格式
（`/etc/vector/vector.yaml`）。顶层是 `sources` / `transforms` / `sinks` /
`enrichment_tables`；每个组件是一个 **ID 键 + `type` + 选项**，连线用 `inputs`
列出上游 ID，支持 `*` 通配（[configuration](https://vector.dev/docs/reference/configuration/)）。

```yaml
sources:
  app:
    type: file
    include: [/var/log/app/*.log]
transforms:
  parse:
    type: remap
    inputs: [app]
    source: . = parse_json!(.message)
sinks:
  out:
    type: console
    inputs: [parse]
```

**组合。** 可以重复 `--config`、传 glob，或 `--config-dir`（一个组件一个文件，
文件名即组件 ID，文件内不写外层 kind 键）；多个文件被视为**一份统一配置**。

**校验与测试。** `vector validate` 分三层：correctness（必填/类型）、topology
（至少一源一汇、`inputs` 引用有效）、environment（目录可写、端点可达）；
`--no-environment` / `--skip-healthchecks` 可裁剪（[validating](https://vector.dev/docs/administration/validating)）。
配置内可写 `[[tests]]`：`insert_at` 注入 mock 事件、`extract_from` 取某个 transform
的输出、用 VRL `assert!` 断言，`vector test` 运行（[unit tests](https://vector.dev/docs/reference/configuration/unit-tests/)）。
Schema 能力是实验性的：`schema.enabled` / `schema.validation` 会在校验期检查
sink 期望的字段/类型，但官方明确说“完整愿景从未完全实现”（[schema](https://vector.dev/docs/reference/configuration/schema/)）。

**启示。** 组件图 + 三层 validate + 内联测试是成熟组合；`type` 与 ID 的两层包装
是 Eventboat 已经省掉的仪式。Schema 的教训是：**连 Vector 都没把全量 schema 做成**，
所以 Eventboat 应先把“整文档 schema”做成可生成、可校验的确定性子集，而不是追求
任意插件的静态完备。

### 2.2 Fluent Bit

**格式与结构。** YAML 自 3.2 起可配置全部能力；官方把 classic（INI 风格）描述为
“正在退场的自定义格式”，鼓励迁移 YAML，并明确 YAML 才支持 processors
（[v4 YAML](https://docs.fluentbit.io/manual/4.0/administration/configuring-fluent-bit/yaml)）。
顶层段：`service` / `parsers` / `multiline_parsers` / `pipeline` / `plugins` /
`upstream_servers` / `env` / `includes` / `defaults` / `extensions`（[current YAML](https://docs.fluentbit.io/manual/administration/configuring-fluent-bit/yaml)）。

**pipeline 形状。** `inputs` / `filters` / `outputs` 都是**列表**，每项用 `name`
选插件，`alias` 区分同类实例；输入打 `tag`，过滤器/输出用 `match` / `match_regex`
按 tag 路由（[pipeline section](https://docs.fluentbit.io/manual/administration/configuring-fluent-bit/yaml/pipeline-section)）。
多个 `pipeline` 块在内部**合并成一条**流水线。`processors` 挂在单个 input/output 上，
不做 tag 匹配、在插件自己的线程里跑，是绕开 filter 多线程瓶颈的性能逃生口
（[processors](https://docs.fluentbit.io/manual/data-pipeline/processors)）。

**v5 的现代化。** v5.2.1 支持 YAML anchors / aliases / `<<` merge keys 和
`defaults` 段，**并且跨 included files 生效**（[what's new in v5](https://docs.fluentbit.io/manual/installation/whats-new-in-fluent-bit-v5)）；
`extensions`（v5.1+）承载 OpAMP 等外部工具配置。

**启示。** 这是“最低仪式感”的轻量采集代表：tail → 输出可以只有 5 行。代价是
拓扑隐式（tag 匹配不可静态枚举）、类型全是字符串、没有文档级 schema。
YAML anchors/defaults 的演进说明：**复用是刚需**，但 Fluent Bit 用 YAML 原生
机制解决，而不是引入新语言。

### 2.3 OpenTelemetry Collector（以及 OTel 声明式配置）

**Collector 配置。** YAML；`receivers` / `processors` / `exporters` / `connectors`
/ `extensions`，真正运行什么由 `service.pipelines` 列出；组件用 `type[/name]`
区分同名实例（`otlp/2`），同一个 processor 在不同 pipeline 里是不同实例
（[configuration](https://opentelemetry.io/docs/collector/configuration/)）。
环境变量语法是 `${env:NAME}`，支持 bash 风格默认值 `${env:DB_KEY:-mydefault}`，
字面 `$` 写 `$$`。多个 `--config` 会合并成一份 YAML，文件之间可互相引用，
也可用 `${file:exporters.yaml}` 内联；还支持 `file:` / `env:` / `yaml:` /
`http(s):` 等 config provider 和 `--set key=value`。

**Connector** 是它最有设计感的抽象：既是某条 pipeline 的 exporter，又是另一条的
receiver，从而支持跨 pipeline 的 fan-out/fan-in、信号转换和路由。

**OTel 声明式配置。** 2026-03 稳定的是 **SDK 配置**的一套规范：JSON Schema
（`opentelemetry-configuration` v1.0.0）、YAML 文件格式、内存模型、
`ConfigProperties`、`PluginComponentProvider`、`Parse`/`Create`、`OTEL_CONFIG_FILE`
（[stable declarative config](https://opentelemetry.io/blog/2026/stable-declarative-config)）。
它**不是** Collector 的 `receivers/processors/exporters` 配置；官方只说 Go 实现
目前用于 Collector 的 internal telemetry。路线图是“declarative configuration first”
并逐步弃用互操作性差的环境变量。

**启示。** OTel 证明了 schema-first 是方向，但也暴露了两个问题：① `service.pipelines`
的“声明 + 激活”两段式很啰嗦；② pipeline 是线性列表，没有 per-edge 属性，路由要靠
connector 另建拓扑。Eventboat 的“声明即激活 + 边带属性”更轻、更直接，不应向它靠拢。

### 2.4 Grafana Alloy（原 River / Grafana Agent Flow）

**格式与结构。** HCL 风格：`component.type "label" { attr = expression }`；
组件之间通过**引用导出值**连线，例如 `local.file.credentials.content`、
`discovery.kubernetes.services.targets`；块顺序无关，解析器自动推依赖
（[syntax](https://grafana.com/docs/alloy/latest/get-started/syntax/)）。
支持表达式、函数、`sys.env(...)`；组合能力包括 `import.file` / `import.git` /
`import.http` / `import.string`、`declare`、`foreach`、`remotecfg`
（[config blocks](https://grafana.com/docs/alloy/latest/reference/config-blocks/)）。
Grafana Agent 已于 2025-11-01 EOL，官方推动迁移 Alloy。

**启示。** 引用/表达式解决了“复用 + 派生值”，是 YAML 做不到的；但代价是配置变成
了一门语言：模板工具（Puppet/Ansible）集成复杂、静态 schema 困难、Agent 生成容易
产生“能解析但语义错”的配置。Eventboat 的“配置即数据”原则（schema 校验、Agent
生成、CRD 血统）与它相反，**不应采用**。

### 2.5 Filebeat / Elastic Agent

**格式与结构。** YAML；`filebeat.inputs` 是一个**扁平列表**，每项 `type:
filestream` + `paths` + 选项；processors 挂在 input 上；output 是全局段；没有组件图，
一个文件只能被一个 input 匹配，重叠会“unexpected behaviour”
（[filestream](https://www.elastic.co/docs/reference/beats/filebeat/filebeat-input-filestream)）。
环境变量替换是 `${VAR}`（Elastic 通用约定）。

**启示。** 扁平列表对“只采集、不分支”的场景足够简单，但无法表达 join、per-edge
投递、条件路由。Eventboat 的图模型是必要的复杂度，不是过度设计。

### 2.6 Logstash

**格式与结构。** 自定义 DSL：`input { ... }` / `filter { ... }` / `output { ... }`，
条件用 `if [field] =~ "..." { } else if ... { }`，输出块里可以再嵌套条件
（[config examples](https://www.elastic.co/guide/en/logstash/current/config-examples.html)）。
多管道用 `pipelines.yml`，JVM 运行。

**启示。** 条件 DSL 灵活，但拓扑不可静态枚举、无 schema、重。它代表了 Eventboat
明确要避免的“配置里写程序”的一极。

### 2.7 Redpanda Connect（原 Benthos）

**格式与结构。** YAML；根段 `input` / `pipeline.processors` / `output`，另有
`http` / `buffer` / `*_resources` / `logger` / `metrics` / `tracer`。组件同样是
**插件名即键**（`input: redpanda:`、`output: aws_s3:`、`- mapping: |`），没有独立
`type` 字段；组件可以嵌套（input 带 processors，processor 再带 processors）
（[configuration](https://docs.redpanda.com/connect/configuration/about)）。

```yaml
input:
  redpanda:
    seed_brokers: [ TODO ]
    topics: [ foo, bar ]
pipeline:
  processors:
    - mapping: |
        root.message = this
output:
  aws_s3:
    bucket: logs
```

**路由。** 通过 `switch` 输出按条件选择下游，或把路由写进 Bloblang；拓扑是
“单输入 → 处理器链 → 输出树”，不是任意 DAG。

**工具链（最值得借鉴的部分）。**

- `rpk connect lint`：语法 + 未识别字段 + 可选 `--deprecated` 弃用字段报告 +
  `--skip-env-var-check`，退出码 1 适合 CI（[lint](https://docs.redpanda.com/streaming/current/reference/rpk/rpk-connect/rpk-connect-lint)）。
- `rpk connect test`：配置内或同级 `*_benthos_test.yaml` 定义单测，
  `target_processors` 可用 label 或 JSON Pointer，`input_batch` / `output_batches`
  支持 `content_equals` / `json_equals` / `bloblang` 等断言
  （[unit testing](https://docs.redpanda.com/connect/configuration/unit_testing)）。
- `rpk connect echo`：打印规范化后的解析配置，用来发现拼写/默认值问题；
  `rpk connect create` 生成带默认值的脚手架，`rpk connect list` 列组件。
- 环境变量默认值：`${KAFKA_BROKER:localhost:9092}`。
- 复用：`*_resources` + `label` 定义可复用组件，`-r` 导入/通配；`-w` 热重载，
  非法更新被忽略、旧配置继续跑。

**启示。** 这是与 Eventboat 最接近的“轻量、现代、配置即数据”同行：插件名即键、
YAML、lint/test/scaffold/echo 全都有。差别在 Eventboat 是**通用 DAG + 边属性**，
Benthos 是单管道树 + switch。Eventboat 应借鉴它的 `echo`（有效配置）、`create`
（配方）、`--deprecated`（弃用报告），但不必改成它的单管道形状。

### 2.8 LoongCollector / iLogtail（阿里，CNCF）

**格式与结构。** JSON pipeline：`inputs` / `processors` / `aggregators` /
`flushers`，每个插件用 `Type` + 选项；100+ 内置插件；支持 SLS 控制台、SDK、
K8s Operator 远程管理；每条 pipeline 独立队列与背压
（[GitHub](https://github.com/alibaba/loongcollector)、
[SLS pipeline config](https://www.alibabacloud.com/help/doc-detail/3045529.html)）。

```json
{
  "inputs":     {"Type": "input_file", "FilePaths": ["/app/**/output.json"]},
  "processors": {"Type": "processor_parse_json_native", "SourceKey": "content"},
  "flushers":   {"Type": "flusher_sls", "Logstore": "..."}
}
```

**启示。** 这是与 Eventboat 最接近的“配置即数据 + 插件注册表 + 远程管理”路线，
说明该路线在超大规模生产里成立；但 JSON 冗长、`Type` 包装、缺少边属性与 job 语义。
Eventboat 的 YAML + 插件名即键在人写体验上更好。

### 2.9 横向对比

| 系统 | 格式 | 拓扑/连线 | 路由条件 | 校验 | 组合/多环境 | 表达力 | 轻量度* |
|---|---|---|---|---|---|---|---|
| Eventboat | YAML | 三段 + `depends_on`（边带属性） | CEL / CESQL + `route` | 白名单 + 插件 JSON Schema + 稳定诊断 | `--config-dir`；overlay 未实现 | Starlark + CEL | 高 |
| Vector | YAML/TOML/JSON | 三段 + `inputs`（ID/glob） | VRL | 三层 `validate`；schema 实验性 | 多 `--config` / glob / config-dir | VRL | 中 |
| Fluent Bit | YAML（classic 退场） | 三段列表 + tag/match | 无通用谓词；processor | 基本无 schema | includes + anchors/defaults | Lua / processor | 很高 |
| OTel Collector | YAML | 四段 + `service.pipelines` + connector | OTTL | `validate` | 多 `--config` 合并 + provider + `--set` | OTTL | 中低 |
| Alloy | HCL 风格 | 组件 + 导出引用 | 表达式 | 组件 schema + `fmt` | import.file/git/http、declare、foreach | 表达式/函数 | 低 |
| Filebeat | YAML | 扁平 inputs 列表 | 有限（processors） | 弱 | 多文件 | 有限 | 高 |
| Logstash | 自定义 DSL | input/filter/output + 条件 | if/else | 弱 | pipelines.yml | 插件 + 条件 | 低 |
| Redpanda Connect | YAML | input → processors → output 树 + switch | Bloblang | lint/test | resources/labels、`-r` 导入 | Bloblang | 高 |
| LoongCollector | JSON | inputs/processors/flushers | 插件 | 弱 | 远程配置 | SPL + 插件 | 高 |

\* “轻量度”是配置心智与仪式感的定性判断，不是二进制体积或内存。

### 2.10 规律总结

1. **YAML 收敛。** TOML、HOCON、自定义 DSL 都没有成为跨工具标准；YAML 1.2 + JSON
   是 CRD、CI、Agent、编辑器共同的最大公约数。Eventboat 只做 YAML 是对的。
2. **数据面用“按角色分段 + 命名引用”。** Vector / OTel / Flume / Eventboat 同构；
   tag 路由（Fluent Bit/Fluentd）适合极简采集但拓扑不可枚举；单容器列表适合
   作业面（Argo/Tekton），不适合异质角色。
3. **边是否一等对象，是表达力的分水岭。** 主流 log/event agent 中少见把
   `when`/`delivery`/`required`/`buffer` 放在边上的实现；Vector 需要额外 transform，
   OTel 需要 connector，Fluent Bit 只能 tag。这是 Eventboat 应该坚持的差异点。
4. **校验从“运行时”前移到“配置期”。** `validate` 已是标配；但**整文档 schema**
   仍是稀缺品（Vector 实验性且未完成，Fluent Bit 没有，OTel 的稳定 schema 是 SDK
   配置而非 Collector 配置）。这是 Eventboat 最值得补的一块。
5. **组合是刚需。** 多文件、includes、anchors/defaults、overlay、import 的本质
   都是“同一份语义、多环境/多团队复用”。Eventboat 目前只有 `--config-dir`。
6. **表达式语言两派。** 代码派（Alloy、VRL、Bloblang）强在转换，弱在静态治理；
   数据派（CEL、OTTL、OTel schema）强在 schema/Agent，弱在复杂映射。Eventboat
   的 CEL + Starlark 是正确折中：谓词用标准 CEL，映射用成熟的 Starlark，不造语言。
7. **测试与可解释性进入工具。** Vector 内联单测、Eventboat `test`/`explain`、
   OTel `validate` 都在把“上线前推演”产品化。Eventboat 在这条线上不落后。
8. **“插件名即键 + lint/test/scaffold”有同行验证。** Redpanda Connect 用同样的
   配置哲学（YAML、插件名即键、Bloblang、`lint`/`test`/`echo`/`create`）做到了
   轻量现代；Eventboat 在此之上多了通用 DAG 与边属性。这说明应补的是工具链，
   不是换语法。

### 2.11 “轻量级 × 现代化”定位

把两个要求拆成可比较的轴：

- **轻量级**：写一条最小管道所需的行数/概念数、是否引入新语言、是否要求 activation 段。
- **现代化**：配置期校验、schema/编辑器、组合与多环境、类型系统、测试/可解释性、
  Agent 可生成性。

| 系统 | 最小管道（示意，不含注释） | 轻量级 | 现代化 | 备注 |
|---|---|---|---|---|
| Fluent Bit | ~5 行 | 很高 | 中（v5 加 anchors/defaults，仍无 schema） | tag/match 隐式拓扑 |
| Filebeat | ~7 行 | 高 | 低（扁平列表、弱校验） | 无 DAG |
| Vector | ~8 行 | 中高 | 高（validate/tests；schema 实验性） | `type` + `inputs` |
| **Eventboat** | **~8 行** | **高** | **高（语义层）/ 中（工程化）** | 边属性、job、explain 领先；schema/overlay 待补 |
| OTel Collector | ~12 行 | 中 | 高（validate、providers、稳定 SDK schema 方向） | activation 段 + connector |
| Alloy | ~8 行 | 中低 | 高（引用/表达式/imports） | 配置即代码 |
| Redpanda Connect | ~7 行 | 高 | 高（lint/test/echo/create） | 单管道树，非通用 DAG |
| Logstash | ~6 行 | 低 | 低 | JVM + 条件 DSL |
| LoongCollector | ~8 行 JSON | 中（JSON 冗长） | 中高（插件/远程管理） | `Type` 包装 |

最小管道的行数其实不是 Eventboat 的短板：`apiVersion/kind/metadata` 三行换来了
CRD 血统和资源身份，且省掉了 OTel 的 `service.pipelines` activation 段。真正拉长
配置的是“有语义的边”（条件、投递、批），这些正是竞品要用额外 transform/connector
才能表达的东西。因此“轻量级”应理解为**概念少、默认值合理、空白页成本低**，而不是
行数绝对最少；`eventboat init` 配方可以进一步降低空白页成本。

---

## 3. Gap 分析：Eventboat 与最佳实践

| 能力 | Eventboat 现状 | 最佳实践 | 差距 |
|---|---|---|---|
| 整文档 Schema | 只有单插件 schema（`plugin schema`） | OTel 稳定 JSON Schema；Vector 实验性 sink schema | **高** |
| 多环境组合 | `--config-dir`；overlay 未实现 | OTel 多 `--config` 合并；Fluent Bit includes/anchors；Alloy imports | **高** |
| 字面量类型一致性 | env 会 retag，constants 永远字符串 | OTel `${env:VAR:-default}`；Alloy 类型化表达式 | **中高**（可验证的不一致） |
| 边语法 | 多上游带属性只能 list-of-single-key-map | Vector `inputs` 列表；YAML 直觉是多键 map | 中低 |
| 有效配置视图 | 无 | OTel `--set` + 合并结果；Alloy 引用解析 | 中 |
| 弃用/迁移 | 一次性 `cfg_from_renamed` | 版本化 schema + deprecation warning | 中 |
| 密钥 | 仅 `${VAR}` | OTel config provider；Vector secrets（实验性） | 中 |
| 诊断路径 | file/line + code | JSON Pointer / LSP range | 低 |
| 内联测试 | 独立 `eventboat test` 合约测试（注入节点、在 sink 捕获、可断言 DLQ） | Vector `[[tests]]` / Benthos `target_processors` | 合约级更强；单元级较弱（capture 只能落在 sink，不能直接截取 transform 输出） |
| 拓扑可视化 | `explain --topology` mermaid + ASCII | 少见 | **领先** |
| 作业语义 | pipeline 级 `run` | dagu 一类作业系统 | **领先** |

结论：**没有一项差距需要改拓扑模型。** 差距集中在配置的“外围工程”：schema、
组合、类型、可观测性、生命周期。第 9 节的二轮复盘补充了运行时生命周期、信任
边界、多租户三类缺口——它们不属于语法，但决定配置能否安全地交给 Agent 或车队。

---

## 4. 方案选项

### 选项 A：保持范式，补齐工程化（推荐）

保留三段式 + `depends_on` + 插件名即键，做六项向后兼容的增量：

1. 生成并发布**整文档 JSON Schema**；
2. 实现 **base + overlay**；
3. **类型一致的字面量替换**（constants 保留类型，env 支持默认值）；
4. **替换转义**（`$$` 或 `${literal:...}`，让 script/正则能写字面 `${...}`）；
5. **边语法收敛**（多键 `depends_on` map）；
6. **有效配置视图 + `init` 配方**。

代价：中等实现量（schema 生成器、overlay 合并器、替换器改造、CLI）。
收益：编辑器/Agent/CI 的闭环，多环境可 diff，类型不再“看字段运气”。
风险：低；不触碰引擎语义。第 9 节补入的运行时生命周期（config hash/rollback）
与信任边界（执行型插件 allowlist）作为随后的 P1，同样不改变范式。

### 选项 B：引入 Alloy 式表达式 / 组件引用

把配置改成 `blocks + expressions + exports`，用引用代替 `depends_on`。

- 优点：复用和派生值最强；配置可编程。
- 缺点：违反“配置即数据”；静态 schema 困难；LLM/Agent 生成容易产生语义错误；
  解析器/求值器是大工程；与 CRD/overlay 的兼容性差。
- **裁决：不做。** 这正是 `redesign-v3.md` §5.1 已经用“配置必须是数据”排除的范式。

### 选项 C：向 OTel Collector 配置靠拢

采用 `receivers/processors/exporters` + `service.pipelines` + connector。

- 优点：生态互操作、OTLP 心智、稳定 schema 方向。
- 缺点：语义不匹配——Eventboat 的边属性、fan-in、per-edge delivery、job 模式
  在 OTel 模型里没有对应物；`service.pipelines` 的“声明 + 激活”两段式更啰嗦；
  connector 会把简单路由变成额外拓扑。
- **裁决：不做。** 可以保留 OTLP 作为传输协议，但配置模型不跟。

### 选项 D：增加“线性配方”语法

为最常见的 `file → transform → sink` 提供更短的写法（如 `pipeline: [file, fields, victorialogs]`）。

- 优点：极简采集更短。
- 缺点：引入第二套心智；边属性无处安放；与“显式边”原则冲突；verify/explain
  要维护两条路径。仓库此前已明确否决隐式链式写法。
- **裁决：不做语法；用 `eventboat init --recipe` 生成标准 YAML。** 模板解决
  “空白页成本”，不引入第二套语义。

### 选项对比

| | A 增量 | B 表达式 | C OTel 兼容 | D 线性糖 |
|---|---|---|---|---|
| 保留“配置即数据” | ✅ | ❌ | ✅ | ✅ |
| 静态 schema 可行 | ✅ | ❌ | ✅（但语义不匹配） | ✅ |
| Agent 可生成 | ✅ | ⚠️ | ⚠️ | ✅ |
| 多环境组合 | ✅ | ✅ | ✅ | ✅ |
| 实现成本 | 中 | 高 | 高 | 低 |
| 是否触碰引擎 | 否 | 是 | 是 | 否 |
| 结论 | **推荐** | 否 | 否 | 否（改用模板） |

---

## 5. 建议的 v1.1 设计

以下全部是**加法或“把报错变可用”**，不破坏现有配置。

### 5.1 P0-1：整文档 JSON Schema

**问题。** 现在只有 `eventboat plugin schema` 的单插件 schema；编辑器/Agent 拿到
一份管道文档，无法知道顶层段、框架字段、`depends_on` 形态、`when` 语言等约束。

**设计。**

- 新增 `eventboat schema`：默认输出整文档 JSON Schema 骨架（插件块为 `true`，
  只校验“恰好一个已知插件键”）；`--out FILE` 写文件；`--with-plugins` 内联当前
  二进制的插件 schema（`$defs` + `$ref`）。骨架本身必须是合法 schema，不留悬空
  引用。
- Schema 由 `internal/schema`（框架词汇）+ registry 的插件 schema 生成，
  **不新增第二份手写清单**。
- 结构：

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://raw.githubusercontent.com/riverpondlabs/eventboat/main/schemas/pipeline.schema.json",
  "type": "object",
  "required": ["apiVersion", "kind", "metadata", "sources", "sinks"],
  "properties": {
    "apiVersion": { "const": "eventboat/v1" },
    "kind": { "const": "Pipeline" },
    "sources": { "$ref": "#/$defs/sources" },
    "transforms": { "$ref": "#/$defs/transforms" },
    "sinks": { "$ref": "#/$defs/sinks" }
  },
  "$defs": {
    "sources": {
      "type": "object",
      "additionalProperties": {
        "allOf": [
          { "$ref": "#/$defs/sourceFramework" },
          { "oneOf": [
            { "required": ["file"], "properties": { "file": { "$ref": "#/$defs/plugin_file_source" } } },
            { "required": ["kafka"], "properties": { "kafka": { "$ref": "#/$defs/plugin_kafka_source" } } }
          ] }
        ]
      }
    }
  }
}
```

- JSON Schema 对“恰好一个插件键”的表达用 `oneOf` + `unevaluatedProperties: false`
  （draft 2020-12）；生成器负责把 `internal/schema` 的每段白名单和每个插件 schema
  组合进去。外部 `grpc:` 节点没有静态 manifest 时，插件块用
  `additionalProperties: true`，由 `verify` 的 manifest 校验兜底（schema 不是
  唯一真相，verify 仍是）。
- 文档头写 `# yaml-language-server: $schema=<schema 的发布 URL>`
  （或 `$schema` 键），编辑器零配置获得补全/悬停/校验。
- 发布到 SchemaStore；`verify` 的诊断同时带 `path`（JSON Pointer），与 schema
  错误一一对应。
- LSP 改用整文档 schema 做上下文补全，替代现在“插件 schema 是扁平对象”的限制
  （`internal/lsp/schema.go:19` 已注明这个限制）。

**验收。** `examples/` 全部通过 `eventboat schema` + `ajv`（或 `check-jsonschema`）
校验；`plugin schema` 输出与整文档 schema 的 `$defs` 一致（golden test）；
未知框架字段、多插件键、错误 `depends_on` 形态在编辑器里就能看到。

### 5.2 P0-2：base + overlay 组合

**问题。** 设计文档承诺 overlay，CLI 未实现；多环境只能复制文件或堆 `${ENV}`。

**设计。**

```bash
eventboat verify base.yaml overlays/prod.yaml
# 等价：eventboat verify --config base.yaml --overlay overlays/prod.yaml
eventboat config merge base.yaml overlays/prod.yaml   # 打印合并结果，供 review/diff
```

- 合并语义固定为：map 深合并；标量替换；**list 整体替换**（不隐式 append，
  避免“删不掉”）；用 `<<remove>>` 标记删除键，不把 `null` 当作删除（保持 YAML
  原义，`null` 就是一个值）。
- 替换（`${VAR}` / `${constants.x}`）在**合并之后**执行一次；合并结果作为一个整体
  走 verify，不存在“未验证的中间态”。
- 诊断保留来源文件与行号（合并时记录 origin），而不是只指向 base。
- `--config-dir` 继续负责“多管道”；overlay 只作用于单条管道，二者不混用。
- 不做 `include:`：跨文件 include 会让行号、管道身份和 LSP 单文档模型复杂化；
  overlay + config-dir 已覆盖多环境/多管道。Fluent Bit/Alloy 的 includes/imports
  是它们的取舍，不是必须。

**验收。** base/prod 两个文件合并后与手写 prod 完整文件语义一致；`config merge`
输出可 diff；overlay 删除键、替换 list、深合并 map 各有测试；错误行号指向
overlay 文件。

### 5.3 P0-3：类型一致的字面量替换与转义

**问题。** 已验证：`${constants.batch_size}` 在 `batch.size` 报错，而
`${EB_BATCH}` 通过。原因是 env 替换在 YAML 节点上 `retagScalar`，constants 替换
在解码后的 `map[string]any` 上 `fmt.Sprintf("%v")`。

**设计。**

- 规则：**整个标量恰好是一个引用**时，保留被引用值的类型；引用嵌在文本中时，
  仍按字符串插值。
  - `size: "${constants.batch_size}"` → `int`
  - `enabled: "${constants.tls}"` → `bool`
  - `tags: "${constants.default_tags}"` → `[]string`
  - `url: "https://${constants.host}/ingest"` → `string`
- constants 的类型来自 YAML 解码（int/float/bool/string/list/map），不做“看起来像
  数字就转”的猜测；`"1.2"` 仍是字符串。这样既修复数值字段，又不破坏版本号一类值。
- env 变量本质是字符串，保留现有 retag 行为；新增 bash 风格默认值
  `${VAR:-fallback}`（OTel 同款），与 `${?VAR}` 并存（`?` 表示未设置时删键，
  `:-` 表示未设置时用默认值）。
- `${parameters.x}` 在 job 管道里仍由 jobs runner 按声明类型解析；若能做到
  “整个标量”同样保留类型，则与 constants 规则一致。
- **转义（二轮复盘 G1）。** 当前没有写法可以保留字面 `${...}`：`$${VAR}` 仍会被
  替换（留下前导 `$`），`${?VAR}` 未设置时还会删键。新增 `$$` → 字面 `$`
  （OTel 同款），或 `${literal:...}`；两者选一即可。默认仍对**所有字符串标量**
  替换（含 `script:` 正文），不引入按字段的 scope 例外，避免“同一语法两套规则”；
  `script` 里要写字面量时用转义。

**验收。** 数值/布尔/list 三类常量在插件 schema 为对应类型时通过；嵌入文本仍是
字符串；未声明 constant 仍报 `cfg_constant_unknown`；env 默认值有测试；现有
`${?VAR}` 语义不变；`script: 'x = "$${NOT_SET}"'` 原样得到 `${NOT_SET}` 且
verify 通过。

### 5.4 P0-4：边语法收敛

**问题。** 多上游带属性只能写 list-of-single-key-map；顶层多键 map 被拒。

**设计。**

```yaml
# 现在只能这样
depends_on:
  - enrich: { when: 'meta.region == "eu"' }
  - audit:  { when: 'payload.kind == "order"' }

# 增加（推荐写法）
depends_on:
  enrich: { when: 'meta.region == "eu"' }
  audit:  { when: 'payload.kind == "order"' }

# 无属性上游
depends_on: { enrich: null, audit: {} }
```

- `parseDependsOn` 接受多键 map，每个键一条边；值可以是 `null`/`{}`/属性 map。
- 保留 list、单键 map、单字符串三种现有形态；这是纯加法。
- 重复上游名在 YAML 解析阶段就会丢失，无法在 map 内检测；文档注明“一个上游只写
  一次”，verify 对 list 形态的重复边仍可诊断。
- 不改变 `when`/`route` 互斥、`edge_defaults` 禁止 `when`/`route` 等规则。

**验收。** 多键 map 与等价 list 形态产生相同的 IR/explain 拓扑；`null`/`{}` 等价；
现有配置测试不变。

### 5.5 P0-5：有效配置视图 + 初始化配方

**有效配置。** `eventboat config show --effective`（或 `verify --effective`）输出
合并 overlay、展开 constants、物化默认值、解析 codec 引用后的文档；`--format
yaml|json`，`--redact` 隐藏含 `token`/`password` 的字段。它回答“为什么生效值是 X”，
也是 Agent 调试配置的最短路径。实现上复用 `Pipeline` 的 typed 结构 + 默认值，
不需要新引擎。

**初始化配方。** `eventboat init --recipe file-victorialogs --name collector`
生成最小可用管道（file 源 + fields/script + victorialogs sink + batch 建议），
注释里给出 `verify` / `test` 下一步。配方是模板，不是新语法；与 `--recipe
kafka-to-file`、`--recipe http-fanin` 并列。这样“轻量”场景的空白页成本接近
Fluent Bit，而语义仍是标准三段式。

**可选的 `fmt`。** YAML 规范化输出（键序、缩进、行宽）能减少 diff 噪音；如果
实现成本高，可先只做 `config show --effective`，不做 `fmt`。

### 5.6 P1：密钥、诊断路径、弃用迁移

- **密钥引用。** `${secret:file:/run/secrets/victorialogs_token}` 与
  `${secret:env:NAME}`；默认只读、不执行命令；`config show` 默认脱敏；`verify`
  检查文件存在但**不读取内容到诊断**。不引入 KMS SDK，保持轻量。
- **诊断路径。** `Diagnostic` 增加 `path`（JSON Pointer，如
  `/sinks/victorialogs/batch/size`），LSP 映射为 range，Agent 直接定位。
- **弃用/迁移。** 增加 `cfg_deprecated`（warning，带 `since`/`replacement`）；
  `eventboat migrate --write` 按版本重写已知旧字段。`apiVersion` 已有，缺的是
  迁移表；不要等到 v2 再补。
- **默认发现。** `EVENTBOAT_CONFIG` / `./pipeline.yaml` / `/etc/eventboat/pipeline.yaml`
  的搜索顺序，减少容器里到处写 `--config`。

### 5.7 P2：K8s CRD、远程配置

- 用同一份整文档 schema 生成 CRD（`kind: Pipeline` 已经是 CRD 形状），
  `kubectl apply` 与文件运行共用 verify。
- OpAMP / 远程配置：Fluent Bit v5 的 `extensions.opamp`、OTel 的 OpAMP 说明这是
  趋势；但 Eventboat 已有 Admin/MCP 的运行时面，P2 再评估，不要现在引入。

### 5.8 兼容性与验收

- **兼容性**：P0-1/2/5 纯加法；P0-3 把现在的错误变成可用（无配置依赖错误行为）；
  P0-4 把现在的错误变成可用。唯一的行为变化是 `$${VAR}`：现在会被替换并留下
  前导 `$`，转义落地后变成字面 `${VAR}`；需在 changelog 标注，并在 verify 对含
  `$${` 的配置给迁移提示。无需 `apiVersion: v2`。
- **不变量**：引擎、spool、commit、checkpoint、投递语义零改动；`go test ./...`
  全绿；`examples/` 与 golden schema 更新；`docs/developer/04-config-pipeline.md`
  与 `redesign-v3.md` §5.5 同步（overlay 从“设计”改为“已实现”或明确标注）。
- **新增测试**：schema 生成 golden、schema 对 examples 的校验、overlay 合并/删除/
  替换、typed constants（int/bool/list）、env 默认值、替换转义（字面 `${...}`）、
  多键 `depends_on`、effective config、deprecation warning。

### 5.9 实施顺序（建议）

| 阶段 | 内容 | 依赖 | 完成标志 |
|---|---|---|---|
| **S0 语义修正** | typed constants、`${VAR:-default}`、多键 `depends_on`、`null` 属性、**替换转义（G1）** | 无 | 每项有回归测试；现有配置行为不变；字面 `${...}` 可写 |
| **S1 Schema** | `eventboat schema`、`$defs`/`oneOf`、LSP 切换、**嵌套字段补全（G10）**、examples 校验 | 可与 S0 并行 | `eventboat schema` 输出可被 ajv/check-jsonschema 校验；编辑器能补全整文档含嵌套字段 |
| **S2 组合** | overlay 合并器、`config merge`、origin 诊断 | S0 | `verify base + prod` 与手写 prod 等价；错误指向 overlay 行号 |
| **S3 DX** | `config show --effective`、`init --recipe`、`cfg_deprecated` | S1/S2 | 有效配置可 diff；配方生成后可直接 verify |
| **S4 生命周期** | secrets、`migrate`、默认发现、JSON Pointer（G11）、**reload hash/rollback/removal（G2）**、**信任策略（G3）**、**时区（G6）** | S1/S3 | 密钥不落盘；旧字段可迁移；Agent 能按 path 定位；reload 可回滚且状态可见 |
| **S5 控制面/车队** | CRD 生成、OpAMP 评估、**labels/namespace（G4）**、**插件描述/文档生成（G5）** | S1/S4 | CRD 与 schema 同源；远程配置不影响单机路径 |
| **S6 深度评估** | retry/DLQ 深度（G7）、config diff/漂移（G8）、schema examples（G9） | S3/S5 | 每项有决策记录；不做则明确写入“不做清单” |

S0 先做：它修复的是**已核实的不一致**（constants 类型、边语法、替换转义），成本小、
无依赖。S1 与 S0 可以并行；S2 依赖 S0 的替换语义稳定；S3/S4 是“配置作为数据”的
闭环；S5 是部署层，不应阻塞前四项；S6 是“值得评估但不阻塞”的深度项，按用户场景
（单机 vs 车队）决定是否进入版本。

---

## 6. 不建议做的事

| 不做 | 原因 |
|---|---|
| Alloy 式表达式/组件引用 | 违反“配置即数据”；schema、Agent、CRD 都变难；解析/求值是大工程 |
| 兼容 OTel Collector 配置 | `service.pipelines` + connector 与 Eventboat 的边属性/作业语义不匹配；会引入两套心智 |
| TOML / HOCON / JSON5 | YAML 1.2 + JSON 已覆盖 CRD、CI、编辑器；多格式是双维护 |
| tag 路由（Fluent Bit 式） | 拓扑不可静态枚举，per-edge 属性无处安放 |
| 隐式链式 / 自动连线 | 两种写法 = 两种语义；explain/verify 要维护两条路径 |
| `type` + `config` 双层包装 | 插件名即键已经消灭了它；回退是净损失 |
| 第二份手写 schema | 必须从 `internal/schema` + 插件结构体生成，否则必然漂移 |
| 在配置值里写程序 | CEL（谓词）+ Starlark（映射）已经够；再引入一门语言只会扩大沙箱面 |

---

## 7. 开放问题

1. **整文档 schema 的“恰好一个插件键”**：JSON Schema 的 `oneOf` +
   `unevaluatedProperties` 能表达，但生成器要保证与 `internal/schema` 同步；
   外部 gRPC 插件只能宽松处理，verify 仍是最终裁决。
2. **overlay 的 list 语义**：整体替换最简单、最可预测；如果用户需要 append，
   用 `<<append>>` 显式标记，不做隐式合并。
3. **跨文件 anchors**：YAML anchors 只在单文件内解析；overlay 合并发生在解析后，
   因此 anchors 不跨文件。Fluent Bit v5 支持跨 include 的 anchors，Eventboat
   不做 include，需在文档里明确。
4. **constants 的类型保留**：`"1.2"` 仍是字符串，避免版本号被转成 float；
   数值/布尔/list 才保留类型。需要一条 golden 测试钉住。
5. **`config show --effective` 的脱敏边界**：按字段名（token/password/secret/key）
   还是按插件 schema 的 `writeOnly`？建议两者结合，默认按字段名。
6. **是否提供 `fmt`**：YAML 规范化的收益是 diff 噪音，成本是格式化器要理解
   注释/anchors；可以先不做。

---

## 8. 结论（一句话）

**Eventboat 的配置范式已经是对的；它缺的不是“更聪明的语法”，而是把配置当作
可组合、可校验、可解释的数据来交付的六件工程化工作。** 先做整文档 schema 和
overlay，再做类型一致性、替换转义与边语法收敛，最后补有效配置视图、密钥和迁移；
如果配置要由 Agent 生成或进入多租户车队，运行时生命周期与信任边界要从 P1 提前，
不能只做“语法层现代化”。不要为了“现代化”引入表达式语言或 OTel 配置兼容。

---

## 9. 二轮复盘：修正与补充

二轮审查把“文档 vs 代码 vs 竞品”逐条对了一遍。**核心结论不变**（留在流派 1），
但有 6 处表述需要修正，另有 12 个此前遗漏的能力缺口需要纳入路线图。

### 9.1 事实/表述修正

1. **“只有 Eventboat 把边做成属性容器”过强。** NiFi 的 connection、Flume 的
   channel selector、Knative 的 Trigger filter 也有边级配置；准确说法是
   “主流 log/event agent 中少见”。正文已改为弱表述。
2. **`eventboat test` 不是内联单元测试。** 它是合约测试：注入到指定节点、在
   **sink** 捕获、可断言 DLQ；不能直接截取 transform 输出。相对 Vector
   `[[tests]]` / Benthos `target_processors`，是“合约级更强、单元级较弱”。
   正文对比表已改。
3. **`run.schedule` 实际支持 `CRON_TZ=` 与 `@every`/`@midnight`。** 底层
   `robfig/cron` 的 `ParseStandard` 带 Descriptor 选项，并解析 `TZ=`/`CRON_TZ=`
   前缀；未设置时用进程 `time.Local`。文档只写“5 字段 cron”不完整。建议加
   `run.timezone`（IANA，默认 UTC），或明确要求 `CRON_TZ=` 前缀并校验。
4. **YAML anchors/merge keys 可用，但与 `constants` 的交互有坑。** 验证过
   `<<: *anchor` 能通过；但把 anchor 定义放在 `constants:` 下会触发
   `lint_constant_unused`（该段只用于 `${constants.x}` 引用）。建议文档给出
   “anchor 定义放在首次使用处”的写法，或让 lint 识别 anchor-only 条目。
5. **“CRD 形状”不等于“可直接多租户 CRD”。** `metadata` 只允许 `name`
   （`internal/schema/schema.go`），没有 labels/annotations/namespace；store 路径
   按 name 扁平化。称“CRD 形状”可以，称“多租户 CRD”不行。
6. **Grafana Agent EOL 2025-11-01 已核实；Fluent Bit classic 官方措辞是
   “phasing out”但没有日期；OTel 稳定 schema 是 SDK 配置而非 Collector 配置。**
   这三条原表述保留，但不能把“phasing out”写成“已废弃”。

### 9.2 此前遗漏的能力缺口

**G1. 替换没有转义，而且会进入 script / 正则 / 命令。**
验证：`script: payload.template = "${NOT_SET}"` 直接报 `cfg_env_unset`；
`$${NOT_SET}` 也不能转义（仍报错）。这意味着用户无法在 Starlark、正则或 gRPC
命令里写字面 `${...}`；`${?VAR}` 未设置时会把整个键丢掉（嵌入字符串时替换为空），
在 script 里同样有意外。建议：
- `$$` → 字面 `$`（OTel 同款），或 `${literal:...}`；
- 明确替换作用域：`script:` 正文、`wasm` 模块路径、正则是否参与；
- 在文档里给出“要写字面量怎么办”。这是 P0 级正确性问题（成本 XS）。

**G2. 运行时配置生命周期没有进入模型。**
已有能力（此前文档没写）：SIGHUP `reloadDir` 只部署新增/变更文件；`Deploy` =
verify + 旧实例 drain/shutdown + 新实例启动；一个坏文件不阻塞其他文件；移除
**不** reconcile（掉出目录的管道会留到重启）。缺：
- `PipelineStatus` 没有 `config_hash`、`generation`、`deployed_at`、
  `last_reload_error`；
- 没有 rollback（保留上一版并回切）；
- 没有移除 reconcile；
- 没有多管道原子部署/全有或全无。
建议 P1：状态暴露 config hash/generation；`config diff --deployed`；`deploy
--rollback`；reload 的移除策略显式化（默认保留，opt-in prune）。

**G3. 信任边界没有在配置层表达。**
`grpc.command` 是任意 argv，`hooks` 可写文件/发 HTTP，`wasm` 有
`max_memory_pages`/`allow`，但 Runtime 没有“允许执行什么”的策略。Admin/MCP 的
token 是唯一边界；一旦允许 Agent 或多租户提交配置，等价于允许执行代码。建议 P1：
- Runtime 增加 `plugins.allow_exec`、`plugins.allowed_paths`；
- wasm 默认资源上限显式化；
- 文档明确“pipeline config is trusted”；
- `config show --effective` 标注执行型节点（`grpc`/`wasm`/`hooks`）。

**G4. 多租户/多管道标签缺位。**
`metadata` 只有 `name`；`--config-dir` 只扫顶层文件（`reloadDir` 跳过目录）；store
按 name 扁平化。没有 labels/annotations/namespace，无法做租户隔离、选择器、
批量运维。建议 P2：`metadata.labels`（string map）+ 可选 `namespace`；
`--config-dir` 支持递归/租户子目录；store key 加 namespace 前缀（需要迁移）。
这是 CRD/车队的前置，不是单机必需。

**G5. 插件描述/参考文档没有同源生成。**
`plugin schema` 有字段 `desc`，但 `plugin catalog` 的 `SourceMeta` 没有插件级
description；参考文档仍是手写。Agent 能拿到 schema，但拿不到“这个插件是干什么的”
稳定摘要。建议 P2：注册时增加 `description`/`examples`；catalog 输出；
sitegen 从 schema + catalog 生成参考页；`eventboat plugin docs`。

**G6. 调度时区未建模。** 见 9.1-3。建议 `run.timezone`（IANA，默认 UTC），
verify 校验时区存在；作业历史记录时区；保留 `CRON_TZ=` 作为兼容写法。P1。

**G7. 边级投递 / DLQ 的深度不够。**
`delivery` 只有 `retries` / `backoff` / `timeout_ms`，没有 max interval、jitter、
按错误类重试；`dlq` 只有 pipeline 级 `retention`，不能把死信路由到独立 sink。
这不是语法问题，但会影响“现代投递策略”的竞争力。建议 P2 评估：
`delivery.max_interval_ms`、`jitter`、`retry_on`（HTTP 状态/错误类）；
`dlq.sink`（可选，默认仍是引擎内 DLQ）。不要为了对标 Kafka Connect 把 DLQ
变成每 sink 一套；保持引擎级默认，按需扩展。

**G8. 配置漂移/审计。**
部署副本在 `<dataDir>/pipelines/<name>.yaml`；源目录与部署副本可能漂移；没有
`config diff --deployed` 或 `deploy --dry-run --json` 的语义 diff。建议 P2：
`eventboat config diff <source> --deployed`；`deploy --dry-run --json` 输出
拓扑/边差异。

**G9. Schema 没有 `examples`。**
Agent 只能从字段类型猜示例；`eventboat init` 配方是 P0，但配方应被 schema 校验
并纳入 examples gate。建议 P2：schema tag 增加 `examples=`；插件注册提供 1 个
最小示例；`init` 配方从 examples 生成。

**G10. LSP 的结构化补全仍受限。**
`internal/lsp/schema.go:19` 明确“builtin plugin schemas are flat objects — nested
plugin configuration is not offered structurally”。整文档 schema 能解决顶层/插件键，
但嵌套字段补全仍要递归遍历 schema。建议并入 S1（P0/P1），不要只做顶层。

**G11. 诊断的机器可读性不足。**
只有 `code/file/line/message/hint`，没有 JSON Pointer、column、related
locations；部分 lint 的诊断行号是 `0`（如 `lint_constant_unused` 指向
`constants.base` 时）。Agent 需要 path，IDE 需要 range。建议 P1：
`Diagnostic.Path` + `Column` + `Related`；lint 定位到具体键；LSP 映射 range；
`verify --json` 输出。

**G12. 新能力的示例/负例覆盖。**
`examples/` 有 gate，但 schema/recipes/overlay 的新能力需要 examples 覆盖，
否则文档会先于代码漂移。建议每个 P0 能力至少一个 example + 一个 negative test，
纳入现有 examples gate。

### 9.3 修正后的优先级

| 优先级 | 项目 | 变化 |
|---|---|---|
| **P0** | 整文档 Schema（含**嵌套补全 G10**）、base + overlay、类型一致替换（常量类型 + env 默认值）、**替换转义（G1）**、多键 `depends_on`、有效配置 + `init` 配方 | 新增 G1；Schema 范围扩大 |
| **P1** | 诊断 path/column（G11）、reload hash/rollback/removal（G2）、密钥、**信任策略（G3）**、**时区（G6）**、弃用/迁移 | 新增 G2/G3/G6 |
| **P2** | labels/namespace（G4）、插件描述/文档生成（G5）、retry/DLQ 深度（G7）、config diff/漂移（G8）、schema examples（G9）、CRD/OpAMP | 新增 G4/G5/G7/G8/G9 |

G12 是流程要求而非功能项：每个 P0 能力至少附一个 example 和一个 negative test，
随对应阶段一起验收。六项 P0 的文件级拆分、提交顺序与待拍板决策见
[v1.1 P0 实施计划](2026-12-10-config-model-v1.1-p0-plan.md)；P1/P2 每一项的提交
或不做裁决见 [P1/P2 状态与决策](2026-12-10-config-model-p1-p2-status.md)。

### 9.4 对结论的影响

- **核心结论不变**：留在流派 1，不换拓扑。
- 新增缺口大多属于**运行时、信任、多租户**，不是拓扑语法；这反而加强了
  “差距在工程化，不在范式”的判断。
- 如果 Eventboat 的近期目标是**单机/单租户日志采集**，G2/G3/G4 都可以后移
  （G4 本来就在 P2）；如果目标是 **Agent 生成配置 + 车队/多租户**，G3（信任边界）
  和 G2（生命周期）必须提前，否则“配置即数据”会变成“任意代码执行 + 无法回滚”。
- P0 从五项变成六项（加 G1），Schema 的范围从“顶层+插件键”扩大到“嵌套字段”。

---

## 附录 A：配置流派地图

前面的产品对比容易被“哪个更好”带着走；先按**拓扑流派**分类，再看每个产品的
值层和组合层，判断会稳得多。

### A.1 五种拓扑流派

| 流派 | 核心机制 | 代表 | 优点 | 代价 |
|---|---|---|---|---|
| **1. 角色分段图** | 按角色分段（source/transform/sink 或 receiver/processor/exporter），组件命名，用引用连边 | Vector、OTel Collector、Flume、Eventboat | 拓扑可静态枚举；异质角色清晰；可做 schema/verify/explain | 有仪式感；边属性常缺席；OTel 还需 activation 段 |
| **2. 标签/模式路由** | 记录带 tag，filter/output 用 glob/regex 匹配；拓扑藏在 match 里 | Fluentd、Fluent Bit | 极低仪式感；动态 fan-out；顺序即管道 | 拓扑不可枚举；match 顺序是坑；per-edge 投递难表达 |
| **3. 单管道/处理器链** | 一个 input → 有序 processors → output（树/switch） | Benthos/Redpanda Connect、Logstash、Filebeat、Telegraf | 心智简单；线性 ETL 最短路径 | 分支/汇合要嵌套 switch/condition；不是通用 DAG |
| **4. 代码化配置** | 配置是程序：blocks + expressions + references + imports | Alloy/River、HCL/Terraform、Jsonnet/Dhall/CUE、Temporal/Inngest | 复用、抽象、派生值最强 | 不是数据；schema/Agent/CRD 难；调试和治理成本高 |
| **5. 资源 + 控制面** | 配置是 CRD/resource 或由控制面下发（不是语法流派，是生命周期流派） | Knative、OTel Operator、Alloy CR、LoongCollector/SLS、OpAMP | GitOps、多租户、动态下发、车队管理 | 需要 K8s/控制面；底层仍是上面某一种语法 |

> 作业 DAG（Argo Workflows、Tekton、GitHub Actions、dagu）是**另一个平面**：
> 任务是同质执行单元，边用 `dependencies` / `needs` / `runAfter` 表达。它适合
> “何时跑、跑哪些步骤”，不适合“异质数据角色 + per-edge 投递”。Eventboat 的
> `run` 段吸收了它的作业语义，但拓扑仍是数据面流派 1。

流派 1 内部还有三种连线变体，值得区分：

- **下游声明上游**：Vector `inputs`、Eventboat `depends_on`、Argo `dependencies`。
  消费方掌握入边，天然适合 fan-in 和 per-edge 属性。
- **pipeline 激活列表**：OTel `service.pipelines` 列 receivers/processors/exporters。
  声明与激活分离，显式但啰嗦；connector 用来跨 pipeline 连图。
- **上游声明下游 / 模式匹配**：Fluentd/Fluent Bit 的 `match`，本质属于流派 2。

### A.2 三条正交轴

拓扑只是第一轴；同一个拓扑可以配不同的值层和组合层。

**轴 1：拓扑显式度** — 隐式 tag → 线性链 → 显式图 → 代码图。

**轴 2：值层**（配置值里能写什么）：

| 值层 | 特征 | 代表 |
|---|---|---|
| 纯数据 + 插值 | 只有标量/映射/列表，`${VAR}` 字符串替换 | Filebeat、Fluent Bit、Eventboat 的框架层 |
| 内嵌表达式 DSL | 谓词/映射是宿主语言里的小语言，但拓扑仍是数据 | Vector VRL、Benthos Bloblang、OTel OTTL、Eventboat CEL + Starlark、Logstash 条件 |
| 完整配置语言 | 整个文档是程序，可定义变量/函数/导入 | Alloy/River、HCL、Jsonnet/Dhall/CUE |

**轴 3：组合层**（多环境/多文件怎么组织）：

| 组合层 | 代表 |
|---|---|
| 单文件 | Filebeat 基础用法、Eventboat 单管道 |
| includes / 多文件拼接 | Fluent Bit `includes`、Vector 多 `--config`、Alloy `import.*` |
| 深合并 / overlay | OTel 多 `--config` 合并、Kustomize、Eventboat 设计中的 overlay |
| 控制面下发 / 远程配置 | OpAMP、Grafana Fleet、SLS、K8s Operator |

### A.3 产品落点

| 拓扑 \ 值层 | 纯数据 + 插值 | 内嵌 DSL | 完整语言 |
|---|---|---|---|
| 隐式 tag | **Fluent Bit** | Fluentd（Ruby 嵌入） | — |
| 线性/单管道 | **Filebeat** | **Benthos/Redpanda Connect**（Bloblang）、Logstash（条件） | — |
| 显式图 | **OTel Collector**（框架层） | **Vector**（VRL）、**OTel**（OTTL）、**Eventboat**（CEL/Starlark） | **Alloy**（River/HCL） |
| 资源 + 控制面 | Knative/OTel Operator 的 CRD | — | — |

注意这张表是“主落点”，不是互斥标签：Vector 的框架是数据，VRL 是内嵌 DSL；
Eventboat 的框架是数据，CEL/Starlark 只出现在谓词和 transform 里，**没有把整个
文档变成程序**——这正是它和 Alloy 的分界线。

### A.4 Eventboat 的位置

- **拓扑**：流派 1，连线变体是“下游声明上游”，并且是少数把**边做成属性容器**的
  实现（`when` / `route` / `delivery` / `required` / `buffer`）。
- **值层**：纯数据框架 + 内嵌 CEL（谓词）/ Starlark（映射）；不引入完整配置语言。
- **组合层**：单文件 + `--config-dir`；overlay 已设计未实现。
- **生命周期**：文件/CRD 形状的资源（`apiVersion` / `kind` / `metadata`），
  控制面能力由 Admin/MCP 提供，尚未做 OpAMP。

一句话：**Eventboat 是“角色分段图 + 下游声明上游 + 边属性 + 局部表达式”的混合体，
不是代码化配置，也不是 tag 路由。**

### A.5 下判断前建议先回答的五个问题

1. 拓扑是否必须**静态可枚举**？（verify/explain/GitOps/审计）
2. 是否需要 **per-edge 语义**（条件、投递、重试、缓冲、required）？
3. 配置主要由**人**写，还是由 **Agent/控制面**生成？
4. 是否需要**多环境组合**（base + overlay / includes / 远程）？
5. 运行形态是**单二进制**，还是 K8s Operator/车队？

这五个答案基本决定选哪个流派；具体产品的语法差异是第二位的。

### A.6 路线适配：Eventboat 应留在流派 1

把 Eventboat 的硬约束代进五个问题，得到下面的适配表（✅ 满足，⚠️ 部分/需补，
❌ 不满足）：

| 约束 | 为什么对 Eventboat 是硬约束 | 流派 1 图 | 流派 2 tag | 流派 3 单管道 | 流派 4 代码 |
|---|---|---|---|---|---|
| 拓扑静态可枚举 | verify / explain / schema / 审计 / GitOps 都依赖它 | ✅ | ❌ | ⚠️ | ⚠️ |
| per-edge 语义 | `when` / `delivery` / `required` / `buffer` 是核心差异点 | ✅ | ❌ | ❌ | ✅（但靠代码） |
| 异质角色 | source / transform / sink 的插件契约不同 | ✅ | ⚠️ | ⚠️ | ✅ |
| 配置即数据 | Agent 生成、JSON Schema、LSP、CRD 都要求它 | ✅ | ✅ | ✅ | ❌ |
| 轻量单二进制 | 单 Go 进程、低仪式感 | ✅ | ✅ | ✅ | ⚠️ |
| 多环境组合 | base + overlay / config-dir | ⚠️（overlay 待补） | ⚠️ | ⚠️ | ✅ |
| 未来控制面 | CRD / OpAMP / 车队 | ⚠️（CRD 形状，缺 labels/namespace） | ⚠️ | ⚠️ | ⚠️ |

**结论：流派 1，且是“下游声明上游 + 边属性”这个变体。** 理由：

- 只有流派 1 同时满足“静态拓扑 + per-edge 语义 + 配置即数据”三条；流派 2/3
  在 per-edge 上先天缺失，流派 4 在“配置即数据”上先天冲突。
- “下游声明上游”比 OTel 的 `service.pipelines` 激活列表更适合 Eventboat：
  入边属性（条件、投递、缓冲）天然属于消费方；fan-in 不需要额外语法；Agent 生成
  一个节点时只需要知道它的上游。
- 值层应保持“纯数据框架 + 局部 CEL/Starlark”：谓词和映射需要表达力，但整个文档
  不能变成程序，否则 schema/Agent/CRD 全部失守。

**从其他流派只借 UX，不借拓扑：**

- 从流派 3 借 `init` 配方、`config show --effective`（类似 `rpk connect echo`）、
  `lint/test` 的开发者体验；不借“单管道树”形状。
- 从流派 5 借 CRD/OpAMP 作为部署层；不让控制面成为配置语法的前提。
- 从流派 2 借“tag/match 的低仪式感”只用于模板/配方，不引入隐式拓扑。

如果 Eventboat 的定位只是“把日志从 A 搬到 B”，流派 2/3 会更短；但它的差异化
恰恰是 DAG + per-edge 投递 + job 模式。为短几行放弃这些，是把产品拉回红海。
反过来，如果未来要服务“只采集、不分支”的极简场景，正确做法是 `init` 配方 +
默认值，而不是新增第二套拓扑语法。

---

## Sources

- Vector: [configuration](https://vector.dev/docs/reference/configuration/) ·
  [validating](https://vector.dev/docs/administration/validating) ·
  [schema](https://vector.dev/docs/reference/configuration/schema/) ·
  [unit tests](https://vector.dev/docs/reference/configuration/unit-tests/)
- Fluent Bit: [YAML (current)](https://docs.fluentbit.io/manual/administration/configuring-fluent-bit/yaml) ·
  [YAML (v4, classic phasing out)](https://docs.fluentbit.io/manual/4.0/administration/configuring-fluent-bit/yaml) ·
  [pipeline section](https://docs.fluentbit.io/manual/administration/configuring-fluent-bit/yaml/pipeline-section) ·
  [processors](https://docs.fluentbit.io/manual/data-pipeline/processors) ·
  [what's new in v5](https://docs.fluentbit.io/manual/installation/whats-new-in-fluent-bit-v5)
- OpenTelemetry: [Collector configuration](https://opentelemetry.io/docs/collector/configuration/) ·
  [stable declarative configuration (2026-03)](https://opentelemetry.io/blog/2026/stable-declarative-config) ·
  [opentelemetry-configuration](https://github.com/open-telemetry/opentelemetry-configuration)
- Grafana Alloy: [syntax](https://grafana.com/docs/alloy/latest/get-started/syntax/) ·
  [config blocks](https://grafana.com/docs/alloy/latest/reference/config-blocks/)
- Redpanda Connect: [configuration](https://docs.redpanda.com/connect/configuration/about) ·
  [lint](https://docs.redpanda.com/streaming/current/reference/rpk/rpk-connect/rpk-connect-lint) ·
  [unit testing](https://docs.redpanda.com/connect/configuration/unit_testing)
- Elastic: [Filebeat filestream](https://www.elastic.co/docs/reference/beats/filebeat/filebeat-input-filestream) ·
  [Logstash configuration](https://www.elastic.co/guide/en/logstash/current/configuration.html) ·
  [Logstash examples](https://www.elastic.co/guide/en/logstash/current/config-examples.html)
- LoongCollector: [GitHub](https://github.com/alibaba/loongcollector) ·
  [SLS pipeline config](https://www.alibabacloud.com/help/doc-detail/3045529.html)
- Eventboat internal: [`redesign-v3.md` §5](../../redesign-v3.md) ·
  [`docs/developer/04-config-pipeline.md`](../developer/04-config-pipeline.md) ·
  [`internal/schema/schema.go`](../../internal/schema/schema.go) ·
  [`internal/config/sections.go`](../../internal/config/sections.go) ·
  [`internal/config/loader.go`](../../internal/config/loader.go)

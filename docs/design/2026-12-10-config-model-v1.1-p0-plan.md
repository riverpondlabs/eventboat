# v1.1 P0 实施计划

| 状态 Status | 日期 Date | 关联 Links |
|---|---|---|
| Implemented — W0–W3 | 2026-12-10 | [配置模型调研](2026-12-10-config-model-research.md) · [P1/P2 状态与决策](2026-12-10-config-model-p1-p2-status.md) · [Configuration & diagnostics](../developer/04-config-pipeline.md) · [redesign-v3 §5](../../redesign-v3.md) |

本文把调研文档 §9.3 的六项 P0 拆成可执行的工作包：每项给出改动面、步骤、测试、
验收和风险。范围只含 P0；P1/P2（secrets、reload 生命周期、信任边界、时区、
多租户等）不在本计划内，但接口预留。

**进度（2026-12-10）：** W0 语义修正已实现（常量类型、env 默认值与 `$$`
转义、多键 `depends_on`）；W1 整文档 Schema 已实现（生成器、`eventboat
schema` 命令、提交的 `schemas/pipeline.schema.json`、LSP 嵌套补全与 hover）；
W2 base + overlay 已实现（`internal/overlay` 合并引擎、`config merge`、
`verify`/`run`/`explain` 的 `--overlay`、来源感知诊断、jobs 每次运行的
overlay-aware reload）；W3 已实现（`config show` 的作者视图/有效视图与默认
脱敏、`internal/recipes` 的三个 `init` 配方，生成后先 verify 再落盘）。

## 0. 范围与完成定义

**做（六项 P0，W0 拆成三个可独立提交的语义修正）：**

1. 类型一致的字面量替换（constants 保留类型）
2. `${VAR:-default}` 环境变量默认值 + `$$` 转义（同一套扫描器）
3. 多键 `depends_on` map
4. 整文档 JSON Schema（含 LSP 嵌套补全）
5. base + overlay 组合
6. 有效配置视图 + `init` 配方

**不做：** 引擎/ spool / commit / checkpoint / 投递语义改动；`apiVersion: v2`；
Alloy 式表达式；OTel Collector 配置兼容；P1/P2 能力（只留扩展点）。

**完成定义（每一项都适用）：**

- 现有配置行为不变（`$${...}` 与嵌入 list/map 常量两处有意的收紧除外，见
  W0-1/W0-2）；
- `go test ./...` 全绿，受影响包 `-race` 绿，`golangci-lint` 干净；
- `examples/` gate 通过；新能力至少一个 example + 一个 negative test；
- 文档同步：`docs/developer/04-config-pipeline.md`、`docs/README.md`、changelog；
- 诊断仍是 verify-first：schema 不是唯一真相，`verify` 仍是最终裁决。

## 1. 现状与改动面

| 工作包 | 现状 | 主要文件 | 规模 |
|---|---|---|---|
| W0 语义修正 | constants 永远字符串；无 env 默认值；无转义；多键 map 被拒 | `internal/config/loader.go`、`sections.go` | S |
| W1 整文档 Schema | 只有单插件 schema；LSP 只认扁平属性 | 新增 `internal/schema/document.go`、`internal/cli/schema.go`、`internal/lsp/schema.go` | L |
| W2 overlay | 已实现：合并、CLI、来源感知诊断、jobs reload | 新增 `internal/overlay`、`internal/cli/config.go`、`config/loader.go` 行号索引 | L |
| W3 有效配置 + 配方 | 已实现：`config show` + `internal/recipes` + `init` | 新增 `internal/config/effective.go`、`internal/recipes`、`internal/cli/init.go` | M |

## 2. 工作分解

### W0 语义修正（S0）

#### W0-1 常量保留类型

**问题。** `constantsSubstituter.substitute`（`internal/config/loader.go:1349`）
对解码后的 `map[string]any` 做字符串替换，`fmt.Sprintf("%v", cv)` 把 int/bool/list
都变成字符串；`batch.size: "${constants.batch_size}"` 因此报 `cfg_batch_range`。

**目标。** 整个标量恰好是一个 `${constants.x}` 时，返回常量本身的类型；引用嵌在
文本里时仍是字符串插值。

**步骤。**

1. 在 `substitute` 的 string 分支识别“整标量单引用”：
   `strings.TrimSpace(t) == m[0]` 且只匹配一次。
2. 命中时返回 `deepCopyAny(cv)`；未命中时保持 `fmt.Sprint(cv)`。
3. `deepCopyAny` 递归复制 map/slice，避免两个节点共享同一个常量容器后被下游修改。
4. 嵌入文本中的非标量常量（map/list）不再输出 Go 语法 `map[a:1]`，改为
   `cfg_constant_embed_type` 错误，提示“list/map 只能整标量引用”。
5. `${parameters.x}` 保持现状（job runner 运行时解析）；文档注明“整标量类型保留
   暂不适用于 parameters”。

**兼容性。** 嵌入文本里的 list/map 常量此前会输出 Go 语法（`map[a:1]`），几乎
不可用；改成 `cfg_constant_embed_type` 是有意的收紧，changelog 记一条。

**测试。**

- int/bool/list 三类常量进入对应 schema 类型字段通过；
- `"1.2"` 常量仍是字符串（不做“看起来像数字”的猜测）；
- 嵌入文本 `https://${constants.host}/x` 仍是字符串；
- 同一 list 常量被两个节点引用，修改一个不污染另一个；
- 未声明常量仍报 `cfg_constant_unknown`；
- 嵌入 map/list 报 `cfg_constant_embed_type`。

**验收。** `examples/` 中至少一个 pipeline 用数值 constants 控制 `batch.size`。

#### W0-2 环境变量默认值与 `$$` 转义

**问题。** `envPattern` 只认 `${VAR}` / `${?VAR}`；`${VAR:-fallback}` 不生效。
`$${VAR}` 仍会被替换（留下前导 `$`），没有办法写字面 `${...}`。

**目标。**

- `${VAR:-fallback}`：未设置时用 fallback；设置时用环境值；fallback 为空合法。
- `${?VAR}`：未设置时整标量删键、嵌入时替换为空（现有语义不变）。
- `$$` → 字面 `$`；`$${NOT_SET}` 原样得到 `${NOT_SET}`，且不再进入 constants 替换。

**实现要点。**

1. 用哨兵保护转义：在 Pass 1 之前把每个字符串标量的 `$$` 替换为内部哨兵
   （如 `\x00`，YAML 控制字符不会出现在合法输入里）；Pass 3 之后、结构解析之前
   还原为 `$`。这样 `$${constants.x}` 不会被 Pass 3 二次替换。
2. 把 `envPattern` 换成一个小的扫描器（新文件 `internal/config/substitute.go`），
   从左到右识别 `$$`、`${NAME}`、`${?NAME}`、`${NAME:-default}`；不递归展开
   default 文本里的引用。
3. `:-` 只允许普通环境变量；`${constants.x:-...}` / `${parameters.x:-...}` 报
   `cfg_default_scope`（现有 `cfg_scope_unknown` 的同类）。
4. 保留 `retagScalar`：整标量 `${EB_BATCH:-100}` 仍会 retag 成 int。
5. constants 的扫描也走同一个 helper，保证 `$${constants.x}` 不被替换；嵌入
   非标量常量的错误在 W0-1 已定义。

**测试。**

- `batch.size: "${EB_BATCH:-100}"` 未设置时得到 100（int）；设置时用环境值；
- `enabled: "${EB_TLS:-true}"` 得到 bool；
- `${EB_UNSET:-}` 得到空字符串；
- `${?EB_UNSET}` 行为不变（整键删除 / 嵌入为空）；
- `script: 'x = "$${NOT_SET}"'` verify 通过，有效配置里是 `${NOT_SET}`；
- `$${constants.x}` 不被替换；
- 单独的 `$$` → `$`；`$$$` → `$$`（左到右成对消费）。

**兼容性。** 唯一行为变化是 `$${VAR}`：以前替换并留 `$`，以后是字面 `${VAR}`。
在 changelog 标注；`verify` 对含 `$${` 的配置给一次迁移提示（warning，不阻断）。

#### W0-3 多键 `depends_on` map

**问题。** `parseDependsOn`（`internal/config/sections.go:366`）把顶层 map 包成
单元素，随后要求 `len(t) == 1`；`depends_on: {enrich: {...}, audit: {...}}` 报
`cfg_bad_depends_on`。

**目标。**

```yaml
depends_on:
  enrich: { when: 'meta.region == "eu"' }
  audit:  { when: 'payload.kind == "order"' }
  raw:    null      # 无属性上游
```

**步骤。**

1. 顶层 `map[string]any` 直接遍历每个键；每个键产出一条边。
2. 值为 `nil` 或 `{}` 时调用 `parseEdgeAttrs(..., map[string]any{})`；值为 map
   时走现有属性校验；其他类型报错并指出上游名。
3. 顶层 map 的键按字母序排序后遍历（YAML 解码已丢失书写顺序），保证 IR /
   explain 输出稳定；list 形态保持书写顺序。文档写明这条规则。
4. list 元素里的 map 仍要求单键（避免歧义）；错误提示改成“list 元素必须单键，
   多上游请用顶层 map”。
5. `parseEdgeAttrs` 对 nil 属性返回空边（`Edge{From: ...}`）。

**测试。**

- 多键 map 与等价 list 产生相同 IR/explain 拓扑；
- `null` / `{}` / 属性 map 三种值；
- 重复上游（list 形态）仍诊断；
- 空 map `depends_on: {}` 报错；
- 现有单键 map、list、string 三种形态不变。

### W1 整文档 JSON Schema（S1）

**状态（2026-12-10）：已实现。** `internal/schema/document.go` 生成整文档
Schema（`PluginSet` 输入，无 registry 依赖）；`eventboat schema
[--with-plugins] [--out FILE]` 输出骨架或嵌入插件 schema 的完整版本；
`schemas/pipeline.schema.json` 是生成 golden，测试逐字节比对。LSP 启动时构建
同一棵树，`batch.size`、`delivery.retries`、`run.mode` 等嵌套字段已有补全和
hover。验收用 santhosh-tekuri 编译生成物并校验 `examples/*/pipeline.yaml`，
不引入 Node/ajv 依赖。

#### W1-1 Schema 生成器

**架构。** 新增 `internal/schema/document.go`，但**不 import registry**（registry
已经 import schema，会成环）。生成器接收插件 schema 集合：

```go
type PluginSet map[string][]PluginSchema // "sources" -> []{Name, Schema}
func Document(plugins PluginSet, opts Options) ([]byte, error)
```

CLI/LSP 从 `registry.Catalog()` 组装 `PluginSet`。框架词汇仍来自
`internal/schema` 的既有列表，不新增第二份手写清单。

**结构。**

- 顶层：`apiVersion`/`kind` 常量，`metadata`/`constants`/`edge_defaults`/`limits`/
  `telemetry`/`run`/`parameters`/`hooks`/`codecs`/`dlq` + 三段。
- 节点：根 `properties` 含框架字段和每个已知插件键；`allOf` 里
  `if: {required: [grpc]}` 时走 `then`（放宽插件键），否则走 `else`：
  `oneOf` 每个已知插件键 + `additionalProperties: false`。`else` 需要重复声明
  节点 properties——`additionalProperties` 看不到父 schema 的 property 注解。
  严格分支不能放在节点根，否则会拒绝 grpc 节点的未知插件键。
- 插件 schema 放到 `$defs/plugin_<section>_<name>`（去掉内层的 `$schema`，避免
  嵌套方言重置），节点的 `properties.<name>` 用 `$ref` 指向；默认骨架则把
  `properties.<name>` 设为 `true`，不产生悬空引用。
- `depends_on`：string / list / map 三形态；map 的 additionalProperties 是边属性。
- `when`：string 或 `{lang: cel|cesql, expr: string}`。
- `delivery`：`retries`/`backoff`/`timeout_ms`；`buffer`：`max_events`。
- `run`：mode/overlap 枚举、schedule string、durations。
- `grpc` 外部插件：插件键静态未知，`then` 分支放宽插件键
  （`additionalProperties: true`），并在描述里写明“verify 仍强制恰好一个插件键”。
  这是有意的取舍，schema 不假装能校验未知插件名。

**单一真相守卫。**

- 测试断言：`TopLevelKeys`、`SectionFields`、`EdgeDependsOnAttrs`、
  `EdgeDefaultsAttrs`、`RunFields`、`MetadataFields` 的每个名字都在生成 schema
  里有对应属性；反过来 schema 不出现列表外的框架字段。
- `go run ./cmd/eventboat schema --with-plugins --out schemas/pipeline.schema.json`
  生成 golden；测试重新生成并逐字节比较（避免手改漂移）。

**验收。**

- `examples/*/pipeline.yaml` 全部通过生成 schema 的校验（Go 测试用
  santhosh-tekuri 编译 `--with-plugins` 的输出，不引入 Node 依赖）；
- 未知顶层键、多插件键、错误 `depends_on` 形态在 schema 层就能报；
- 插件 schema 与 `plugin schema` 输出一致（同一来源）。

#### W1-2 `eventboat schema` 命令

**步骤。**

1. 新增 `internal/cli/schema.go`：`cmdSchema(args, jsonOut)`。
2. 新增 verb（`schemaVerb`）并在 `internal/cli/dispatch.go` 注册：
   `eventboat schema [--with-plugins] [--out FILE]`。
3. 默认输出骨架（插件块为 `true`，即只校验“恰好一个已知插件键”，不校验块内
   字段），`--with-plugins` 才输出 `$defs` 与 `$ref`，校验插件字段。骨架必须
   本身是合法 JSON Schema，不能留下无法解析的 `$ref`。
4. 更新 `internal/cli/testdata/help/*.txt`（`-update`）和 `help_snapshot_test.go`
   的用例表。

**测试。** 无 `--out` 时 stdout 是合法 JSON；`--out -` 等价；未知 flag 退出码 2；
`--with-plugins` 输出包含 `$defs.plugin_file` 之类的定义。

#### W1-3 LSP 嵌套补全

**问题。** `internal/lsp/schema.go:19` 明确只解析扁平 `properties`；`batch.size`、
`delivery.retries`、`run.mode` 等嵌套字段没有结构化补全。

**步骤。**

1. LSP 启动时用 `schema.Document(..., WithPlugins)` 构建一次文档 schema，缓存。
2. 新增 `schemaPathAt(text, line, character)`：复用现有 `analyze` 的上下文，返回
   形如 `/sinks/victorialogs/batch/` 的路径；解析 `$defs`/`properties`/`$ref`。
3. `completion.go` 在插件块内优先用 schema 属性；保留现有框架字段与枚举
   （mode/backoff/lang）的硬编码，作为 schema 缺失时的兜底。
4. `hover.go` 用同一路径取 `description`/`default`，不再只解析扁平插件 schema。
5. 不支持的能力（`oneOf` 中多个插件键的歧义）回退到现有行为，不报错。

**测试。**

- `batch:` 下补全 `size`/`max_rows`；
- `delivery:` 下补全 `retries`/`backoff`/`timeout_ms`；
- `run:` 下补全 `mode` 且 `mode:` 的值补全 `continuous|job|batch`；
- 现有 LSP 测试不变。

### W2 base + overlay（S2）

#### W2-1 合并引擎

**新包 `internal/overlay`**（只依赖 `gopkg.in/yaml.v3`）：

```go
type Origin struct{ File string; Line int }
type Document struct {
    Root    *yaml.Node
    Origins map[*yaml.Node]Origin
}
func Merge(base, overlay *yaml.Node, baseFile, overlayFile string) (*Document, error)
func MergeBytes(base, overlay []byte, baseFile, overlayFile string) (*Document, error)
```

节点级合并会丢失 YAML 注释和键的原始排版；`config merge` 的输出是语义等价，
不是格式化保留。需要保留注释时改 base 文件，不要依赖 overlay。

**语义（固定，写进文档）。**

- map：深合并；两边都是 map 才递归，否则替换。
- 标量：替换。
- list：整体替换（不 append），避免“删不掉”。
- 删除键：值为字符串 `<<remove>>`；只允许出现在 map 值位置，list 元素/根节点
  使用报 `overlay_remove_position`。
- `null` 是普通值，不表示删除。
- `metadata.name` 被 overlay 改写时默认允许并给 `cfg_overlay_name` warning；若
  决策 6 选择禁止，则 merge 直接返回 `overlay_name_forbidden`。
- 合并结果克隆节点，不修改输入。
- `Origins` 记录每个结果节点的来源文件与行号（base 或 overlay）。

**测试。**

- map 深合并、标量替换、list 整体替换；
- `<<remove>>` 删除嵌套键；
- `null` 保留为 null；
- 输入不被修改（合并两次结果一致）；
- 根不是 map、remove 位置非法各有错误码。

#### W2-2 CLI 入口

**新增 `config` verb group**（`internal/cli/config.go`）：

```bash
eventboat config merge base.yaml overlays/prod.yaml [--out FILE]
eventboat verify --config base.yaml --overlay overlays/prod.yaml
eventboat run    --config base.yaml --overlay overlays/prod.yaml
eventboat explain --config base.yaml --overlay overlays/prod.yaml
```

- `verify` / `run` / `explain` 的 `--overlay` 可重复，按给出顺序依次合并。
- `--config-dir` 与 `--overlay` 互斥，报 usage error。
- `config merge` 只打印合并后的 YAML（`--out` 写文件），不做替换；替换仍由
  loader 在合并后执行一次。
- Admin/MCP 的单文件 deploy 本阶段不接 overlay；文档注明“多环境请先用
  `config merge` 生成文件，或用 CLI 的 `--overlay`”。

**测试。**

- base+prod 合并结果与手写 prod 语义一致（verify + IR 对比）；
- 两个 overlay 顺序合并；
- `--config-dir --overlay` 退出码 2；
- `config merge` 输出可被 `verify --config` 直接接受。

#### W2-3 来源感知诊断

**问题。** 现在 `Diagnostic` 的 `File/Line` 来自单一 `file` 变量；合并后错误会
指向 base 或合并结果，无法指到 overlay。

**步骤。**

1. `lineIndex` 从 `map[string]int` 改为 `map[string]origin{file,line}`；
   `collectLines` 接受 `origins map[*yaml.Node]overlay.Origin`，逐个节点填来源。
2. 保留 `line(path...) int`，新增 `at(path...) (file string, line int)`。
3. 把 loader/sections 中 `File: file, Line: lines.line(...)` 的诊断改为
   `f, l := lines.at(...)`；无法定位时回退到 base 文件与 0。
4. `config.LoadMerged` 接受 `*overlay.Document`；CLI 只在有 overlay 时走这条路径，
   单文件路径保持现有 API。
5. 合并阶段的错误（remove 位置、根类型）由 `overlay` 包直接带 overlay 文件/行号。

**测试。**

- overlay 里的未知字段诊断指向 overlay 文件与行号；
- base 里的错误仍指向 base；
- 合并后新增节点指向 overlay，未覆盖节点指向 base；
- `verify --json` 的 `file`/`line` 字段符合预期。

**风险。** 这是 P0 里唯一的机械式大改（几十处诊断构造）。可拆成两个提交：
先合并 + 语义，再来源感知；前者可独立使用，后者只改善定位。

### W3 有效配置 + 初始化配方（S3）

#### W3-1 `config show --effective`

**命令。**

```bash
eventboat config show --config base.yaml [--overlay prod.yaml] \
  [--effective] [--format yaml|json] [--no-redact]
```

**实现。**

1. loader 在结构解析前保留一份 `raw map[string]any`（替换后、默认值前）到
   `Pipeline` 的非导出字段；新增 `Pipeline.EffectiveDocument() map[string]any`。
2. 深拷贝 raw，按 typed 节点注入框架默认值：`decoder`/`encoder`/`workers`/
   `batch.size`/每边的 `delivery`/`buffer`/`required`。
3. constants 已在 raw 中展开；overlay 已在合并时完成。插件级默认值本阶段
   **不**物化（它们在 IR build 时由 registry 应用），文档写明边界。
4. 递归脱敏：键名匹配 `(?i)token|password|secret` 的值替换为 `"***"`；
   默认开启，`--no-redact` 关闭。
5. YAML 用 `yaml.Marshal`（键序稳定），JSON 用 `json.MarshalIndent`。

**测试。**

- 默认值出现在输出里，raw 文件不被修改；
- 两个 overlay + constants + env 默认值的组合输出正确；
- `--no-redact` 才显示 token；
- 输出可被 `verify --config` 接受（把 stdout 写回文件再 verify）。

#### W3-2 `init` 配方

**新包 `internal/recipes`**：

```go
func List() []Recipe
func Render(name, pipelineName string) ([]byte, error)
```

- `go:embed templates/*.yaml`；模板用 `text/template`，`missingkey=error`。
- 首批配方：`file-victorialogs`、`kafka-to-file`、`http-fanin`。
- 生成后先 `verify.Bytes`，有 error 不写盘；`--force` 才覆盖已有文件。

**CLI。**

```bash
eventboat init --list
eventboat init --recipe file-victorialogs --name collector [--out DIR|FILE|-] [--force]
```

`--out` 缺省为 `./<name>.yaml`；`-` 输出到 stdout；`DIR` 时写到
`<DIR>/<name>.yaml`。

**测试。**

- 每个配方渲染后 verify 通过（表驱动）；
- 未知配方、已存在文件、非法 `--name` 的错误路径；
- `--out -` 输出到 stdout；
- examples gate 增加“所有配方 verify 通过”的用例。

## 3. 依赖与顺序

```
W0-1 ─┬─> W0-2 ──> W0-3
      │
      └─> W1-1 ─┬─> W1-2
                └─> W1-3
W0-3 ─> W2-1 ─> W2-2 ─> W2-3
W2-2 ─> W3-1
W1-1 ─> W3-2
```

- W0 先做：三项都改 `config`，互相独立但同一包，按 1→2→3 提交。
- W1-1 是 W1-2/W1-3 的前置；W1-2 可与 W1-3 并行。
- W2-1 只依赖 W0-3 的边语义；W2-3 是 W2-2 的增强，可后置。
- W3-1 依赖 W2-2（有效配置要展示合并结果）；W3-2 只依赖 verify 与 W1-1 的
  golden（配方本身不依赖 schema）。

## 4. 提交切分

| # | 提交 | 内容 | 门禁 |
|---|---|---|---|
| 1 | `config: preserve constant types` | W0-1 + 测试 | `go test ./internal/config`、`./...` |
| 2 | `config: env defaults and $$ escape` | W0-2 + 测试 + changelog | 同上；`examples` |
| 3 | `config: accept multi-key depends_on` | W0-3 + 测试 | 同上；`explain` golden |
| 4 | `schema: generate the pipeline document schema` | W1-1 + `schemas/pipeline.schema.json` | 生成器 golden、Go schema 校验 |
| 5 | `cli: add the schema command` | W1-2 + help golden | CLI 测试、help snapshot |
| 6 | `lsp: schema-driven nested completion` | W1-3 + 测试 | LSP 测试 |
| 7 | `overlay: merge engine and config merge` | W2-1 + W2-2 | overlay/CLI 测试 |
| 8 | `config: origin-aware diagnostics` | W2-3 | 诊断测试、`-race` |
| 9 | `config: effective view` | W3-1 + 测试 | 输出可回验 |
| 10 | `init: recipes` | W3-2 + examples | 配方表驱动 |
| 11 | `docs: v1.1 P0` | 开发者文档、README、changelog | sitegen 链接检查 |

提交 1–3 可以合成一个 review 单元，但保留三个提交便于回退单个语义变化。

**粗略工作量（单人，含测试与文档）：** W0 3–4 人日；W1 8–10 人日（其中 LSP
3–4）；W2 8–10 人日（其中来源感知诊断 2–3）；W3 4–5 人日；文档与 examples
收尾 2 人日。合计约 25–31 人日。

## 5. 测试与门禁矩阵

| 层 | 内容 |
|---|---|
| 单元 | 三个 W0 项的 loader/sections 表驱动；overlay 合并；effective 注入；recipes 渲染 |
| Golden | `schemas/pipeline.schema.json`；help snapshots；explain 拓扑 |
| 端到端 | `examples/` 全量 verify + 合约测试；`config merge` 输出回验 |
| Negative | 未知常量、嵌入 list/map、`:-` 用于 scoped 引用、remove 位置非法、多键 list 元素 |
| 兼容 | 现有配置测试不改；`$${...}` 单独测试并记 changelog |
| 静态 | `gofmt`、`go vet`、`golangci-lint` |
| 竞态 | `-race` 跑 config/registry/ir/engine/cli（改动触及的包） |
| 文档 | `tools/sitegen` 链接检查；README 设计归档行 |

## 6. 风险与回退

| 风险 | 影响 | 缓解 |
|---|---|---|
| `$$` 语义变化 | 极少数配置的 `$${VAR}` 从“替换”变“字面” | changelog + verify warning + 单测 |
| 常量类型保留改变现有“字符串化”行为 | 依赖字符串的字段可能收到 int | 只在整个标量是引用时保留类型；嵌入文本不变 |
| 多键 map 排序与书写顺序不同 | explain 顺序变化 | 文档写明；list 保留书写顺序；golden 固定 |
| Schema 与 loader 漂移 | 编辑器通过、verify 失败（或反之） | 词汇表 pinning 测试；verify 仍是最终裁决 |
| LSP 嵌套补全复杂度 | 破坏现有补全 | 新路径优先、旧逻辑兜底；现有 LSP 测试必须绿 |
| overlay 来源感知大改 | 诊断 file/line 回退错误 | 拆两个提交；先语义后来源；回退只影响定位 |
| effective 泄露密钥 | 终端/CI 日志出现 token | 默认脱敏；`--no-redact` 显式开启 |
| 配方生成后校验失败 | `init` 产出坏文件 | 先 verify 再写；失败不落盘 |

## 7. 需要拍板的决策

1. **转义语法**：`$$`（OTel 同款，推荐）还是 `${literal:...}`？
   推荐 `$$`，成本最低，且与现有 `${...}` 语法不冲突。
2. **`schema` 默认是否内联插件**：调研文档 §5.1 写“默认骨架、`--with-plugins`
   内联”。建议保持默认骨架（插件块 `true`，只校验结构），把 `--with-plugins`
   的输出作为发布/CI 用的完整 schema；若要“开箱即校验”，则反过来默认内联。
3. **多键 map 的边顺序**：按上游名排序（推荐，确定性强）还是保留 YAML 书写
   顺序（需要额外的节点行号索引）？
4. **overlay 的作用面**：只做 `verify`/`run`/`explain` + `config merge`（推荐，
   P0 范围），还是同时接 Admin/MCP deploy？
5. **有效配置是否物化插件默认值**：P0 只物化框架默认值（推荐），插件默认值
   留给 IR build；若要物化，需要 registry 暴露 `defaults` 表。
6. **overlay 是否允许改 `metadata.name`**：允许但 warning（推荐），还是直接
   禁止（部署身份变化容易误操作）？

## 8. 验收清单

- [x] constants 的 int/bool/list 在对应字段通过；嵌入文本仍是字符串
- [x] `${VAR:-default}`、`${?VAR}`、`$$` 三者语义有表驱动测试
- [x] 多键 `depends_on` 与等价 list 产生相同 IR/explain
- [x] `eventboat schema --with-plugins` 输出可编译，examples 全量通过
- [x] LSP 能补全 `batch.size`、`delivery.retries`、`run.mode`
- [x] `verify/run/explain --overlay` 可用；overlay 错误指向 overlay 文件行号
- [x] `config show --effective` 输出可回验，默认脱敏
- [x] 三个 `init` 配方生成后直接 verify 通过
- [x] `go test ./...`、`-race`、`go vet`、`go mod tidy -diff`、sitegen 链接检查全绿（本机未安装 `golangci-lint`，以 `go vet` 代替）
- [x] changelog 记录 `$$` 行为变化与新命令

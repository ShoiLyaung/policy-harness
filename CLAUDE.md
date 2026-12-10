# Policy Harness 工作约定

## 设计依据

跨仓职责、裁决状态和协议变更以总仓 `docs/design/README.md` 的「决策登记」为准。
执行受理、取消、幂等和权威回查遵循[协议 v1](docs/protocol-v1.md)。
S2 的调度、证据提交与恢复边界见 [Harness Core 设计](docs/harness-design.md)。

## 契约变更

改公共契约（schemas、examples、openapi）不得在子仓直接改，须回总仓登记 D13+，裁决后再升契约版本、两端更新钉住的修订。

## 验证

在本仓使用独立虚拟环境安装 `requirements-dev.txt`。摘要测试还需要 Node.js。
安装本包的 dev extra 后，在本仓运行 `PH_REQUIRE_SCENARIOS=1 python3 -m pytest -rs` 检查契约与实现。
在总仓运行 `python3 tools/checks/run_all.py`，一并验证目录投影、用例、链接与契约。

模型选择和调用预算遵循 `~/.claude/rules/model-budget.md`。

---

> 以下各节由初始化扫描（2026-11-29 04:31:40）追加，用于导航和补充上下文。与上文三节或其链接的设计文档冲突时，以上文为准。

## 项目概览

Policy Harness 是三层架构中 System 2（S2）的实现仓。S2 由宿主 Adapter、Harness Core 和可替换的基础模型组成：Core 理解意图、规划分解、委派子任务、验证效果并决定恢复；S1 策略服务在受理范围内执行局部策略；S0 管理本地实时控制与写权限；外部 Monitor 提供观测并在需要复核时发出中断。系统边界以总仓 `README.md` 为准。

本仓发布 Policy Interface Protocol v1 的公共契约，并提供独立契约测试与 Harness Core 的进程内实现：一个可独立运行 plan → act → verify → replan 的内核，加上五个可选模块。

- `contracts/v1/`：18 个 JSON Schema 2020-12 对象定义、1 份带 Schema 的公共原因码登记、28 个协议示例，以及 `core-execution` 的 OpenAPI 3.1 绑定（`1.0.0-alpha.2`，报文 `protocol_version: 1.0.0`）。
- `tests/contract/`：pytest 契约套件，验证 Schema、示例与 HTTP 绑定自洽，并检查 Schema 无法表达的跨对象联结。
- `docs/`：协议 v1 草案与 Harness Core 设计。
- `packages/harness-core/` 提供离线契约校验、摘要、时钟、进程内 S1 客户端、内核（标签 `kernel-v1`）与 resolver、monitoring、interrupts、reconcile、recovery 五个模块；`tests/unit/` 按 core、kernel、modules、integration 分层覆盖。宿主 Adapter 仍为占位。
- 开发采用「内核 + 模块分支」模型，分支、文件归属与流程见 [开发工作流](.context/prefs/workflow.md)。

## 架构总览

| 组件 | 职责 | 接口 |
|---|---|---|
| 宿主 Adapter（`adapters/`） | 把宿主请求与工具调用映射到 Core API，传播身份并转换回执格式 | `submit_task`、`query_task`、`cancel_task`、`stream_task_events` |
| Harness Core（`packages/harness-core/`） | 决策图、Planner、Context、Policy Registry、Resolver、Executor、Verifier、Memory | 消费 S1 的 `core-execution`；可选 `body-modes`、`monitor-events` |
| S1 策略服务（其他仓） | 受理并执行能力调用，返回运行证据与资源处置 | 公开 `core-execution` HTTP 绑定 |
| S0 本体控制（其他仓） | 仲裁资源写权限、保护与有界模式 | 经 `core_evidence` 只读呈现；可选 `body-modes` |
| Monitor（其他仓） | 持续提供观测，需要复核时发带 interrupt 的 Event | S2 单向推送阶段简报；派生观测与 Event 共用发布者游标 |

协议 profiles：`core-execution` 已绑定且必选；`prediction`、`body-modes`、`monitor-events` 尚未绑定 HTTP。`core-execution` 的六个操作：

| 方法与路径 | operationId | 请求与响应 |
|---|---|---|
| `GET /v1/health` | `getHealth` | `health.schema.json` |
| `GET /v1/capabilities` | `listCapabilities` | `capability.schema.json` 数组 |
| `POST /v1/executions` | `createExecution` | 请求 `invocation.schema.json`，响应 `#/$defs/AdmissionRecord`；`Idempotency-Key` 头可选，出现时须与报文一致 |
| `GET /v1/executions/{id}` | `getExecution` | `execution.schema.json`，内联实时 `core_evidence` |
| `POST /v1/executions/{id}/cancel` | `cancelExecution` | 请求 `execution.schema.json#/$defs/CancelRequest`，响应 `execution.schema.json`；`Idempotency-Key` 头必填 |
| `GET /v1/invocations/{invocation_id}` | `lookupInvocation` | `invocation.schema.json#/$defs/InvocationLookup`，状态为 PENDING、REJECTED、ADMITTED 或 ABSENT |

首次创建返回 201，重放及其余成功操作返回 200。各操作显式声明适用错误状态，非 2XX 只影响重投建议与对账。公共码见[原因码登记](contracts/v1/reason-codes.json)。各操作的 `default` 响应为 `application/problem+json`（`problem.schema.json`，RFC 9457）。

## 模块结构图

```mermaid
graph TD
    A["(根) policy-harness"] --> B["packages"]
    B --> C["harness-core"]
    A --> D["adapters"]
    D --> E["codex-mcp"]
    D --> F["dsh-plugin"]
    A --> G["contracts/v1"]
    G --> H["schemas"]
    G --> I["examples"]
    G --> J["openapi.yaml"]
    A --> K["tests"]
    K --> L["contract"]
    K --> O["unit"]
    A --> M["docs"]
    A --> N["examples（顶层）"]

    click C "./packages/harness-core/CLAUDE.md" "查看 harness-core 模块文档"
    click D "./adapters/CLAUDE.md" "查看 adapters 模块文档"
    click E "./adapters/CLAUDE.md" "查看 codex-mcp 说明"
    click F "./adapters/CLAUDE.md" "查看 dsh-plugin 说明"
    click H "./contracts/v1/schemas/common.schema.json" "查看公共对象定义"
    click I "./contracts/v1/examples/execution.running.json" "查看示例报文"
    click J "./contracts/v1/openapi.yaml" "查看 core-execution HTTP 绑定"
    click L "./tests/contract/CLAUDE.md" "查看契约测试模块文档"
    click O "./tests/unit/conftest.py" "查看实现测试配置"
    click M "./docs/protocol-v1.md" "查看协议 v1"
```

## 模块索引

| 路径 | 类型 | 语言与格式 | 职责 | 状态 | 文档 |
|---|---|---|---|---|---|
| `packages/harness-core/` | 实现包 | Python，src 布局，包名 `policy_harness` | S2 Harness Core | 内核 `kernel-v1` 与五个模块，模块各有 `module/<name>` 开发线 | [harness-core](packages/harness-core/CLAUDE.md) |
| `adapters/codex-mcp/`、`adapters/dsh-plugin/` | 宿主 Adapter | 未定，可按宿主独立选择 | 宿主请求到 Core API 的映射 | 占位，仅 `.gitkeep` | [adapters](adapters/CLAUDE.md) |
| `contracts/v1/schemas/` | 公共契约 | JSON Schema 2020-12 | 18 个对象定义，分组见下表 | 受总仓登记约束：不在本仓直接修改，也不新建文件 | [common.schema.json](contracts/v1/schemas/common.schema.json) |
| `contracts/v1/examples/` | 公共契约 | JSON | 28 个两端共用的协议示例，命名为 `<schema>.<场景>.json` | 同上 | [execution.running.json](contracts/v1/examples/execution.running.json) |
| `contracts/v1/openapi.yaml` | 公共契约 | OpenAPI 3.1 | `core-execution` HTTP 绑定 `1.0.0-alpha.2` | 同上 | [openapi.yaml](contracts/v1/openapi.yaml) |
| `tests/contract/` | 契约测试 | Python（pytest）与 Node.js | 契约自洽与跨对象联结 | 7 个测试文件、15 个测试函数 | [contract](tests/contract/CLAUDE.md) |
| `tests/unit/` | 实现测试 | Python（pytest）与 Node.js | Core 运行时、操作校验、传输分类与摘要 | 共享夹具及仿真能力卡 | [共享夹具](tests/unit/conftest.py)、[内核循环](tests/unit/kernel/test_ph_kernel_loop.py)、[基础运行时](tests/unit/core/test_ph_runtime.py) |
| `docs/` | 设计文档 | Markdown | 协议 v1 草案、Harness Core 设计 | 被契约测试与总仓检查引用 | [协议 v1](docs/protocol-v1.md)、[Harness Core 设计](docs/harness-design.md) |
| `examples/`（顶层） | 接入示例 | 未定 | 预留给最小接入示例 | 占位，仅 `.gitkeep`；同样不在此新建文件 | 无 |

`contracts/v1/schemas/` 的分组：

| 分组 | Schema | 主要对象与 `$defs` |
|---|---|---|
| 公共形状 | `common` | Id、Timestamp、Quantity、FrameRef、BodyRef、PredicateRef、DataValue、DataMap、Observation（Measured 与 Derived）、EntityRef、ResourceBinding、Scope、Producer、PhaseContext、DetectionContext、CoreEvidence、RecoveryClearance |
| 发现 | `body-profile`、`capability`、`health` | BodyProfile（SensorChannel、ChannelCalibration、SensorRate 等）、Capability（SemanticSpec）、健康与支持的 profiles |
| 调用与结果 | `invocation`、`execution`、`result`、`verification` | Invocation、LedgerRecord、AdmissionRecord、InvocationLookup、Execution、CancelRequest、Result、Verification |
| 事件与监测 | `event`、`observation`、`observation-stream`、`monitoring-brief`、`brief-control`、`clause-kind`、`monitoring-clause-kinds`、`semantic-finding` | Event、ProtectionReceipt、Descriptor、SampleHeader、MonitoringClause、Phase、种类登记与参数定义、语义发现 |
| 有界模式 | `mode-request` | ModeRequest、ModeStatus |
| 传输错误 | `problem` | RFC 9457 problem |

## 运行与开发

```bash
# 在 policy-harness 根目录
python3 -m venv .venv            # .venv*/ 已被 .gitignore 忽略
. .venv/bin/activate
python3 -m pip install -r requirements-dev.txt
node --version                   # 摘要测试要求 PATH 上有 node
python3 -m pip install -e 'packages/harness-core[dev]'
python3 -m ruff check packages/harness-core/src tests/unit
python3 -m mypy packages/harness-core/src
PH_REQUIRE_SCENARIOS=1 python3 -m pytest -rs
git diff --check && git diff --cached --check
```

- 依赖见 [requirements-dev.txt](requirements-dev.txt)。`openapi-spec-validator` 固定为 0.7.1，更新版本会在递归的 `DataValue` Schema 上无限递归。
- 总仓的 `tools/checks/README.md` 说明了如何安装 `tools/checks/requirements.txt` 并运行 `tools/checks/run_all.py`。脚本先跑本仓契约套件，再跑 catalog、force_catalog、force_evidence、design、scenarios 五项检查，最后对三个仓库执行 `git diff --check`（含暂存区）。
- 包构建和开发依赖见 [包配置](packages/harness-core/pyproject.toml)。[根配置](pyproject.toml) 指定 pytest 收集范围、Ruff 范围与源码严格类型检查；pytest 使用默认导入模式。
- [.gitignore](.gitignore) 预留 `/configs/local.json`（本地配置）与 `/outputs/`（运行产物），并忽略 `.claude/plan/`。

## 测试策略

实现测试按归属分层：`tests/unit/core/` 覆盖基础层，`tests/unit/kernel/` 以 `modules=()` 覆盖内核闭环，`tests/unit/modules/<name>/` 覆盖单个模块，`tests/unit/integration/` 放需要多个模块同时在场的场景与不变量。集成测试通过 Core API、确定性 driver 与独立的 S1、S0、Monitor 替身执行 A01/A02。场景从 `PH_SCENARIOS_DIR` 或总仓默认目录读取。向量报告按记录和偏序列出 S2 负责的断言与本地控制侧的模拟输入。查看 `tests/unit/integration/test_ph_invariants.py` 中的不变量测试索引。

- 公共契约套件独立运行，细节见 [契约测试模块](tests/contract/CLAUDE.md)。
- Schema 负责单对象形状；按 ID 的唯一性、集合相等、账本联结、摘要与签名、时钟比较等由测试代码以“独立消费方”方式实现，并配大量变异负例。
- 能力卡与阶段简报的摘要采用 RFC 8785 + SHA-256，由 Node 脚本 [digest.cjs](tests/contract/digest.cjs) 规范化；`test_execution.py` 另用 Python 的排序紧凑 JSON 交叉核对能力卡摘要。
- `tests/unit/` 单独测试实现。状态码矩阵对六个操作检查 PH01 缺省处置与部署额外禁止重投的映射。

总仓检查与本仓测试对文件的额外约束：

- 总仓 `scenarios.py` 检查三仓所有已跟踪及未被忽略的 `.md` 中的 Markdown 链接：相对链接必须指向存在的文件（不能指向目录），带锚点时须匹配目标文件标题的 slug。
- 总仓 `design.py` 扫描三仓全部文件，拒绝已废弃的简报回执类术语（见该脚本中的 `obsolete_brief` 正则）。
- 总仓 `catalog.py` 要求 `docs/*.md` 前 20 行含未勾选的验收清单（`- [ ]`），且全文不得出现已勾选项。
- `test_monitoring.py` 扫描 `docs/` 与 `contracts/v1/schemas/` 下的全部文件，拒绝动素相关词汇及具体厂商、模型名称；同时要求两份设计文档保留若干术语，并校验 `docs/protocol-v1.md` 中含 `obs.asr.01` 的 JSON 代码块。
- `run_all.py` 的 `git diff --check` 会拒绝行尾空白等格式问题。

## 编码规范

- Schema：Draft 2020-12；`$id` 为相对文件名 `<name>.schema.json`，跨文件 `$ref` 在同一契约根下解析；对象字段默认封闭，开放负载由能力卡或 profile 的配套 Schema 约束。
- 标识与版本：`Id` 为非空无空白字符串；`ReasonCode` 为小写 `namespace/name`；`ProtocolVersion` 为 `1.<minor>.<patch>`；摘要为 `sha256:` 加 64 位小写十六进制。
- 时间与空间：`Timestamp` 为无前导零的十进制纳秒字符串 `t`（uint64） 加 `clock_domain`，可带 `uncertainty_ms`；空间量必须带 `frame_id` 与单位。
- 扩展：提供者元数据只放在 `x-` 前缀的 `extensions` 中，Core 透传，运行依赖只能使用通用字段与已声明的 profile。
- 能力卡：`schema_digest` 对去掉自身后的完整卡片计算（保留未知字段与扩展）；示例卡片的键须为 ASCII，且不含浮点数。
- Python：仓内未提交 formatter 配置，现有代码为双引号、尾随逗号的 Black 风格；以 `Path(__file__).resolve()` 定位文件，不依赖工作目录。
- 提交信息沿用 `feat:`、`fix:`、`docs:`、`test:`、`refactor:` 前缀。

## AI 使用指引

- 遵循上文「契约变更」：不要修改 `contracts/` 下的任何文件，也不要在 `contracts/` 或顶层 `examples/` 中新建文件。需要变更时，整理提案交回总仓登记。
- 不要在 `docs/` 或 `contracts/v1/schemas/` 中放 CLAUDE.md 或其他说明文件，它们会被禁用词扫描与链接检查覆盖。
- 修改 `docs/` 前先在 `tests/contract/test_monitoring.py` 中搜索被断言的术语，避免删改。
- 新增 Markdown 链接时只写指向真实文件的相对路径，锚点按目标标题 slug 书写。
- 实现 Harness Core 时，以 [Harness Core 设计](docs/harness-design.md) 的决策图节点与 Core API 为骨架，以[协议 v1](docs/protocol-v1.md) 的不变量 I1–I9 为验收依据。
- 模型选择与调用预算按上文「验证」末尾引用的规则执行。
- 模块分支只改自己的包、测试与测试替身；内核改动从 `main` 切 `feature/kernel-<topic>`。归属与流程见 [开发工作流](.context/prefs/workflow.md)。

## 扫描覆盖与缺口

- 初始化扫描时已跟踪文件 71 个。全文或主要段落已读 15 个；18 个 Schema 只抽取了 `$id` 与顶层 `$defs`；28 个示例、3 个旧版 fixture 与 7 个 `.gitkeep` 只记录路径。
- 缺口：LLM Planner 与 Tool Interface、EXPANDABLE 递归展开、Context Manager 与 Memory 尚未实现，计划作为 `planner`、`context`、`memory` 模块接入内核锚点；真实传输与宿主集成属后续里程碑；两个 Adapter 与顶层 `examples/` 为空；未绑定 `prediction`、`body-modes`、`monitor-events` 的 HTTP。

## 变更记录 (Changelog)

- 2026-12-08：Harness Core 重组为内核（`kernel-v1`）加 resolver、monitoring、interrupts、reconcile、recovery 五个模块，内核闭合重规划环并自行发出取消；提交历史按「契约 → 基础层 → 内核 → 模块分支 → 合并」重排。启用 `.context/` 管理开发工作流、编码规范与决策历史。

- 2026-11-29 04:31:40：初始化扫描。原「设计依据」「契约变更」「验证」三节原样保留；在其后追加项目概览、架构总览、模块结构图、模块索引、运行与开发、测试策略、编码规范、AI 使用指引与扫描覆盖；新建 [adapters](adapters/CLAUDE.md)、[harness-core](packages/harness-core/CLAUDE.md)、[contract](tests/contract/CLAUDE.md) 三份模块文档。

## .context 项目上下文

> 项目使用 `.context/` 管理开发决策上下文。

- 编码规范：`.context/prefs/coding-style.md`
- 工作流规则：`.context/prefs/workflow.md`
- 决策历史：`.context/history/commits.md`

**规则**：修改代码前必读 prefs/，做决策时按 workflow.md 规则记录日志。

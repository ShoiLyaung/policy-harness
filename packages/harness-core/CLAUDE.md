[根目录](../../CLAUDE.md) > packages > **harness-core**

# harness-core（S2 Harness Core）

## 模块职责

S2 中与宿主无关的核心，Python 导入名 `policy_harness`，采用 src 布局。按 [Harness Core 设计](../../docs/harness-design.md)，本包将承载：

- Core API：`submit_task`、`query_task`、`cancel_task`、`stream_task_events`，供各宿主 Adapter 调用。
- 决策图：`INGEST → UPDATE_CONTEXT → INTERPRET_GOAL → PLAN / EXPAND → RESOLVE → VALIDATE → READY_QUEUE → PERSIST_ATTEMPT → SUBMIT → WAIT`，以及 `VERIFY → COMMIT`、`RECONCILE → REOBSERVE → RECOVER / REPLAN`、`FENCE_AFFECTED → CANCEL` 分支。
- Planner、Context Manager、Policy Registry、Resolver、Tool Interface、Executor 与中断路径、Verifier、Memory、持久化与故障恢复。
- 作为 `core-execution` 客户端消费 S1 的 HTTP 绑定；可选使用 S0 的 `body-modes`；向 Monitor 单向推送阶段简报，并摄入 `monitor-events` 的派生观测与 Event。

不属于本包：宿主身份与格式映射（归 [adapters](../../adapters/CLAUDE.md)）、公共契约定义（归 `contracts/v1/`，受总仓登记约束）、S1 策略执行与 S0 实时控制。

## 当前状态

M0 提供可安装的类型化 Python 包、时钟与 ID 源、RFC 8785 摘要、契约注册表，以及带进程内传输端口的 S1 客户端。M1 在单活 driver 上执行计划图；SQLite 保存任务与修订、冻结的调用和简报、游标、对账证据及预算。

## 入口与启动

在子仓根目录安装并验证：

```bash
python -m pip install -r requirements-dev.txt
python -m pip install -e 'packages/harness-core[dev]'
python -m ruff check packages/harness-core/src tests/unit
python -m mypy packages/harness-core/src
PH_REQUIRE_SCENARIOS=1 python -m pytest -rs
```

用 `ContractRegistry.load()` 装载 v1，再向 `CoreExecutionClient` 注入 `Operations(registry)` 和实现 `S1Transport` 的端口。显式契约路径优先，其次是 `PH_CONTRACTS_DIR`，最后从包文件向上查找源码仓。
根 `.gitignore` 已预留 `/configs/local.json`（本地配置）和 `/outputs/`（运行产物）。

## 面向宿主的 Core API 与 S1 客户端

面向宿主 Adapter 的 Core 操作：

| Core 操作 | 请求 | 回应 | 语义 |
|---|---|---|---|
| `submit_task` | `principal`、`client_request_id`、意图、可选本体与限制 | `task_id`、接收状态 | 持久化请求，之后异步规划；重复提交按 `principal`、`client_request_id` 与负载摘要关联同一任务 |
| `query_task` | `principal`、`task_id`、可选最小 revision | 任务、节点、效果及隔离状态 | 经授权的最新快照 |
| `cancel_task` | `principal`、`task_id`、`client_request_id` | 取消受理状态 | 表示 Core 已登记取消；机器人停止状态以执行与 S0 回执为准 |
| `stream_task_events` | `principal`、`task_id`、`cursor` | 事件及续读游标 | 可恢复读取，消费者按事件 ID 去重 |

作为客户端消费的 S1 端点（见 [openapi.yaml](../../contracts/v1/openapi.yaml)）：`GET /v1/health`、`GET /v1/capabilities`、`POST /v1/executions`、`GET /v1/executions/{id}`、`POST /v1/executions/{id}/cancel`、`GET /v1/invocations/{invocation_id}`。

Core API 与 driver 共享 `Store.open(path)`。提交后用 `Driver.step()` 推进就绪工作；时钟控制下次轮询与简报刷新。通过部署端口注入本体权限、世界观测、独立 S0 账本与公钥、简报接收端和认证输入来源。重启时重新打开同一数据库，先按原调用 ID 对账。仿真装配见[进程内测试夹具](../../tests/unit/fakes/rig.py)。

## 关键依赖与配置

[包配置](pyproject.toml) 声明运行依赖与 dev extra。独立契约测试依赖由根目录的 `requirements-dev.txt` 管理。

## 数据模型

- 公共报文对象以 `contracts/v1/schemas/` 为唯一来源，入口是 [common.schema.json](../../contracts/v1/schemas/common.schema.json)。运行时离线加载该目录。
- 内部图状态 `GraphState`（`task_id`、`goal_revision`、`plan_dag`、`bindings`、`attempts`、`active_briefs`、`rearm_retry`、`leases_view`、`pending_interrupts`、`producer_cursors`、`resync_checkpoints`、`verifications`、`budgets`）与计划节点 `PlanNode` 的定义见设计文档第 3、4 节。
- 生命周期（Admission、Execution、Cancel、Fault、S2 view、Effect、Mode）见 [协议 v1](../../docs/protocol-v1.md) 第 7 节。

## 实现时须守住的约束（摘自设计与协议）

- 调用与阶段简报在同一事务冻结进 outbox（含 `issued_at`、绝对 `start_deadline` 与幂等键）；先推简报，再复核围栏与截止后派发，不等待 Monitor。
- 创建回执丢失时按原 `invocation_id` 回查；`ABSENT` 只有在截止确定已过、时钟误差已分离且账本覆盖发出窗口后才有结论。
- 取消携带独立幂等键；终态先于首次取消受理时才记 `TOO_LATE`。
- 中断摄入与隔离独立于基础模型调用；进度提交以当前 `goal_revision` 为条件。
- Verifier 每问取 `TRUE`／`FALSE`／`UNKNOWN`；`SUCCESS` 要求四问为真并有引证。
- 能力卡摘要按 RFC 8785 + SHA-256 计算，保留全部原始字段（含未知字段和扩展）；空间量必须带参考系与单位。
- 完整不变量见协议 v1 第 9 节（I1–I9）。

## 测试与质量

根配置收集 `tests/unit/` 与 `tests/contract/`。实现测试覆盖出站校验、响应关联、传输失败分类、摘要与时间边界；Node.js 用于独立核验摘要。
可参考 [契约测试模块](../../tests/contract/CLAUDE.md) 中已有的跨对象联结逻辑（例如账本 join、截止比较）编写实现层测试。

## 常见问题 (FAQ)

- **宿主相关依赖放哪里**：放在 `adapters/` 下对应目录，本包保持宿主无关。
- **实现需要新的契约字段**：不得在子仓直接改契约，须回总仓登记 D13+，裁决后再升契约版本。
- **系统边界以哪份文档为准**：以总仓 [README](../../../README.md) 与 [决策登记](../../../docs/design/README.md#决策登记) 为准。

## 相关文件清单

- [api.py](src/policy_harness/api.py)、[driver.py](src/policy_harness/driver.py)、[plan.py](src/policy_harness/plan.py)、[model.py](src/policy_harness/model.py) 提供宿主调用、驱动、Planner 票据接口与共享记录。
- [sqlite.py](src/policy_harness/store/sqlite.py)、[schema.py](src/policy_harness/store/schema.py) 定义单写者事务、账本投影和持久化记录。
- [registry.py](src/policy_harness/registry.py)、[resolver.py](src/policy_harness/resolver.py)、[authorization.py](src/policy_harness/authorization.py) 固定能力与权限，并绑定资源、参数、证据和监测子句。
- [executor.py](src/policy_harness/executor.py)、[briefs.py](src/policy_harness/briefs.py)、[reconcile.py](src/policy_harness/reconcile.py) 管理先存后派、简报生命周期、取消与 D8 查询。
- [inbox.py](src/policy_harness/inbox.py)、[recovery.py](src/policy_harness/recovery.py)、[budgets.py](src/policy_harness/budgets.py) 摄入中断、核验清除记录，保留发布者游标和同条件重试次数。
- [context.py](src/policy_harness/context.py)、[evidence.py](src/policy_harness/evidence.py)、[verifier.py](src/policy_harness/verifier.py)、[audit.py](src/policy_harness/audit.py) 绑定实测、核对历史授权并提交四问验证。
- [runtime.py](src/policy_harness/runtime.py) 定义时钟域、误差区间、可恢复的 ID 源与设置。
- [canonical.py](src/policy_harness/canonical.py) 规范化 JSON，并计算能力卡与阶段简报的摘要。
- [contracts/registry.py](src/policy_harness/contracts/registry.py) 加载本地契约，解析引用并缓存校验器。
- [contracts/patterns.py](src/policy_harness/contracts/patterns.py) 校验并编译 v1 使用的 ECMA-262 正则子集。
- [contracts/operations.py](src/policy_harness/contracts/operations.py) 编译操作，校验请求，关联并解码响应。
- [contracts/errors.py](src/policy_harness/contracts/errors.py) 定义契约配置与本地请求错误。
- [s1/port.py](src/policy_harness/s1/port.py) 定义传输端口、原始响应与 I/O 异常。
- [s1/client.py](src/policy_harness/s1/client.py) 提供六项 S1 操作及其类型化账本视图。
- [reasons.py](src/policy_harness/reasons.py) 定义 Core 与 Resolver 的私有诊断码。
- [Harness Core 设计](../../docs/harness-design.md)
- [协议 v1](../../docs/protocol-v1.md)
- [core-execution HTTP 绑定](../../contracts/v1/openapi.yaml)

## 变更记录 (Changelog)

- 2026-11-30：完成 M1 进程内闭环及 A01/A02 仿真向量，覆盖掉回包、重启、冻结、逐资源恢复和重试预算。

- 2026-11-29：M0 工程底座完成；契约、摘要、时钟与 S1 客户端已有实现、严格类型检查及单元测试。

- 2026-11-29 04:31:40：初始化扫描生成本文档；模块仅含空 `__init__.py`，接口与数据模型内容取自设计文档。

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

骨架阶段。仅有空文件 [src/policy_harness/__init__.py](src/policy_harness/__init__.py)。
尚无 `pyproject.toml`、依赖声明、入口脚本、配置或单元测试。

## 入口与启动

暂无可运行入口。补充打包配置时，建议在本目录新增 `pyproject.toml`（src 布局），并在仓库根的虚拟环境中以可编辑模式安装。
根 `.gitignore` 已预留 `/configs/local.json`（本地配置）和 `/outputs/`（运行产物）。

## 对外接口（设计约定，尚未实现）

面向宿主 Adapter 的 Core 操作：

| Core 操作 | 请求 | 回应 | 语义 |
|---|---|---|---|
| `submit_task` | `principal`、`client_request_id`、意图、可选本体与限制 | `task_id`、接收状态 | 持久化请求，之后异步规划；重复提交按 `principal`、`client_request_id` 与负载摘要关联同一任务 |
| `query_task` | `principal`、`task_id`、可选最小 revision | 任务、节点、效果及隔离状态 | 经授权的最新快照 |
| `cancel_task` | `principal`、`task_id`、`client_request_id` | 取消受理状态 | 表示 Core 已登记取消；机器人停止状态以执行与 S0 回执为准 |
| `stream_task_events` | `principal`、`task_id`、`cursor` | 事件及续读游标 | 可恢复读取，消费者按事件 ID 去重 |

作为客户端消费的 S1 端点（见 [openapi.yaml](../../contracts/v1/openapi.yaml)）：`GET /v1/health`、`GET /v1/capabilities`、`POST /v1/executions`、`GET /v1/executions/{id}`、`POST /v1/executions/{id}/cancel`、`GET /v1/invocations/{invocation_id}`。

## 关键依赖与配置

尚未声明任何运行依赖。契约测试的开发依赖在根目录 `requirements-dev.txt`，与本包无关。

## 数据模型

- 公共报文对象以 `contracts/v1/schemas/` 为唯一来源，入口是 [common.schema.json](../../contracts/v1/schemas/common.schema.json)。建议实现直接加载该目录，不在包内复制或改写 Schema。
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

本包尚无单元测试。`tests/contract/` 只验证公共契约，不覆盖实现；总仓 README 明确 Python 实现测试不能代替公共契约测试。
可参考 [契约测试模块](../../tests/contract/CLAUDE.md) 中已有的跨对象联结逻辑（例如账本 join、截止比较）编写实现层测试。

## 常见问题 (FAQ)

- **宿主相关依赖放哪里**：放在 `adapters/` 下对应目录，本包保持宿主无关。
- **实现需要新的契约字段**：不得在子仓直接改契约，须回总仓登记 D13+，裁决后再升契约版本。
- **系统边界以哪份文档为准**：以总仓 [README](../../../README.md) 与 [决策登记](../../../docs/design/README.md#决策登记) 为准。

## 相关文件清单

- [src/policy_harness/__init__.py](src/policy_harness/__init__.py)（空）
- [Harness Core 设计](../../docs/harness-design.md)
- [协议 v1](../../docs/protocol-v1.md)
- [core-execution HTTP 绑定](../../contracts/v1/openapi.yaml)

## 变更记录 (Changelog)

- 2026-11-29 04:31:40：初始化扫描生成本文档；模块仅含空 `__init__.py`，接口与数据模型内容取自设计文档。

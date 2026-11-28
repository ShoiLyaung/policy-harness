# Harness Core 设计

本文定义 S2 的宿主接入、决策循环、并行调度和证据提交。

## 验收清单

- [ ] 宿主映射可独立替换，分解、恢复和重规划归 Core。
- [ ] 图定义包含持久化边界、递归展开、并发分支与验证汇合。
- [ ] 中断送达和派发生效拥有独立于模型调用的控制路径。
- [ ] 终态、物理效果和任务进度各有明确写入条件。
- [ ] 上下文、历史与持久记忆均可追溯到来源、采集时间和目标版本。

## 1. 系统边界

S2 由宿主 Adapter、Harness Core 和可替换的基础模型组成。
Core 负责理解意图、选择行动、委派子任务、验证物理效果和决定恢复方案。
S1 在受理范围内执行局部策略，S0 管理本地实时控制与写权限。
Real-time Event Monitor 主动提供观测，在需要重新评估时发出中断，并通过本地通道让 S0 立即进入保护状态。
S2 经 Tool Interface 访问 S1 主路径，也可在可选 profile 下向 S0 发送有界模式请求。
架构以总仓约束为准。[系统边界](../../README.md) · [整体设计](../../docs/design/README.md)

| 边界 | 输入 | 输出 | 权限 |
|---|---|---|---|
| 宿主 Adapter → Core | 任务、查询、取消、事件游标 | 接收回执、任务快照、事件 | 映射宿主身份与权限 |
| Core ↔ 基础模型 | 目标、证据摘要、候选能力、预算 | 结构化决策建议 | 通过 Core 验证后方可进入派发队列 |
| Core ↔ S1 | 固定版本的调用切片 | 执行句柄、取消状态、证据 | 受理已声明能力范围 |
| Core ↔ S0 | 读取状态，可选有界模式请求 | 所有权、保护状态、模式回执 | S0 裁定实际作用范围 |
| Core → Monitor | 当前阶段简报、刷新、结束或撤销 | 无送达确认 | 先推后派，Monitor 独立运行 |
| Monitor → Core | 观测引用、带中断的事件 | 持久摄入游标 | 观测进入 Context；中断触发受影响分支的复核或隔离 |
| Monitor → S0 | 本地保护信号 | 保护回执 | S0 保留实际控制权 |

## 2. Adapter 与 Core API

Core 接口是宿主内的调用边界。跨进程协议和可选 profiles 另见协议设计。[协议 v1](protocol-v1.md)

| Core 操作 | 请求 | 回应 | 语义 |
|---|---|---|---|
| `submit_task` | `principal`、`client_request_id`、意图、可选本体与限制 | `task_id`、接收状态 | 持久化请求，之后异步规划 |
| `query_task` | `principal`、`task_id`、可选最小 revision | 任务、节点、效果及隔离状态 | 提供经授权的最新快照 |
| `cancel_task` | `principal`、`task_id`、`client_request_id` | 任务取消受理状态 | Core 持久化隔离并协调现有调用 |
| `stream_task_events` | `principal`、`task_id`、`cursor` | 按任务发布的事件及续读游标 | 可恢复读取，消费者按事件 ID 去重 |

- 各宿主适配器都可以调用这四个入口。
- Adapter 负责参数映射、身份传播、回执与宿主格式转换。
- Adapter 只读解释进度，所有子任务和重规划决策由 Core 管理。
- 重复提交以 `principal`、`client_request_id` 和负载摘要关联同一任务。
- 宿主取消回执表示 Core 已登记取消。机器人停止状态以执行与 S0 回执呈现。
- 调用方断线后使用相同身份查询任务，或从上次游标重新订阅。
- 宿主对用户事件的展示可把受理、执行、验证和隔离分成不同状态。

## 3. 决策图

决策图按状态节点、条件边和子图组织。
`WAIT` 挂起任务决策并等待执行或输入事件，进程外的执行与监测照常继续。
模型请求可以落后于事件，提交边界以当前目标和资源版本为准。
恢复时优先读持久记录和原有调用句柄。[跨层恢复依据](../../docs/design/s0-and-monitor.md#55-断线恢复与状态核对)

```text
INGEST → UPDATE_CONTEXT → INTERPRET_GOAL → PLAN / EXPAND → RESOLVE
                                                           ↓
                                WAIT ← SUBMIT ← PERSIST_ATTEMPT ← READY_QUEUE ← VALIDATE
                                  │
                                  ├─ observation / progress → UPDATE_CONTEXT
                                  ├─ terminal → VERIFY → COMMIT → READY_QUEUE / FINISH
                                  ├─ unknown → RECONCILE → REOBSERVE → RECOVER
                                  └─ interrupt → FENCE_AFFECTED → CANCEL
                                                          ↓
                                      REPLAN ← REOBSERVE ← RECONCILE
```

| 节点 | 决策输入 | 持久输出 |
|---|---|---|
| `INGEST` | 宿主输入、观测、执行回执或事件 | 带来源的 inbox 记录 |
| `UPDATE_CONTEXT` | 观测和先前事实 | 新快照与失效标记 |
| `INTERPRET_GOAL` | 用户意图、适用约束、历史 | 版本化目标与目标谓词 |
| `PLAN / EXPAND` | 目标、能力集、预算 | DAG 或子图 |
| `RESOLVE` | 子目标与当前本体、候选对象 | 版本化能力、实体和资源绑定 |
| `VALIDATE` | 调用参数、前置条件、新鲜度 | ready 或明确阻塞原因 |
| `READY_QUEUE` | 前驱验证、资源兼容性、任务预算 | 一组可并发候选 |
| `PERSIST_ATTEMPT` | 当前目标和保护版本、调用草案 | 冻结的调用标识、幂等键和 outbox |
| `SUBMIT` | 已持久化 outbox | 接收、拒绝或需对账 |
| `WAIT` | 执行句柄及依赖事件 | 新状态或待唤醒条件 |
| `VERIFY` | 终态、效果谓词、证据 | 三值结论及归因 |
| `COMMIT` | 目标版本与通过验证的效果 | 提交进度或完成任务 |
| `RECOVER / REPLAN` | 已知失败、未决效果、影响范围 | 观察、询问、继续、受控重试或安全停止 |
| `FENCE_AFFECTED / CANCEL` | 已摄入的中断及其范围 | 旧分支派发隔离、取消 outbox |
| `RECONCILE / REOBSERVE` | 原调用、终态、S0 实测及世界观测 | 已对账的轨占用和新上下文 |

### 图状态与回放

```text
GraphState {
  task_id
  goal
  goal_revision
  context_snapshot_ref
  plan_dag
  bindings: node_id → resolved binding
  attempts: node_id → [invocation_id, execution_id?, view_state]
  active_briefs: (task_id, node_id, attempt, phase_id) → frozen brief, command high-water mark, known execution
  rearm_retry: (task_id, plan_node_id, kind_id, failure) → durable counter
  leases_view: body_id → observed leases and dispositions
  pending_interrupts
  producer_cursors: (producer_id, boot_id) → highest contiguous durable sequence
  resync_checkpoints: (producer_id, boot_id, scope) → gap, new baseline, intent and body evidence
  verifications: verification_id → immutable record
  budgets: deadline, depth, attempts, parallelism, evidence_requests
}
```

- 每个分支按稳定 `node_id` 写独立状态，汇合按记录 ID 与 revision 合并。
- `execution_id` 只从明确的受理或对账映射得到。
- `leases_view` 是调度用的镜像，实际 grant 由 S0 负责。
- 图 checkpoint 打开后随 replay 恢复，物理调用仍使用先前持久化的幂等键。
- 恢复先检查中断和旧调用的状态。只有仍有效的请求才重新交给 outbox worker。
- 图状态保存引用与版本。大尺寸传感负载由有权限的证据存储按引用访问。

## 4. Planner

计划节点表达子目标以及如何判断效果，动作粒度可随能力和当前证据变化。

```text
PlanNode {
  node_id
  goal_predicate
  candidate: capability_ref | expand
  resources
  deps
  join_conditions
}
```

- `ATOMIC` 节点绑定一个可受理的局部目标。
- `PROVIDER_COMPOSITE` 节点绑定一个有明确资源、前置条件和效果的封装能力。
- `EXPANDABLE` 节点生成由 Core 管理的子图，父节点保留原效果谓词。
- 每个子图继承父节点的目标版本、限制和预算上界。
- 展开时检查环，限制深度、总时间和重试次数。预算耗尽时保留证据并停止派发该子图。
- 若存在已验证的封装能力，Resolver 评估范围匹配与可交接性。
- 当封装能力没有适用版本，或对账后效果不成立，可以评估更细的分解。
- Planner 也可以选择主动观测、询问用户、等待、结束或停在可恢复的稳定状态。

### 并行与汇合

- 从 DAG 依赖已满足的节点构造 ready 集。
- 在每个调用内核对安装和角色关系，再按解析出的真实本体资源、访问、轴、耦合域、工作区比对并行组合。资源 ID 视为不透明标识。
- 共享相机读取可并行，移动相机载体需要另行分配写权限。
- 即使写轨不重叠，共用支撑、机构或相交扫掠空间仍可能要求串行。
- 规划兼容性检查用于过滤候选，S0 在实际受理时原子确认身体资源。
- 同一物理交互要求闭环同步时，由一个封装调用持有完整的协调范围。
- 汇合点读取前驱的验证结论，检查持续条件和交接令牌是否仍有效。
- 分支可以在屏障等待，身体的稳定状态继续由 S0 管理。
- 局部中断按资源、依赖和目标范围传播，独立分支可以在兼容性仍成立时继续。

## 5. Context Manager

| 上下文 | 内容 | 失效条件示例 |
|---|---|---|
| World | 实例、关系、姿态、可见性、作用区域 | 遮挡、跨场景、校准变更、关系改变 |
| User | 当前目标、限制、纠正、需澄清内容 | 用户新版本覆盖或权限变化 |
| Body | 本体 profile、传感可用性、健康、所有权和保护代号 | 新 S0 epoch、传感异常、控制权变更 |
| Capability | 信任来源、能力定义、版本、健康和支持范围 | 服务更新、卡片摘要变化、提供者失联 |
| Progress | 已受理和已完成的节点、效果、未决中断 | 当前计划修订或持续条件失效 |

- 事实记录保存来源、采集时间、适用域、置信度和新鲜度。
- 时钟域不一致时比较已校准的映射及其误差。映射不足时请求同域的新观测。
- 实体引用带场景范围。转换到新场景前重新绑定。
- 语义关联和空间关联分别记录，便于定位错物是理解错误、跟踪错误或执行偏离。
- 高频遥测通过摘要或有界窗口上报，Verifier 可按需读取原始证据。
- 上下文冲突保留两个来源和时序，由证据规则决定能否用于派发。

## 6. Policy Registry、Resolver 与 Tool Interface

### Policy Registry

- 保存提供者身份、健康、支持 profiles 与发现的 Capability。
- 用提供者、能力 ID、revision、摘要和策略版本标识一个可重放定义。
- 注册时冻结卡及其嵌入 schema 的依赖闭包。引用只可在嵌入根内解析或使用本地可验证的内容摘要包。审查空间参数和输出在各允许分支都带参考系与单位，非空间向量由各卡自行声明。
- 动态刷新发现快照。运行中调用保留原定义及来源。
- 本体或传感组合变化时重新计算可选能力。
- 保存卡内版本化证据选择器及其摘要。注册时按本体的轴角色、实际被测资源、类型和精确量程逐通道匹配；同版选择器定义冲突、或对端缺少所需元数据时阻塞该绑定。
- 未知或无法评估的必要语义使该候选退出可派发集。

### Resolver

1. 以效果谓词覆盖子目标并筛选可用版本。
2. 按空间、语义和约束把意图绑定到当前场景的具体实例。
3. 检查目标与排除对象的区分证据、新鲜度、参考系和单位。
4. 绑定每个角色到该身体修订的具体资源。按 `generic/mounted_on@1` 查末端的 `parent_resource_id`，避免把另一执行的末端误绑给本臂。
   对必需的证据前置条件，先解析首选流，再按卡片允许的路径取证。代理或绝对物理量阈值需有可验证的 `validation_record_ref`；Resolver 按真实单元、角色所绑定的资源、输入通道、标定／模型修订及当前工况核验，传给 Executor 留存。
5. 核对每个 `DEPEND`、`TAKEOVER` 的前序令牌、实际处置和依赖者。逐调用合格后再比较并发资源和访问，S0 注册依赖并做最终准入。
6. 固定能力引用、原始签发和截止时刻，按该卡 `parameter_schema` 校验参数并生成调用。`EXPANDABLE` 在图内展开，`PREDICTION` 只走预测 profile。

### Tool Interface

| 能力来源 | 模型可见内容 | Gate |
|---|---|---|
| Registry 发现 | 通用描述、参数 schema、效果与资源角色 | 参数、授权、freshness 和派发前 fencing |
| Core 原生查询 | `observe`、`query_context` 和记忆读取 | 证据引用权限与读取范围 |
| Core 原生协调 | `ask_user`、`wait_barrier`、受控记忆写入 | 中断状态、版本和 provenance |
| 可选 S0 工具 | `request_body_mode` | profile、许可动词、scope、时限与保护代号 |

模型只提出参数与行动建议。工具副作用由 Executor 或受控的原生操作执行。
可选预测接口用于离线评估或回放，输出保持在预测通道。

## 7. Executor 与中断

### 派发、回执与协调

- outbox 持久保存键、冻结报文、`issued_at` 与绝对 `start_deadline`，发送和重投沿用原内容。
- 本地 worker 复核目标版本与冲突隔离。服务端认证后先按摘要和调用 ID 查重，首次创建原子登记预分配的执行 ID，再进入准入与预留。
- inbox 可记录乱序事件，旧游标只推进到连续且已持久处理的序号。遇到超出保留期的缺口，单独持久化重同步检查点并冻结受影响 outbox；找回缺失意图或取得用户新的确认、处理新段事件并完成身体对账后才解封。
- 创建回执丢失先查 `invocation_id`。`PENDING` 继续等原调用，`REJECTED` 记录拒绝，`ADMITTED` 查询原执行。`ABSENT` 只有在截止已过且重新读取的权威历史覆盖发出窗口后才可排除迟到启动。
- 两个核心 GET 均带 `core_evidence`，核对当前每轨 owner、grant、依赖者、稳定性、保护与两种 epoch。无证据、范围不全或世界效果不明时继续隔离或补证。
- 取消必须携带独立幂等键。不同键合并到同一执行的获胜记录，只有终态先于首次取消受理才记 `TOO_LATE`。
- 接收终态时核对 S0 认证的身体／执行、完整授权历史及 `acquired_resources`；处置逐 ID 唯一且与最终 owner、转移接收方及新代际匹配，`outputs` 经固定 `result_schema` 检验。
- `FAILED + ACCEPTED` 的未结清资源继续隔离，已独立结清的资源按 S0 历史处置。解封须从核心证据核验绑定原故障和相应资源的恢复回执。`COMPLETED` 需要完整处置及实测稳定。

阶段开始时 Executor 以冻结的 invocation、卡片修订与本体资源机械绑定子句，按部署登记校验参数。缺失必需绑定或冲突则 BLOCKED，不发简报或调用。简报和调用一次持久提交；先推简报，再复核修订围栏、原截止及 epoch 后派发，无须等待 Monitor。发送简报不确认，不因超时重传；按部署固定周期刷新相同摘要与 ID，已受理后追加执行句柄。完成、取消或取代时发一次 END／REVOKE 并停刷。S2 重启按原调用对账后恢复有效阶段刷新，对已结束的阶段发 END。

Inbox 按消息类型分流。观测引用进入 Context，供 Verifier 与 Planner 取证。连续流照常处理；离散派生观测与 Event 共用发布者持久游标，先入原始话语再处理引用它的中断。回放缺口沿用 `resync_checkpoint`。每段话语保留认证状态，是否成为任务输入由 S2 按身份和授权决定；追加目标修订只封住受影响分支。

Event 一律进入中断处理。先按检测层、基线 rule_ref 及意图状态分流：对于 RULE 命中的确定性基线且 intent_status=UNKNOWN，phase_contexts 仅供归因。只要 Monitor 持有该身体的本地阶段记录（含保留期内已到期的记录），就必须携带上下文。只有无记录且无已知执行时才可使用双空例外，还须核对已登记的基线规则、空失败列表、保护引用及非空资源范围。无论有无上下文，S2 均先冻结该身体的待派队列，直到获得 S0 独立保护回执；以回执实际资源及当前所有权选择受影响的执行和 outbox 项，实施 CANCEL_AFFECTED 并解封已核实无冲突的分支。历史引用不能单独触发取消。

其他中断按通用规则处理：引用已结束阶段或旧目标的部分仅保留历史，仍须核对当前实际保护。受影响集合取 affected_execution_ids 与 phase_contexts 解析结果之并集。按 invocation_id 查本地 attempt，句柄缺失用 D8 向 S1 只读查询；未受理则撤下 outbox 并封住 attempt；未决保持隔离直至对账。无调用的屏障以 (task_id, plan_node_id, attempt) 封住节点及依赖分支。按 (brief_id, clause_id) 唯一关联阶段上下文中的失败子句，再定位 attempt 与重试计数。保护请求对应 CANCEL_AFFECTED，纯复核为 REEVALUATE。

收到 `monitor/required_clause_unarmed` 后，按缺失流的新鲜证据、变更的能力／参数或子句集决定重规划。只有 GRACE_EXPIRED 可按批准的 `rearm_retry_policy_ref` 同条件有界重试；按 (task_id, plan_node_id, kind_id, failure) 持久计数，跨 attempt 和进程重启累计。UNSUPPORTED 或 REJECTED 不作同条件重试。预算用完或无可行变化则节点 FAILED，Planner 重规划或经 Adapter 请求用户介入。重派先依 D10 对账与 S0 重新受理，再用新 attempt 和新简报。

### 中断路径

1. 事件摄入器在基础模型调用之外接收中断，并按 producer、boot、sequence 去重。
2. 联结中断、执行与保护范围，将受影响分支标为禁止派发。
3. 用户纠正经任务与身份范围关联后递增 `goal_revision`。
4. 将受影响运行调用的取消请求写入 outbox。对于在途创建，按原调用 ID 对账。
5. 读取 S0 实测、保护回执及资源处置，刷新当前世界观测。
6. 以前一版本产生的回执继续补齐审计，以当前版本决定是否恢复或重规划。

Monitor 的本地保护可以先于、晚于或独立于 S2 收到事件。
Core 不等待慢速推理返回才隔离执行。
受影响节点已有结果时，Verifier 仍可记录部分效果和恢复所需证据。
任何过期目标的成功结果均不推进新目标进度。
对于新旧目标共有且已证实的效果，可由当前版本依据新鲜证据重新评估。
保护等级、解除权限与模式请求由本体侧设计给出。[S0 与 Monitor](../../docs/design/s0-and-monitor.md)

## 8. Verifier 与进度

| 检查 | 证据 | 常见未知原因 |
|---|---|---|
| `accepted` | `INVOCATION` 主题可对应明确拒绝（FALSE）或未查明受理的尝试（UNKNOWN），使用原调用 ID | 创建回执缺失或查询仍为 PENDING |
| `terminated` | 终态及适用的稳定与隔离回执 | 存在取消受理但尚无本地确认 |
| `effect_holds` | 目标谓词与可信实测、场景身份或效果证据 | 遮挡、参考系不一致、证据过期 |
| `intent_satisfied` | 当前目标、版本与子目标验收条件 | 用户目标未确定或纠正未完成绑定 |

- 每一问使用 `TRUE`、`FALSE` 或 `UNKNOWN`。
- `SUCCESS` 需要适用检查都有足够证据，引用有效目标版本。
- `FAILED` 用于有可复核反证或明确拒绝的结论，记录可判定的失败归因。
- `UNKNOWN` 触发取证、重观察或询问。缺少效果证据时结合对账和风险决定是否重试。
- 相机清楚显示目标仍在起始位置，足以反证已离开起始位置的声明。
- 视角被遮挡且无独立接触或位置证据时保留 `UNKNOWN`。
- Verifier 绑定评估器版本和证据引用。复测产生新记录并引用被替代记录。
- 使用转换值或代理得出结论时，按实际观测的来源、版本、独立取证的接触条件和采集时间复核批准记录。缺失、过期或作用域不同的记录不能支撑该判断。
- 进度提交检查目标版本、节点 revision、验收谓词，以及持续交接状态的有效性。
- 计划完成后按整个任务验收一次，避免历史节点都已通过而当前任务效果已失效。
- 四问源自参考架构的执行闭环。[Envisioning Agentic Robotics §2.2](https://arxiv.org/html/2611.18359v1#S2.SS2)

**M09 · 缺测与任务清单。** 深度样本无效时保存有效位、来源与采集时刻，位置谓词为 UNKNOWN。只有从已批准的独立路径取得新鲜定位证据才可继续。无效读数不得填作空间原点。

对于多对象任务，Context 将当前修订的每个实例与应达目的地、验收谓词、当前证据及未决状态关联。加入、移除或替换条目要有权威输入和修订记录。Verifier 逐项复核；有反证时记录 FAILED，缺少证据的项保持 UNKNOWN。已结清项若仍有新鲜证据可复用；全部必需项结清后才可提交整单成功。

## 9. Memory

- Episode 保存目标版本、实体绑定、尝试、事件、已验证事实、纠正和进度。
- Session 保存可修订的环境线索、经确认的用户偏好和仍有效的本体信息。
- 每次写入包含对象范围、来源或证据引用、时间、置信度和修订/失效规则。
- 旧观测可以作为历史证据。当前引用须重新检查时间、场景和校准。
- 不充分证据可留下明确的不确定状态，但不会直接提升为确定的用户偏好或世界事实。
- 新事实可替代旧事实，历史仍维持可追溯性。
- S1 接收经过授权的调用切片与短期引用，自有推理状态随调用生命周期释放。
- S0 维持状态可跨调用存续，经控制回执持有。任务与长期记忆由 S2 管理。

## 10. 持久化记录和故障恢复

### 写入顺序

```text
task transaction:
  read current goal_revision and node state
  compare against validated proposal
  persist frozen phase brief and frozen invocation, issued_at, start_deadline and idempotency key in outbox
  commit

send worker:
  reload fencing state and open execution references
  push frozen phase brief without waiting
  recheck fence, deadline and epoch; submit immutable payload with the recorded key
  record receipt or mark the view UNKNOWN

terminal ingest:
  write execution revision and its evidence references
  schedule verification for an immutable subject
  commit verified node progress conditional on current goal_revision
```

- 阶段简报与调用在同一事务冻结；先推后派，存活时周期刷新，终止时停刷。
- 发送到网络之后出现的中断由 S0 保护代号、S1 取消和原调用对账处理。
- Worker 恢复时保留旧尝试身份。只有新的物理尝试生成新键。
- 持久的终态与新鲜的物理状态是两份记录，更换场景或本体后重新观测。

### 预算与告警

预算覆盖推理、能力展开、执行等待、补证和恢复。父任务有总截止，同一分支按剩余预算分配子调用。
记录排队、受理、执行、取消确认、证据刷新和验证提交的分段时间。
同一可重复场景对比正常链路与断连、乱序、遮挡、校准修订和失效令牌。
持续不可用的资源留在对账视图，给宿主报告受影响范围及当前身体状态。
本地停止或保持经权威回执确认后，Core 才对外呈现相应的物理状态。

## 11. 评审场景与验收

| 场景 | 应观察到的 S2 结果 |
|---|---|
| 替换宿主适配器 | 同一 Core API 提交任务，取消与进度含义一致 |
| 替换策略提供者 | 可发现并按通用字段绑定能力，无需改写图节点 |
| 单个基础模型调用阻塞 | 中断仍被摄入并隔离受影响派发，S0 保护独立生效 |
| 零回执创建超时 | 按原 invocation 对账，无重复物理派发 |
| 并发分支争用同一轨 | 仅符合兼容条件的调用获准，另一分支等待或改计划 |
| 迟到的旧目标成功 | 审计记录完整，当前目标版本不前进 |
| 终态证据存在但场景遮挡 | 保留 `UNKNOWN` 并申请补充观测 |
| 子图预算耗尽 | 保留已验证效果和占用状态，采取允许的恢复原因 |
| 可选模式 profile 不可用 | 任务继续使用 S1 主路径，或报告缺少必要能力 |

评审可用单臂、纠错与并行汇合场景交叉检查资源时序。
执行阶段应分别验证客户端和独立提供者对同版契约的互操作性。
[走通示例](../../docs/design/walkthroughs.md) · [协议 v1](protocol-v1.md)

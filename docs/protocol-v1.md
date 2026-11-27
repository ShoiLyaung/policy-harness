# Policy Interface Protocol v1 草案

本文定义跨组件对象、状态转换、资源交接和可选 profiles，作为双方独立实现的评审依据。

## 验收清单

- [ ] 每种公开对象均给出字段、版本语义和边界条件。
- [ ] 对账覆盖受理回执丢失、取消竞争、资源处置和三值验证。
- [ ] 本体、能力和提供者各自可扩展，资源写权限由 S0 仲裁。
- [ ] 执行、预测、有界模式和事件 profiles 有明确的所有者与作用范围。
- [ ] I1–I9 与 D1–D10 均可追踪到设计条目。

## 1. 范围与分层

协议由独立契约版本定义。S2 发现能力并创建调用，S1 受理后申请身体资源，S0 裁定控制写权限。
S1 先记录受理，再按授权执行，结束后附带运行证据和资源处置。
Verifier 使用新鲜观测检查效果，Harness Core 据此提交进度。
外部 Real-time Event Monitor 向 S2 发布事件，并可经独立本地通道向 S0 发保护信号。
参考架构区分观测快照、能力、调用记录和证据四类契约。[架构约束](../../README.md) · [执行契约](https://arxiv.org/html/2611.18359v1#S3.SS3)

| Profile | 责任端 | 用途 |
|---|---|---|
| `core-execution` | S1 公开、S2 消费 | 健康、发现、调用、查询、取消与对账 |
| `prediction` | S1 可选 | 离线评估、回放和仿真调试 |
| `body-modes` | S0 可选 | 有界模式请求、状态和回执 |
| `monitor-events` | Monitor 发布、S2 订阅 | 观测事件、纠正和中断；S0 发布保护应用回执 |

表中端点与传输是评审提案。对象的 2020-12 Schema 与示例独立于 HTTP 绑定。
[公共对象定义](../contracts/v1/schemas/common.schema.json) · [执行中的消息样例](../contracts/v1/examples/execution.running.json) · [HTTP 绑定占位](../contracts/v1/openapi.yaml)

## 2. 公共形状

下文带 `?` 的字段为可选，条件性必填用正文说明。每个独立报文有 `protocol_version`。
嵌套对象沿用报文版本。对象字段默认封闭，显式开放的负载由能力或 profile 的配套 Schema 约束。

| 类型 | 字段与用法 |
|---|---|
| `Id`、引用 | 非空无空白的不透明字符串，按服务、场景或部署范围解释。引用读取仍检查授权。 |
| `Timestamp` | `t` 为非负整数纳秒。`clock_domain` 定义原点，`uncertainty_ms?` 声明误差。比较异域时间需要经过已知误差的映射。 |
| 毫秒时限 | 正整数。启动等待、运行时限、停止和模式持续时间各自计时。 |
| 空间量、`FrameRef` | 长度、角度、坐标、姿态和区间携带参考系与单位。坐标解释与实际校准修订一致。 |
| `Observation` | `observation_id`、`captured_at`、`source`、`frame_id`、`units`、`calibration_rev`、`payload_ref`。 |
| `EntityRef` | `entity_id`、`scene_id`、`grounding`、`observed_at`、`source`、`attributes`。空间 grounding 带 frame 和 units。 |
| `PredicateRef` | `id` 形如 `ns/name@ver`，`args` 传入版本化谓词的参数。 |
| `ResourceBinding` | `resource_id`、`role`、`access`。角色对应 Capability 的资源声明，资源对应当前本体。 |
| `BodyRef` | `body_id`、`profile_revision`。受理后绑定固定版本。 |
| `CapabilityRef` | `provider_id`、`capability_id`、`capability_revision`、`schema_digest`。 |

`grounding` 支持 `mask_ref`、`bbox`、`point_2d`、`pose_3d`，有效类别由能力声明。
身份绑定先用场景和观测来源缩小范围，再按空间证据排除干扰对象。
`grounding` 至少包含一个定位条目。`bbox` 和 `point_2d` 的单位为 `px` 或 `normalized`，`mask_ref` 使用 `px`。`pose_3d` 含 `xyz`、`quaternion_xyzw`、`frame_id` 和单位 `m`、`cm` 或 `mm`。
位姿中的长度单位用于 `xyz`；旋转使用相对该参考系的无量纲单位四元数，接收端检查范数。归一化图像坐标按标定的视场解释。
`source` 含 `id` 和 `boot_id`。S0 重启或采集域变化时重新检查新鲜度。
`DataMap` 用于属性、观测元数据和命名约束。`Invocation.params` 与 `Result.outputs` 是提供者对象，分别交给冻结卡的 `parameter_schema` 与 `result_schema` 做第二次校验。封套结构通过后仍须完成这一步。
已声明为计数的数值数组可以直接使用。空间字段及空间数组的每个元素须由卡片声明带 `frame_id` 和 `units` 的类型。坐标框记录左上角 x、y 和正的宽高。
`ReasonCode` 使用小写 `namespace/name`。`ProtocolVersion` 接收 `1.<minor>.<patch>` 形状，兼容性仍由 profile 协商决定。

## 3. 发现对象

### BodyProfile

| 字段 | 语义 |
|---|---|
| `body_id`、`profile_revision` | 固定资源、传感器或控制 profile 的版本 |
| `resources[]` | `resource_id`、`kind`、`axes[]`、`axis_roles?`、`coupling_domain?`、`parent_resource_id?`。可选轴角色表将语义角色映射到本资源的实轴，父引用指向同一身体修订的安装资源。 |
| `compatible_combinations[]` | `combination_id`、`bindings[]`、`conditions[]`，表述同时受理的条件 |
| `sensors[]` | 必填 `sensor_id`、`resource_id`、`information[]`、`available`。可选 `frame_id`、`calibration_rev` 及下列测量元数据。 |
| `s0_profiles[]` | `profile_id`、`mode_class`、`scope_kinds[]`、`params_schema`、`allowed_verbs[]`。空动词表表示只供本地控制路径使用。 |
| `limits` | `max_mode_duration_ms`、`max_apply_within_ms`、`constraints`。实时上限与可行性由 S0 执行。 |

| 可选传感字段 | 解释与校验 |
|---|---|
| `measurement_method` | `DEDICATED_SENSOR` 为直接传感，`ACTUATOR_CURRENT_PROXY` 为独立电流代理，其他值为 `MODEL_ESTIMATE`、`UNSPECIFIED`。`quantity` 指被观测的量，原始编码的单位由通道单独声明。 |
| `sensing_location`、`contact_localization` | 流级字段适用于该流的全部通道。测量位置可为 `CONTACT_SURFACE`、`ACTUATOR_AXIAL`、`JOINT_TORQUE`、`UNSPECIFIED`。布尔值为假时，评估器不能由该流给出接触坐标。需要定位时另行绑定具有空间证据的观测。 |
| `channels[]` | 有序通道含 `channel_id`、`quantity`、原始 `units` 和闭区间 `range{min,max}`，可带 `raw_type`（`INTEGER` 或 `NUMBER`）、`measured_resource_id`、`axis_id`。通道 ID 在流内唯一，最小值不得大于最大值，整数编码要求整数端点。`count` 表示无量纲计数。 |
| `channels[].resolution?` | 标量分辨率只包含正 `value` 和 `units`。力幅值和电流分辨率均不带参考系。若资料值尚未实测，可留在带来源的限制说明中。 |
| `channels[].calibration_model?` | `LINEAR` 按 `y = a·x + b` 将本通道原始值换成 `output_units`。`a` 是非零斜率，`b` 是截距，`revision` 和 `source` 标识版本与出处。`fit` 可记录仪器、实测 `r2` 和严格下界 `r2_min`。模型参数均为标量。 |
| 模型来源与空缺 | 有系数时状态为 `THIRD_PARTY_MEASURED`、`VENDOR_DECLARED` 或 `SITE_MEASURED`；可用 `validation_record_ref` 指向模型的工况批准记录。`UNCALIBRATED` 仅含状态。严格下界须满足 `0 ≤ r2_min < 1`，同时给出的 `r2` 须大于它。 |
| `rate` | 传感器更新率本身按 `DECLARED`、`MEASURED` 或 `UNSPECIFIED` 记录；前两者须给出正 `hz`，后者省略 `hz`。 |
| `rate.reference_observations[]?` | 接口观测记录 `kind`、`value`、`units`、`context`、`source` 和测量来源 `THIRD_PARTY_MEASURED` 或 `SITE_MEASURED`，近似值可带 `approximate`。`LOOP_RATE` 使用 Hz，`COMMAND_TO_FIRST_READING` 使用 ms。这些记录独立于设备本身的 `rate.status`。 |
| `calibration` | `required`、`preconditions[]` 和 `procedure_ref?` 描述设备校准流程。空载校零与逐通道的单位转换分别留证；执行校零不能生成未测的斜率。 |
| `caveats[]`、`spec_source` | 限制说明含 `code`、`detail` 和可选来源 URI `source`。资料来源记 `document`、`version`、`section`、`retrieved_at`、`accessed`、`access_note?`，可与外部标定模型的来源分别核查。 |
| `validation_status` | `DATASHEET_DECLARED` 表示资料声明，`NEEDS_VALIDATION` 表示待验证，`VALIDATED` 表示已在规定工况验证。当前可用性、样本有效性和代理用途的验证记录分别核对。 |

旧档案可沿用四个必填传感器字段。缺失的测法、位置、定位能力或标定视为未知。Resolver 将资源与这些条件逐项匹配，使用物理单位的阈值还须核实相应通道和模型的适用范围。
每帧保留原始值和实际 `calibration_rev`。该修订可追到有序通道的模型版本、未标定标志及适用的校零记录。运行中更换标定后，新观测引用新修订，历史观测仍按采集时的映射解释。

通道有效被测资源取 `measured_resource_id`，省略时取传感器的 `resource_id`。两者均须在同一本体修订中可解析。声明的 `axis_id` 必须属于有效被测资源的 `axes[]`。`ACTUATOR_AXIAL` 和 `JOINT_TORQUE` 通道必须有轴。独立 `SENSOR` 可保留空轴表：测量其他部件的轴时显式指向该被测资源，独立感测单元或无驱动轴的测量分量可用 `channel_id` 标识并省略 `axis_id`。

注册器通过受信本体适配器的 `axis_roles` 核对传感器接线。证据 profile 可规定有序通道、通道到轴角色的映射、原始类型和精确量程。对要求全轴覆盖的 profile，角色表须将每个通道映射到有效被测资源上互异的实轴，且覆盖该资源全部预期轴。错轴、重轴、缺轴或量程不符时，注册器拒绝该能力与本体的绑定。Resolver 对本次绑定和修订再次检查；不得靠 ID 拼写猜测轴，也不得用预设常数归一化不相容的样本。

资源种类为 `MANIPULATOR`、`END_EFFECTOR`、`TORSO`、`SUPPORT`、`SENSOR`。
可驱动资源映射到轴。纯传感器写轴为空。
注册时检查资源 ID 唯一、父引用存在、安装关系无环，再解析轴别名与耦合域。`generic/mounted_on@1(child_role, parent_role)` 以**单个调用**的角色绑定查表。固定在不同承载资源的部件即使属于同一耦合域，也不能互换使用。
Resolver 逐调用验证关系后，再用实际 `(body_id, resource_id, access)`、映射轴和实测通行条件匹配并发组合。相容的附加共享观察可以加入；同一组物理资源在两个调用间交换绑定也须重新检查各自的关系。资源 ID 的字母前缀不参与判定。
每个调用的绑定须覆盖该卡全部必需角色，额外绑定仅可来自它已声明的可选角色。身体组合匹配允许省略无争用的共享观察作比较，但不能扩大单次能力卡的作用域。
[S0 与 Monitor](../../docs/design/s0-and-monitor.md)

### Capability

| 字段 | 语义 |
|---|---|
| `capability_id`、`capability_revision`、`provider_id`、`policy_version` | 唯一发现及运行版本 |
| `schema_digest`、`description` | 内容绑定与模型可读描述 |
| `interaction` | `EXECUTION` 或 `PREDICTION` |
| `parameter_schema`、`result_schema` | 参数和结果形状，按能力版本固定 |
| `body_requirements` | `resource_kinds[]`、`required_profiles[]`，表达本体资格 |
| `semantics` | 可供 Resolver 解释的 `SemanticSpec` |
| `limits` | `max_runtime_ms`、`start_within_ms`、`safety_profiles[]` |
| `cancellation` | `strategy`、`max_quiesce_ms`、`fallback_profile` |
| `action_schema?` | 预测或动作空间形状。`PREDICTION` 必填。 |
| `extensions?` | `x-` 前缀的提供者元数据。Core 透传。 |

取消策略为 `STOP_AND_HOLD`、`RETRACT_SAFE`、`FINISH_SEGMENT`。
能力内的收尾策略受更高优先级的本地保护和 S0 仲裁约束。
描述便于推理，结构化字段和实测状态决定受理。
各嵌入字段（`parameter_schema`、`result_schema`、`action_schema`、`params_schema`）各有自己的 2020-12 解析根。片段引用只在该根内解析；跨文档引用采用 `urn:sha256:<64位摘要>#/<片段>` 或该摘要的整包根，注册时比对制品字节的 SHA-256，并离线解析传递依赖。
注册器检查 `$ref`、`$dynamicRef`、局部 `$id` 和锚点的实际解析目标，拒绝逃出固定内容的基址、可变远程 URL、缺失包和未声明的词汇。运行时只读已验证的闭包。
注册器审查每个空间输入、输出及动作字段；可达分支都要使用有参考系、单位的公共形状或等价强类型。允许 `{x,y}` 裸坐标或无法界定空间含义的控制卡不能登记。`schema_digest` 固定卡中的引用，再经内容摘要固定其依赖。
`schema_digest` 为 `sha256:` 加 64 位小写十六进制。以去除 `schema_digest` 的整张能力卡为输入，对确定性 UTF-8 紧凑 JSON 计算 SHA-256。跨语言规范化采用 RFC 8785 的成员排序、数值及字符串序列化；示例卡的数值均为小整数。[RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)

### SemanticSpec

| 字段 | 语义 |
|---|---|
| `temporal_form` | `EVENT`、`TRANSIENT`、`SUSTAINED`、`DELIBERATIVE`、`IDLE` |
| `composition` | `ATOMIC`、`PROVIDER_COMPOSITE`、`EXPANDABLE` |
| `resources[]` | `role`、`access`、`required`、`kind` |
| `information[]` | `kind`、`source_role`、`required`、`max_age_ms?` |
| `contact` | `regime`、`payload` |
| `grounding` | `target_params[]`、`accepted_kinds[]` |
| `preconditions[]` | `PredicateRef`，派发前须能够求值 |
| `effects[]` | `predicate`、`evidence_spec`，指定效果所需证据规则 |
| `state_left[]` | `role`、`disposition`、`mode_class?` |
| `expansion_hints?[]` | 仅用于 `EXPANDABLE`，每项含 `node_id`、`goal` 和 `depends_on[]` |

信息种类为 `VISUAL_SEMANTIC`、`POSE`、`FORCE_TACTILE`、`PROPRIOCEPTION`、`TASK_CONTEXT`、`REFERENCE_STANDARD`。
`PredicateRef.args` 的 `$.` 路径引用已校验的调用参数。其余字符串按已注册签名解释。`generic/mounted_on@1(hand, arm)` 的实参是角色名。`generic/resource_retention_valid@1(resource_id)` 检查资源；`generic/retention_valid@1(entity_id)` 检查对象。
需要此类接触证据的能力将 `generic/contact_evidence_available@2(source_role, primary, fallbacks)` 列为必需前置条件。三项按序放入现有 `PredicateRef.args`，随卡的摘要冻结。注册器检查角色、签名和字段。同一提供者发布的同一版本化首选 profile ID 必须始终对应相同的选择器。

| 参数 | 求值规则 |
|---|---|
| `source_role` | 解析到本次调用的具体资源，与同角色的 `information` 条目及信息类别对应。多个证据角色分别求值。 |
| `primary` | 内联 `profile_id`、`resource_kind`、`information_kind`、`measurement_method`、`sensing_location`、`contact_localization`、`available`、`quantity`、`raw_units`、`raw_type`、`raw_range` 和有序 `channel_ids`。在同一条流中逐通道比对。驱动轴向或关节力矩流还须提供 `channel_axis_roles`，映射的键集恰等于通道集合。无轴感测单元可省略映射。样本另须通过时效、有效位及任务用途检查。 |
| `fallbacks[]` | 每项列出版本化 `profile_id`、所需 `input_kinds`、`validation_status` 和条件必填的 `validation_record_ref`。空列表表示只接受首选路径。 |

原始流的 `information.required=false` 允许整条证据规则使用合格候补，规则本身仍必须满足。结构不相容的已声明首选流在登记时拒绝。首选未装备、临时失效或质量不足时，只评估卡中明确列出的路径，并检查策略是否支持对应的缺测掩码。候补必须标为 `VALIDATED` 且有适用记录。没有合格路径则阻塞派发，执行后的效果证据不足记 `UNKNOWN`。客户端凭卡内选择器和协商的本体档案即可作结构判定。

**使用绝对阈值或代理的批准范围。** 绝对物理量阈值从实际通道的匹配模型读取 `validation_record_ref`；代理从已验证的候补项读取该引用。S2 在部署的只读验证记录库解析不可变引用，核验受信签发者、批准用途、有效期及撤销状态，再比对实际单元标识、本体修订、绑定资源、传感器／通道、流的 `calibration_rev`、转换模型修订、接触工况和有效量程。代理批准还须覆盖相应代理 profile 修订及其全部输入；没有物理量模型的输入明确记为不适用。
S2 用独立观测或已确认的工装约束识别接触工况，将所选路径、工况依据和批准引用记入执行证据。S1 将同一引用传给 S0，S0 在本地启用阈值或代理守卫前复核绑定和记录。Verifier 按观测的采集时刻、版本和工况独立核对，随结论保留批准引用。流级状态、拟合来源或论文引用均不能单独授权。记录缺失、失效、工况不明或作用域不符时，该用途不可用。未标定通道不能用于绝对物理量阈值。
`source_role` 可以指身体资源角色，也可指调用切片中的 `invocation` 或版本化标准 `reference`。引用无法解析时按缺失输入处理。
`contact.regime` 为 `NONE`、`MAKING`、`SUSTAINED`、`CONSTRAINED`、`BREAKING`。
`contact.payload` 为 `NONE`、`ACQUIRE`、`CARRY`、`RELEASE`。
预期交接 `disposition` 为 `RELEASED`、`KEEP_MAINTAINED`、`TRANSFERRED`、`RECOVERY_REQUIRED`。`KEEP_MAINTAINED` 要求 `mode_class`。

- `ATOMIC` 受理一个局部行为。
- `PROVIDER_COMPOSITE` 对一组局部行为只公开一个受理范围、结果与控制边界。
- `EXPANDABLE` 向 Planner 提供分解入口，最终派发前由 Core 展开。
- 必需的空间信息、传感或谓词不可用时，Resolver 将该候选留在阻塞状态。
- 对于共享的维持状态，声明 `DEPEND`、进入谓词和预期退出处置，随后解析实际令牌。
- `state_left` 是能力承诺，具体调用以 Result 中可对账的处置为准。

## 4. 调用和结果

### Invocation

| 字段 | 语义 |
|---|---|
| `invocation_id`、`idempotency_key` | 调用尝试的稳定标识与重复投递判据 |
| `issued_at`、`start_deadline` | 发送方首次签发的时刻与同一时钟域中的绝对启动截止。随请求摘要一起冻结。 |
| `task_id`、`goal_revision`、`plan_node_id`、`attempt`、`parent_node_id?` | 任务内来源与尝试关联 |
| `capability_ref`、`body_ref` | 调用和资源解释的固定版本 |
| `params`、`bindings[]` | 参数及已解析的身体资源 |
| `targets[]`、`forbidden_targets?[]` | 场景内目标与应排除的实例 |
| `observation_refs[]` | 可复核的观测输入 |
| `timeout` | `start_within_ms`、`max_runtime_ms` |
| `safety` | `profile_id`、`expected_protection_epoch`、`constraints` |
| `handoff_refs?[]` | 已维持状态的引用，按具体资源、令牌和代号检查 |

每项 `DEPEND` 或 `TAKEOVER` 必须在 `handoff_refs` 中找到与身体、具体资源、模式、对象和有效代际匹配的令牌。S0 在原子准入时登记所有依赖；缺一个令牌就不激活整组授权。

发送方冻结 `issued_at < start_deadline ≤ issued_at + start_within_ms`。模式请求用 `apply_within_ms` 代入同一关系。时间戳以纳秒表示，毫秒预算须先换算。S0 在真正激活或切入时，用有误差上界的时钟映射比较：只有本地当前时间的可能上界严格早于截止的可能下界才可启动。时钟不可比较或已迟到则拒绝激活。重投、排队、重启均沿用原截止。`max_runtime_ms` 从实际启动起由 S0/S1 本地计时。

### Execution

| 字段 | 语义 |
|---|---|
| `execution_id`、`invocation_id`、`body_ref` | 已受理执行与原调用关联 |
| `state`、`revision` | 执行账本状态和单调更新号。每次 GET 的实时证据另有采集时刻。 |
| `core_evidence` | core-execution 必返的 `CoreEvidence`，获取当前 S0 所有权、保护和停稳证据。 |
| `admitted_at`、`started_at?`、`updated_at`、`terminal_at?` | 状态的时间与时钟域 |
| `progress?` | `phase`、可选 `fraction`、`observed_at` |
| `leases[]` | `resource_id`、`role`、`access`、`execution_id`、`controller_epoch`、`generation`、`expires_at` |
| `cancel` | `state`、`requested_at?`、`accepted_at?`、`completed_at?` |
| `result?` | 终态要求结果和 `terminal_at`，`leases` 为空，`result.terminal_state` 与 `state` 一致。 |

`RUNNING`、`STOPPING`、`SUCCEEDED` 和 `CANCELED` 要求 `started_at`。`ADMITTED` 阶段仅已受理。
`REQUESTED` 和 `TOO_LATE` 要求 `requested_at`。`ACCEPTED` 增加 `accepted_at`，`COMPLETED` 增加 `completed_at`。
`ACCEPTED` 可伴随启动已封锁的 `ADMITTED`、正在停稳的 `STOPPING`，或未能证明停稳的终态 `FAILED`。终态的 `controller_summary.activated` 取自该执行的持久激活记录：为真时必须保留首次激活的 `started_at`，为假时必须省略。预留 grant 也可能发生在激活前。若激活历史尚未核实，继续对账。故障取消保留 `accepted_at`，不填 `completed_at`。
`COMPLETED` 要求 `CANCELED` 或 `FAILED` 且实测稳定。`TOO_LATE` 仅记录在首次取消获准前已先行终止的 `SUCCEEDED` 或 `FAILED`。
`SUCCEEDED` 是运行时终态，表示局部条件已达成。
`FAILED` 包括运行时错误、启动或运行截止和保护等原因，可带部分效果。
`CANCELED` 携带已完成取消、控制安定与各项资源处置信息。
Verifier 单独判断效果与当前用户意图。

### Result

| 字段 | 语义 |
|---|---|
| `execution_id`、`body_ref` | 所核算的原执行和固定本体修订，独立 Result 也可复核。 |
| `terminal_state`、`reason_code`、`completed_at` | 局部终态、原因及完成时刻。 |
| `acquired_resources[]` | 本次历史上实际取得过访问的资源 ID 集合，包括登记的共享读、依赖、临时和已经归还的授权。 |
| `effects_reported[]` | `predicate`、`value`、`evidence_refs[]` 给出局部效果。 |
| `evidence` | `observations[]` 和 S0 的 `controller_summary`。摘要含 `record_id`、`source`、`captured_at`、`body_id`、`execution_id`、`activated`、`state_ref`、`stable`、`summary` 及 `resources[]`。 |
| `resource_dispositions[]` | 每实际资源一项，含 `resource_id`、`disposition`、`s0_record_ref`、`final_owner`。按处置携带 `maintained_token` 或 `recipient_owner`、`new_generation`。 |
| `quiescence` | `controller_epoch`、`protection_epoch`、`measured_state_ref` 标出收口时的权威观测；停稳判据取 `stable`。 |
| `outputs?` | 提供者发布前与 Harness 接收时均按该调用固定的 `result_schema` 校验。 |

`controller_summary.resources[]` 是 S0 认证来源的不可变账本投影。每项记录资源 ID、历次授权 `grants[{access, controller_epoch, generation}]`、处置、最终持有者 `final_owner` 和最终代际 `final_generation`，维持态还记录令牌。`s0_record_ref + resource_id` 指向其中唯一行。终态 `leases: []` 只表明本执行已无活跃租约。

跨仓契约测试和接收端都执行以下联结。JSON Schema 能检查必填、同对象重复和空集合边界；按 ID 的唯一性、集合相等与引用身份需读取实际记录。

1. 认证 S0 来源，核对 Result、Execution 与 S0 记录的身体、执行、采集时刻和实测状态引用。只有该执行的完整授权历史可作为基准。丢失轮询或请求中未绑定的可选轨都不能改变核算集合。
2. `acquired_resources`、S0 历史资源集合、处置记录的资源集合三者严格相等。各自按 `resource_id` 唯一；仅当 S0 确证从未取得任何访问时，三个集合才可同时为空。
   启动前故障也可能触发身体保护。未取得访问的轨不写入处置表；其保护范围按 S0 保护记录继续封锁，空账本不能作为清除凭证。
3. 逐资源核对 `s0_record_ref`、旧 grant 代际、处置与最终 owner。`MAINTAINED` 必须匹配令牌。`TRANSFERRED` 必须匹配接收方执行或控制 owner、已签发的新代际和实际交接；新代际须推进，旧 grant 已被隔离。
   对 `FAILED + ACCEPTED`，S0 历史中每项必须给出 `settled`。S0 根据故障范围、依赖和已有结清凭证判断该项访问：`false` 对应 `QUARANTINED`，`true` 保留已独立确证的 `RELEASED`、`MAINTAINED` 或 `TRANSFERRED`。接收端按资源 ID 将处置表与认证历史逐项比对。例如右臂未停稳时仍须保留此前已归还的相机读权；汇总的 `stable=false` 不能覆盖这项处置。
4. `RELEASED` 结束本执行的访问；`QUARANTINED` 继续封锁冲突范围。共享读的最后 owner 表示资源实际管理者。来源、身体、执行、grant 或持有者不匹配，缺项或重复时，拒绝该交接并重新对账。历史必须取自可鉴别的独立 S0 账本，仅凭 S1 同时填入两份相同摘要不足以授权。

### Verification

| 字段 | 语义 |
|---|---|
| `verification_id`、`task_id`、`goal_revision` | 可重放的验证记录与目标版本 |
| `subject_ref` | `INVOCATION` 指向被拒或受理未明的一次尝试，只允许 `checks.accepted=FALSE/UNKNOWN` 和 `verdict=FAILED/UNKNOWN`。已确认受理后用 `EXECUTION`，任务验收用 `TASK_REVISION`。 |
| `verifier_ref`、`evaluated_at` | 评估器 `id`、`version` 与评估时间 |
| `checks` | `accepted`、`terminated`、`effect_holds`、`intent_satisfied` |
| `predicates[]` | `predicate`、`value`、`evidence_refs` |
| `verdict` | `SUCCESS`、`FAILED`、`UNKNOWN` |
| `failure_attribution?`、`confidence?`、`supersedes?` | 原因、置信度与修订链 |

每个单项赋值 `TRUE`、`FALSE` 或 `UNKNOWN`。`confidence` 取 0 至 1，含端点。
`SUCCESS` 要求四问为真，至少一个谓词且各谓词为真并引证。`FAILED` 至少有一项检查为假，`UNKNOWN` 至少有一项未知。
对同时有反证与未知的情况，评估器依据反证是否足以否定当前目标给出结论。
归因可用 `GROUNDING`、`EXECUTION`、`EVIDENCE_INSUFFICIENT`、`EXTERNAL`。
现行目标、运行确已终止与及时证据都满足时提交已验证进度。
有反证时记录失败，证据缺失时保留未知并重新观测。
[Verifier 与进度](harness-design.md#8-verifier-与进度)

## 5. Event、Interrupt 与保护回执

| Event 字段 | 语义 |
|---|---|
| `event_id`、`producer` | 事件标识，以及 `id`、`boot_id`、`sequence` |
| `kind`、`domain`、`observed_at` | 命名空间事件种类、`USER` 或 `BODY` 或 `WORLD` 或 `EXECUTION`、采集时间 |
| `scope` | `body_id`、`resource_ids[]`、可选 `task_id` 与 `execution_ids[]` |
| `priority` | `INFO`、`URGENT`、`SAFETY` |
| `evidence_refs[]`、`payload` | 证据与类型特定数据 |
| `protection_ref?`、`interrupt?` | 可选保护回执关联和中断信息 |

`interrupt` 由 `reason_code`、`disposition`、`affected_execution_ids[]`、`goal_revision_hint?` 组成。
`disposition` 为 `REEVALUATE` 或 `CANCEL_AFFECTED`。
目标版本提示供 S2 关联，实际版本由 Core 管理。
事件种类示例包括 `user/correction`、`exec/wrong_target_approach`、`body/slip` 和 `world/person_in_workspace`。

`Event` 与 `ProtectionReceipt` 各自为独立报文。后者由 S0 签发，含 `producer{id, boot_id, sequence}`、`protection_id`、`event_ref`、`level`、`scope`、`applied_at` 和 `protection_epoch`。已施加的保护（包括 `STOP_LATCHED`）逐项列出非空 `scope.resource_ids`；全身保护展开为实际身体资源。
事件和回执通过 `event_ref` 关联，各自按发布者 `(id, boot_id, sequence)` 去重。持久处理连续序列才推进游标；迟到、重复或序号缺口不能越过尚未处理的记录。保护快路径可先独立执行。
缺口超出保留期时，保留旧连续游标及缺失区间，封锁可能受影响任务／资源的派发（含待发 outbox）。若范围不明，覆盖该流关联的全部活动任务。另建 `resync_checkpoint`，记录发布者实例、旧游标、缺失区间、新流基线（首个仍可补放的序号减一）、作用域、目标修订，以及身体、执行和用户意图的证据引用。
恢复意图须从权威用户输入记录找回遗漏的纠正，或向用户重新确认当前目标。身体与调用快照只用于核实控制和物理状态。取得意图证据后记录发布者的序号高水位，连续处理新基线之后直至该高水位的全部记录，按最新目标修订作废旧派发。在同一持久提交中确认意图、完成身体对账并启用新检查点后，才解封相应范围。新段从其基线连续消费，旧缺口保留为缺失。
S0 为每个未解除原因持久记录 protection_id、触发事件、作用范围和锁存级别。每个锁存需匹配该记录的 Monitor 解除信号及当时的 S0 本地检查。其他重叠原因继续生效。重启恢复不完整时先封锁运动。
活动调用供 Monitor 只读订阅目标引用和排除实例，过期版本只保留审计含义。
[S0 与 Monitor 保护路径](../../docs/design/s0-and-monitor.md)

## 6. ModeRequest 与 ModeStatus

| ModeRequest 字段 | 语义 |
|---|---|
| `request_id`、`idempotency_key`、`requester` | 模式尝试、幂等范围与认证身份 |
| `issued_at`、`start_deadline` | 原始签发时间和绝对最迟施加时刻。相同请求重投仍按原值检查。 |
| `body_ref`、`scope[]` | 资源和本体配置范围 |
| `mode`、`profile_id?`、`bounded_params` | 允许动词、配置，以及 `speed_scale?` 或 `damping_scale?` |
| `apply_within_ms`、`duration_ms`、`expected_protection_epoch` | 应用时限、持续时长和保护代号 |
| `reason_code`、`related_execution_id?`、`event_ref?` | 经授权的关联和来源 |

动词仅 `HOLD`、`SLOW`、`STOP`、`SWITCH_PROFILE`。
`HOLD` 和 `SWITCH_PROFILE` 可带 `damping_scale`，范围为闭区间 `[0, 1]`。`SWITCH_PROFILE` 还要求 `profile_id`。
`SLOW` 必带 `speed_scale`，范围为 `(0, 1]`。`STOP` 使用空的 `bounded_params`。
认证并按冻结摘要查重后，S0 核对身体、scope、选择的 profile（含默认 profile）的 `allowed_verbs` 和参数 Schema。普通动词仅可使用明确批准的组合。
放手、开爪等有物理副作用的动作由 S1 能力处理。
原始关节指令不属于有界配置参数，`STOP_LATCHED` 由 Monitor 解除信号和 S0 本地检查共同解除。

`ModeStatus` 含 `request_id`、`state`、`actual_scope`、`controller_epoch`、`protection_epoch`、`timestamps`、`reason`、`measured_state_ref?`。
`timestamps` 按状态填写 `requested_at`、`accepted_at`、`applied_at`，以及对应的 `expired_at`、`superseded_at` 或 `rejected_at`。
`APPLIED`、`EXPIRED`、`SUPERSEDED` 要求非空 `actual_scope` 和 `measured_state_ref`。
S0 在实际模式应用的控制周期，将请求冻结的 `expected_protection_epoch` 与当前值比较，并复查绝对截止、动词/profile 白名单、接触和支撑。代际不符或期限已过则记 `REJECTED`。普通模式胜出时记录 `ACCEPTED`、`APPLIED` 和实测引用；身体是否停稳另取实测。
安装、被取代及到期回退均在同一仲裁边界复核允许的原／目标模式转换，保留所有仍生效的保护、`RETENTION` 和必要平衡。回退若会松脱保持或减弱保护，继续由 S0 持有安全模式并报告原因。禁止复活旧 grant。请求到期只结束该请求的授权。

## 7. 生命周期

```text
Admission : PROPOSED → PENDING → ADMITTED(execution_id) | REJECTED(reason)
Execution : ADMITTED → RUNNING → SUCCEEDED | FAILED
                            └──→ STOPPING → CANCELED | FAILED
              └──────→ FAILED (start deadline / admission lost)
Cancel    : NONE → REQUESTED → ACCEPTED → COMPLETED
                         └────→ TOO_LATE
Fault     : {ADMITTED, STOPPING} + ACCEPTED → FAILED + ACCEPTED (unsettled scope quarantined)
S2 view   : CURRENT → UNKNOWN → RECONCILING → CURRENT | QUARANTINED
Effect    : PENDING → SUCCESS | FAILED | UNKNOWN
Mode      : REQUESTED → ACCEPTED → APPLIED → EXPIRED | SUPERSEDED
              └→ REJECTED
```

1. 服务先认证调用方与操作，解析原键、`invocation_id`，计算冻结报文的规范化摘要（含两个原始时刻）。认证范围内，以唯一键和唯一调用 ID 在同一持久事务查重。
2. 已有记录先比较键、调用 ID 和摘要。同一请求直接返回原 `PENDING`、`REJECTED` 或 `ADMITTED` 及既有执行映射。即使能力已下线、令牌已消费或保护代际已推进，重放也不会重新做实时准入。复用键或 ID 而负载不同则返回冲突。
3. 首次请求在该事务登记键、调用 ID、冻结摘要、原截止和预分配的稳定 `execution_id` 为 `PENDING`。并发者或重启恢复复用这个 ID。登记提交之前禁止预留或激活身体资源。
4. 仅首次受理流程将冻结的 `expected_protection_epoch` 与当前值比较，并核验固定卡、本体、参数、实体、角色关系、交接、时限和实时前置条件。`POST /v1/executions` 只允许 `EXECUTION` 的 `ATOMIC` 或 `PROVIDER_COMPOSITE`；`PREDICTION` 和 `EXPANDABLE` 在任何资源预留前持久拒绝。
5. 持久发布 `ADMITTED` 与同一执行映射。S0 在按原 ID 实际预留、随后激活的两个仲裁边界，都将请求冻结的 `expected_protection_epoch` 与当前值比较；不符时拒绝该操作，核算已有预留，沿用原执行报告失败。实际激活还要复核原始截止与授权。启动前取消获准时封锁激活，确认稳定及处置后可记 `FAILED + COMPLETED`，无 `started_at`。

### 取消与时序竞争

1. 客户端持久化取消请求，以 `Idempotency-Key` 调用取消端点。缺键拒绝；同一认证操作和键重投必须匹配原执行与原摘要。
2. 提供者按 `execution_id` 串行裁决取消和终止。一个执行的多个合法取消键合并到同一取消记录；重投返回原获胜状态和时刻。已有 `ACCEPTED` 或 `COMPLETED` 时，后续请求不会改写为 `TOO_LATE`。
3. 首次取消受理前执行已终止，才返回 `TOO_LATE`。取消先获准则记录 `accepted_at`，封锁目标流，运行中的执行进入 `STOPPING`。
   对外发布 `ACCEPTED` 前，本地仲裁须已封锁该执行的启动／后续写入，并按原 `execution_id` 武装停稳看门狗。随后若发生故障，激活前封锁的执行可直接从 `ADMITTED` 结为 `FAILED + ACCEPTED`；已经激活并进入 `STOPPING` 的执行保留原启动时刻。重复取消沿用原停稳截止。
4. 取得 S0 的实测稳定、完整授权历史和逐项处置后，发布 `COMPLETED`。`FAILED + COMPLETED` 同样要求 `stable=true`。
5. 到 `max_quiesce_ms` 仍无稳定证明，立即升级本地保护、隔离受影响范围并向 S2 告警。故障时只有取得权威的激活历史和逐项处置才可发布 **`FAILED + ACCEPTED`**。`stable=false`，未结清项隔离，已独立结清项保留实际处置。取消永不补记为完成；后续清除只通过独立认证记录发布。账本不全时继续封锁并对账。
6. 终态、取消回执、保护信号可能以不同顺序到达。按原执行与账本 revision 归并，并重新读取当前身体证据。故障终态本身不会开锁。

### 创建回执丢失和超时

核心查询 `GET /v1/invocations/{invocation_id}` 返回 `invocation.schema.json#/$defs/InvocationLookup`。响应含 `checked_at`（本次权威读取时刻）、`ledger_covered_from`（连续账本的保留起点）与 `core_evidence`。四种结果有不同后续动作。

| `status` | 账本含义 | 恢复动作 |
|---|---|---|
| `PENDING` | 键和内部稳定执行 ID 已登记，尚待最终受理 | 继续查同一调用；不发起第二次物理尝试。 |
| `REJECTED` | 已持久拒绝并返回 `reason_code`，从未向 S0 激活 | 保留拒绝记录，根据当前意图和现场决定后续。 |
| `ADMITTED` | 返回原 `execution_id` | 按句柄查询原执行、所有权和证据。 |
| `ABSENT` | 该次线性一致读取未发现调用 | 截止前仅为暂时未知。须在原绝对截止确定过去后**重新查询**。 |

只有时钟误差区间已经分离（`checked_at` 的最早可能时刻不早于原截止的最迟可能时刻）、连续权威账本覆盖原 `issued_at` 以来的窗口，且可排除旧授权，`ABSENT` 才能排除旧请求迟到启动。历史丢失或账本不可用时保持 `UNKNOWN`，不可把服务错误映射为 `ABSENT`。随后复核身体和世界效果，再决定是否另开一次尝试。

`GET /v1/executions/{id}` 与上述回查均以内联 `core_evidence` 提供 S0 只读数据。查无映射时客户端用原 `body_id` 和资源范围限定查询，由 S1 认证代理。`AVAILABLE` 快照给出身体修订、S0 来源与采集时间、两种 epoch、启动封锁状态、实测引用及每资源的 owner、模式、稳定性、现有授权、依赖执行和保护记录 ID。
`UNAVAILABLE` 明示原因与检查时间；过期、范围覆盖不足或不可用时保持冲突隔离。这个读取面属于必选 `core-execution`。历史终态 Result 固定，`core_evidence` 随 S0 新实测独立更新，单靠旧的终态快照不能批准交接。
故障恢复后，若查询的执行和资源范围已有适用的独立清除记录，两个核心 GET 在返回可用快照时，必须通过 `core_evidence.recovery_clearances[]` 内联返回回执。无适用记录时数组可空或缺省。每项用 `record_ref` 引用独立的 S0 恢复记录，绑定原 `execution_id`、终态 S0 账本的 `fault_record_ref`、非空 `cleared_resource_ids`、清除时刻及两种 epoch。`attestation` 是 S0 对上述字段及所属 `body_ref`、S0 来源的可验证签发证明，客户端使用部署绑定的 S0 身份校验完整性与来源。
只清除与原隔离记录逐资源匹配、且在当前代际和实测下仍有效的项；其他原因和范围继续封锁。缺少适用的经认证回执时，即使当前已稳定且 grant 为空，也须保留隔离。清除后运动仍需新授权。

### 幂等与错误

- 创建请求以认证调用方、操作、幂等键为范围，绑定原 invocation 与规范化负载摘要。
- 相同键和摘要返回原有受理记录或状态。摘要变化返回冲突。
- 相同调用 ID 配新键也需拒绝重复物理尝试。endpoint 查询保持只读。
- HTTP 取消必须携带 `Idempotency-Key`，规范化后按 `execution.schema.json#/$defs/CancelRequest` 记录。创建、模式或取消若在头和报文同时携带键，两者必须一致。
- 幂等映射至少保留至原绝对截止及约定的对账期届满；未得到完整核算的活动或隔离记录持续保留。记录过期不产生新的启动窗口。
- 认证信息来自传输通道或部署凭据，报文中的标识只供绑定和审计。
- 明确受理拒绝和通信失败分别处理，并在计划层提供可读原因。

## 8. 资源授权与连续交接

每个身体由一个 S0 仲裁器授予运行时写权限。BodyProfile 描述独占写轴、耦合域及可并行组合。
S2 的计划保留工作区、协作和对象范围，S0 根据本地状态确认最终控制可行性。
一项调用的身体资源集合原子受理。候选分支须共同满足动态支撑、接触和扫掠安全条件。

| Access | 所有权 | 本地检查 |
|---|---|---|
| `OBSERVE` | 共享读取 | 确认源可用、范围一致与证据新鲜 |
| `DRIVE` | 作用域内独占写 | 确认执行、范围、本地到期、epoch 和 generation |
| `DEPEND` | 依赖前序令牌保证的状态 | S0 登记令牌→依赖执行和其有效写 grant，持续检查实测。 |
| `TAKEOVER` | 原子接管前序维持态 | 先等待冲突依赖退出，或封锁它们全部受影响授权和队列、确认实测停稳，再消费旧令牌并授予新写权。 |
| `MAINTAINED` | 本体固有的背景保证 | 如独立于任何前序调用的平衡控制。引用特定前序产生的握持或姿态须显式绑定 `DEPEND` 或 `TAKEOVER`。 |

S0 在接管事务中先关闭旧令牌的新依赖登记。未安全退出的依赖者继续阻止接管；仅删除依赖索引或过了租期均不足以交接。确认空间、接触和依赖者静稳后才可原子消费令牌并签发新 grant。依赖失效时，S0 在本地同时隔离依赖动作块及已经入队的目标。
依赖执行即使已到 `FAILED + ACCEPTED`，也要保持隔离至独立恢复确认其真实身体状态。
动作块按执行编号，包含每个写资源的 `(resource_id, grant_generation)`。S0 在一个控制边界检查全部授权、轴集、截止、依赖及块序号，整块接受或整块拒绝。
控制器重启及**每次全身授权重置**均在同一仲裁边界推进 `controller_epoch` 和 `protection_epoch` 到各自持久高水位之后，再开放预留或模式应用。已排队的旧请求保持原预期值，不能跨重置获得新权限。局部保护触发或解除只推进 `protection_epoch` 并隔离相应 grant。示例为局部保护，控制实例保持 3，保护从 3 进到 4。
两值可从必选查询的 `core_evidence`、Result 的 `quiescence`、可选 `GET /v1/body/state` 和 ModeStatus 获取。租约携带控制实例代号，创建/模式请求匹配预期保护代号，ProtectionReceipt 携带施加后的保护代号。S0 重启时先恢复未解除原因、范围与高水位，恢复不完整则维持启动封锁。

## 9. 不变量

| 编号 | 约束与判定 |
|---|---|
| I1 | 按原调用与绝对截止查询权威账本，通过核心读取核对身体和世界证据，随后裁决重试。 |
| I2 | 普通取消需 `COMPLETED`、全量处置和稳定证据才可解除冲突隔离。`TOO_LATE` 对账原终态；`FAILED + ACCEPTED` 的未结清范围须通过核心证据中的 S0 认证恢复回执逐项解封后才能重新授权。 |
| I3 | 每资源最多一个有效写 grant。S0 逐资源核对块内全部 generation 和控制代号，原子应用。 |
| I4 | 前序状态由 `DEPEND` 或 `TAKEOVER` 显式绑定；S0 在接管前排空或封锁冲突依赖者并确认静稳。 |
| I5 | Verifier 依据当前目标版本与证据提交进度。运行终态单独保留。 |
| I6 | 空间量带参考系和单位。观测由时间和来源支撑，派发检查新鲜度。 |
| I7 | Core 依据通用语义。提供者标签位于可选 `x-*` 扩展。 |
| I8 | Monitor 本地保护路径独立于 S2、S1 的进程状态。 |
| I9 | 创建、取消和模式请求各有幂等键。相同范围与键对应唯一负载摘要。 |

## 10. 端点、版本和传输

| Profile | 接口提案 | 责任与约束 |
|---|---|---|
| `core-execution` | `GET /v1/health` | 服务健康及所支持的协议版本和 profiles |
| `core-execution` | `GET /v1/capabilities` | 发现版本、资源要求、参数与效果 |
| `core-execution` | `POST /v1/executions` | 创建受理记录或拒绝。返回执行句柄供后续对账。 |
| `core-execution` | `GET /v1/executions/{id}` | 返回账本状态、结果和带来源的实时 `core_evidence`。 |
| `core-execution` | `POST /v1/executions/{id}/cancel` | 强制取消幂等键，按执行合并取消。 |
| `core-execution` | `GET /v1/invocations/{invocation_id}` | 返回四态回查结果和只读 S0 实测，包括未取得句柄的情形。 |
| `prediction` | `POST /v1/predictions` | 返回带空间语义和有效窗口的预测。保持在预测通道，无控制租约。 |
| `body-modes` | `POST /v1/mode-requests` | 按 S0 约束申请有界模式 |
| `body-modes` | `GET /v1/mode-requests/{id}` | 查询模式实际应用和结束状态 |
| `body-modes` | `GET /v1/body/state` | 查询可授权公开的实测状态和控制所有权 |
| `monitor-events` | 事件订阅和按游标重放 | SSE、WebSocket 或 DDS 桥待决。保护走独立本地通道。 |

- 公共对象使用 2020-12，Schema 文件的相对 `$id` 在同一契约根下解析。首次正式发布以 `openapi.yaml` 绑定 HTTP 操作并发布为界。当前 `paths: {}`，`1.0.0` 是发布前草案，Schema 和示例可在本版本内原位修订。
- 协议、策略及能力版本分别管理。调用固定能力版本、内容摘要、本体版本与本次启用的 profiles。
- 首次发布后冻结已发布形状，新增字段通过新 minor 协商启用，旧端只接收其协商形状。要求新版 BodyProfile 字段的能力对旧形状的对端保持不可派发；删除必需元数据、猜测默认值或改走候补均不能绕过版本检查。
- 新能力通过发现发布，新本体通过 profile 映射资源与传感，新提供者通过相同 profiles 接入。
- 不兼容形状或行为更改需要新 major 或独立协商的 profile。未知必需谓词、资源语义和安全枚举导致候选不可派发。
- `x-*` 只承载可选元数据。运行依赖使用通用字段及已声明的 profile。
- 两边以同版 Schema 和样例校验互操作。运行时还需验证时序、来源、权限与真实控制处置。

## 11. 决策登记

D1–D8、D10 已于 2026-11-28 按下表推荐裁决；D9 仍在设计中，暂沿用下表推荐。总登记记录设计所有权和跨仓依赖。[D1–D11 登记](../../docs/design/README.md)

| 决策 | 推荐 | 备选及代价 |
|---|---|---|
| D1 事件归属 | 同版契约的可选 `monitor-events` profile | 纳入必选执行接口会扩大核心依赖。独立版本会增加公共类型协调工作。 |
| D2 有界请求归属 | 同版可选 `body-modes`。S0 运行时负责。 | 复用 Execution 会混淆责任与状态。私有 ABI 降低可移植性。 |
| D3 预测接口 | 可选 `prediction`，供评估和回放 | 仅内部使用更易维护，难以跨提供者评估。强制接口会增加执行型提供者负担。 |
| D4 生命周期状态 | 执行、取消、知识视图和验证正交，细节使用原因码 | 单枚举便于展示，但状态组合增多。全自定义对账依赖提供者适配器。 |
| D5 Context 和 Memory | S2 管理任务与持久记忆，S1 接收有界切片与引用 | 共享世界库可提供更多输入，同时耦合内部存储与访问控制。只传原始参数更难复核身份。 |
| D6 资源仲裁 | 每个身体一个 S0 仲裁器，按轨 grant 和五种访问形态 | 全身体串行易上线但限制并发。按提供者分别仲裁难以裁定共享本体。 |
| D7 领域扩展 | 通过通用能力与 profile 表达新增领域行为，标签归提供者 | 为每个领域引入核心枚举会增加版本耦合。仅私有名称无法表达可移植约束。 |
| D8 调用回查 | 增加按 `invocation_id` 回查端点 | 只重放 POST 会混淆查询与晚到创建。仅支持执行句柄无法覆盖未收到句柄。 |
| D9 Monitor 获取当前目标 | 只读订阅活动调用中的目标和排除引用 | 推送全量上下文会扩大耦合与权限范围。只看图像无法确定预期对象。 |
| D10 保护与解除 | 低等级经 S2 对账后可由新派发取代。锁存需 Monitor 解除和 S0 本地检查。 | 一律锁存增加恢复成本。所有等级自动解除会导致旧状态复活风险。 |

## 12. 评审用例

- 受理回执丢失后，客户端以调用 ID 找回同一执行。
- 取消响应丢失后，客户端依执行记录和 S0 处置确认可重入范围。
- 本地终态同取消竞争时，记录唯一获胜转换与实际效果。
- 资源延期或保护时，失效 generation 的控制块被拒绝。
- 证据遮挡保留未知，新的可靠观测可替代此前的验证。
- 独立提供者能实现与宿主无关的发现和执行路径。
- 预测请求和模式请求分别检查作用域，模式通道只承载四个允许动词。
- 失败恢复路径与实例绑定见 [走通示例](../../docs/design/walkthroughs.md)。

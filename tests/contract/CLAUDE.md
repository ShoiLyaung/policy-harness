[根目录](../../CLAUDE.md) > tests > **contract**

# 契约测试（tests/contract）

## 模块职责

对 `contracts/v1/` 下的公共契约做跨仓契约验证：Schema 自身合法、示例逐个通过对应 Schema、OpenAPI 绑定自洽，并补上 JSON Schema 表达不了的跨对象联结（S0 账本 join、能力卡与简报摘要、证据选择器与接线、批准记录作用域、时钟与截止比较等）。
它同时守护 `docs/` 中被测试引用的术语和代码块，以及 `docs/`、`contracts/v1/schemas/` 中的禁用词汇。
本目录只读取契约与文档，不包含 Harness Core 的实现测试。

## 入口与启动

```bash
# 在 policy-harness 根目录，已激活装有 requirements-dev.txt 的虚拟环境
python3 -m pytest tests/contract

# 同时检查 Core 与契约时，在子仓根目录执行
python3 -m pip install -e 'packages/harness-core[dev]'
python3 -m ruff check packages/harness-core/src tests/unit
python3 -m mypy packages/harness-core/src
PH_REQUIRE_SCENARIOS=1 python3 -m pytest -rs

# 在总仓根目录
python3 -m pytest policy-harness/tests/contract
python3 tools/checks/run_all.py   # 先跑本套件，再跑总仓交叉检查
```

- 所有测试用 `Path(__file__).resolve().parents[2]` 定位仓库根，与当前工作目录无关。
- `test_monitoring.py` 通过 `shutil.which("node")` 调用 [digest.cjs](digest.cjs)；PATH 上没有 `node` 时直接断言失败。
- [根工具配置](../../pyproject.toml) 从 `tests/` 收集测试，保留默认 prepend 导入模式。本目录无 `conftest.py` 或 `__init__.py`；实现测试与 fixtures 位于同级 `unit/`。`test_force_evidence.py` 依赖 pytest 默认导入模式把本目录加入 `sys.path`，从而导入 [evidence_rules.py](evidence_rules.py)。

## 测试清单

| 文件 | 测试函数 | 覆盖内容 |
|---|---|---|
| [test_execution.py](test_execution.py) | `test_execution` | 全部 Schema 的 `$id`、2020-12 元模式与 `$ref` 可解析；28 个示例按前缀校验；能力卡 `schema_digest`、调用钉住与参数／结果二次校验；故障前后激活、S0 历史联结（`historical_join`）、转移与维持处置；Ed25519 签发的恢复清除回执（`clearance_covers`）；Verification 主题规则；ModeRequest／ModeStatus、ProtectionReceipt；截止与时钟误差、`ABSENT` 的结论条件；grant 代际、挂载关系、`urn:sha256:` 钉住的嵌入 Schema。 |
| [test_openapi.py](test_openapi.py) | `test_binding`、`test_lookup_query_parameters`、`test_health`、`test_operation_examples`、`test_openapi_31` | OpenAPI 3.1、版本 `1.0.0-alpha`、无 `securitySchemes`、恰好六个操作；仅取消端点强制 `Idempotency-Key`；`default` 响应为 `application/problem+json`；回查端点的 `body_id`／`resource_ids` 查询参数；示例对请求与 2XX 响应的校验；`openapi_spec_validator` 规范校验。 |
| [test_monitoring.py](test_monitoring.py) | `test_monitoring` | 经 Node 实现的 RFC 8785 + SHA-256 校验能力卡与阶段简报摘要；简报跨对象检查（`cross`）；能力卡 `monitoring_requirements` 与简报子句的绑定；Event 的 `CANCEL_AFFECTED`、`protection_ref` 与 `phase_contexts`；话语观测序号 16/17/18 与协议文档中 `obs.asr.01` 代码块；文档必含术语与禁用词汇；基线事件的双空例外；启动围栏与回收水位次序。 |
| [test_force_evidence.py](test_force_evidence.py) | `test_force_evidence` | `generic/contact_evidence_available@2` 选择器的发布与解析；通道到轴角色接线、原始量程与编码；未标定通道禁用绝对力；按单元、接触工况、有效期与修订限定的批准记录；候补代理路径；独立与远端被测资源的传感器；模拟读数与输入掩码。 |
| [test_sensor_boundaries.py](test_sensor_boundaries.py) | `test_sensor_boundaries` | 示例本体的双手力与电流通道、已发布线性拟合与未标定通道、速率与第三方时序观测、`body-profile` Schema 的边界变异。 |
| [test_body_compatibility.py](test_body_compatibility.py) | `test_body_compatibility` | 旧版本体档案在旧 Schema 与新 Schema 下均有效，新示例在旧 Schema 下无效。 |

辅助文件：

- [evidence_rules.py](evidence_rules.py)：模块级加载 Schema 与示例，提供 `register_body`、`publish`、`bound_primary`、`resolve`、`approve`／`approved`、`signed_card` 等独立消费方逻辑。批准记录存于进程内并用临时 Ed25519 密钥签名，不写回示例。
- [digest.cjs](digest.cjs)：从 stdin 读 JSON，按 ECMAScript 序列化与 UTF-16 键序规范化后输出 `sha256:<hex>`。
- `fixtures/legacy/`：旧版 g1-inspire@2 快照（[本体档案](fixtures/legacy/body-profile.g1-inspire.json)、[旧 body-profile Schema](fixtures/legacy/body-profile.schema.json)、[旧 common Schema](fixtures/legacy/common.schema.json)），来自 harness 提交 674c47b，仅用于向后兼容测试。

## 关键依赖与配置

依赖见 [requirements-dev.txt](../../requirements-dev.txt)：`pytest`、`jsonschema[format]>=4.18`、`jsonschema-specifications`、`referencing`、`PyYAML`、`cryptography`、`openapi-spec-validator==0.7.1`，外加 Node.js。
`openapi-spec-validator` 固定在 0.7.1，因为更新的版本在递归的 `DataValue` Schema 上无限递归。

## 数据模型与约定

- 示例文件名为 `<schema>.<场景>.json`，测试以第一个 `.` 之前的前缀选择 Schema。`test_execution.py` 要求 28 个具名示例全部存在。
- Schema 注册方式不完全相同：多数文件用基址 `https://contract.invalid/v1/` 加文件名，`test_openapi.py` 用文件 URI，`test_monitoring.py` 直接用各 Schema 的相对 `$id`。
- 负例统一用深拷贝后变异的方式构造（`edit`、`neg`、`denied`、`badcross`），断言必须被拒绝。
- 测试输出的 `print` 摘要带评审编号（B1–B6、K1/K2、W2–W5、C1–C3 等），对应设计评审条目。

## 测试与质量

M1 运行时替身、SQLite 故障注入与场景验证放在同级 `tests/unit/`，见[断言归属](../unit/scenario/ownership.py)和[不变量索引](../unit/test_ph_invariants.py)。

- 当前共 6 个测试文件、10 个测试函数，全部基于真实契约文件，没有 mock。
- 测试会读取 [协议 v1](../../docs/protocol-v1.md) 与 [Harness Core 设计](../../docs/harness-design.md) 原文：删改其中被断言的术语（例如 `resync_checkpoint`、`GRACE_EXPIRED`、`先推后派`、`D8`）或 `obs.asr.01` 代码块会导致失败。
- `docs/` 与 `contracts/v1/schemas/` 下的任何文件（含新建文件）都会被扫描禁用词汇，因此不要在这两个目录放 CLAUDE.md 等说明文件。

## 常见问题 (FAQ)

- **`ModuleNotFoundError: evidence_rules`**：请用 `python3 -m pytest tests/contract` 运行，而不是单独执行脚本；不要添加 `__init__.py`，否则会改变导入方式。
- **`Node.js (node) is required` 断言失败**：安装 Node.js 并确保 `node` 在 PATH 上。
- **想新增或修改示例／Schema**：契约文件受总仓登记约束，须回总仓登记 D13+，裁决后再升契约版本。本目录的测试随契约一同更新。
- **签名测试每次结果不同吗**：密钥在每次运行时临时生成，断言只依赖签名验证结果，不依赖具体密钥。

## 相关文件清单

- [test_execution.py](test_execution.py)、[test_openapi.py](test_openapi.py)、[test_monitoring.py](test_monitoring.py)
- [test_force_evidence.py](test_force_evidence.py)、[test_sensor_boundaries.py](test_sensor_boundaries.py)、[test_body_compatibility.py](test_body_compatibility.py)
- [evidence_rules.py](evidence_rules.py)、[digest.cjs](digest.cjs)
- 被测契约：[openapi.yaml](../../contracts/v1/openapi.yaml)、[common.schema.json](../../contracts/v1/schemas/common.schema.json)
- 总仓入口：[run_all.py](../../../tools/checks/run_all.py)

## 变更记录 (Changelog)

- 2026-11-29 04:31:40：初始化扫描生成本文档，覆盖本目录全部 8 个代码文件；`test_monitoring.py` 按段落抽读。

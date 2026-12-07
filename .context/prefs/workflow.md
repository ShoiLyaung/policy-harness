# 开发工作流

> 本仓所有开发者与 LLM 工具都遵守本文件。修改代码前先读本文件与 [coding-style.md](coding-style.md)。
> 系统设计见 [Harness Core 设计](../../docs/harness-design.md)，内核接口见 [harness-core](../../packages/harness-core/CLAUDE.md) 的「内核与模块」一节。

## 开发模型：内核 + 模块分支

Harness Core 由一个**内核**（最小完整系统）和若干**可选模块**组成。

- 内核单独即可跑通 plan → act → verify → replan 的 Agent Loop：提交任务、规划、静态绑定、冻结并派发、验证、提交进度，失败或复验用尽时取消在途工作并重规划。
- 模块经 `Harness.open` 自动发现并接入，各自补全一块设计能力（注册表与解析、Monitor 协同、中断、对账、恢复）。
- 每个模块有一条长期开发线，只改自己的文件，所以合并不产生冲突。

## 分支与标签

| 名称 | 内容 | 生命周期 |
|---|---|---|
| `main` | 契约、内核、各模块的合并与跨模块测试 | 长期 |
| `kernel-v<N>` 标签 | 内核版本；模块分支从这里开始 | 每次内核升级打新标签 |
| `module/<name>` | 单个模块的开发线 | 长期 |
| `feature/<scope>-<topic>`、`fix/<scope>-<topic>` | 短期工作，scope 为模块名或 `kernel` | 合回来源分支后删除 |
| `archive/*` 标签 | 历史快照 | 永久 |

不使用 `develop/` 前缀：git 里 `develop` 与 `develop/<x>` 两个 ref 不能同时存在。

## 文件归属

| 归属 | 源码 | 测试 |
|---|---|---|
| 内核 | `packages/harness-core/src/policy_harness/` 下除 `modules/<name>/` 外的全部文件 | `tests/unit/core/`、`tests/unit/kernel/`，以及共享夹具 `tests/unit/{conftest.py,fakes/,cards/,scenario/}` |
| 模块 `<name>` | `policy_harness/modules/<name>/` | `tests/unit/modules/<name>/`、`tests/unit/fakes/modules/<name>.py` |
| 跨模块 | 无 | `tests/unit/integration/`，只在 `main` 上提交 |

- 内核不 import 任何模块，模块之间也不互相 import；跨模块交互只经内核定义的 Events、Queries 和 Keys。架构测试强制这两条。
- 模块分支只改自己的路径。需要新的内核接口时，先走「内核更新」。
- 共享文档（各 CLAUDE.md、本目录）只在 `main` 上修改。

## 流程

### 模块开发

1. 在 `module/<name>` 或从它切出的短期分支上工作。
2. 按功能演进提交：每个提交是一个可独立理解的能力，测试与功能同一提交，且「内核 + 本模块」单独通过全部检查。
3. 合入 `main`：`git merge --no-ff module/<name>`；需要多个模块同时在场的测试，在合并后于 `main` 上补到 `tests/unit/integration/`。

### 内核更新

1. 从 `main` 切 `feature/kernel-<topic>`，修改内核及其测试，合回 `main`，打 `kernel-v<N+1>`。
2. 各模块分支 `git merge kernel-v<N+1>` 吸收内核变化。已推送的分支不 rebase。
3. 若改动影响模块用到的 Events、Queries 或 Keys，在同一轮内到受影响的模块分支上适配。

### 新增模块

1. `git switch -c module/<name> kernel-v<N>`，N 取最新内核版本。
2. 新建 `policy_harness/modules/<name>/__init__.py`，提供返回 `HarnessModule` 的 `module()`：声明 `name`、`priority`、schema 片段、迁移，以及 `bind_connection`、`bind`。经 `Registrar` 注册 lane、guard、调度策略、事件订阅、查询和服务绑定。
3. 测试放 `tests/unit/modules/<name>/`，测试替身插件放 `tests/unit/fakes/modules/<name>.py`。
4. 合入 `main` 时，在 `main` 上把模块登记到 [harness-core](../../packages/harness-core/CLAUDE.md) 的模块表。

规划中的模块：`planner`（LLM 规划、Tool Interface、EXPANDABLE 递归展开）、`context`（Context Manager）、`memory`（Episode 与 Session 记忆）。它们通过内核的 `SnapshotBuilder`、`ProgressPolicy`、`Replan` 和 `CandidateCapabilities` 接入，不需要改内核。

### feat / fix / refactor

- feat：理解需求与影响范围 → 读现有代码与模式 → 实现 → 测试 → 全部检查 → 必要时更新文档。
- fix：复现 → 定位根因 → 先写失败测试 → 修复 → 回归。修复提交到缺陷所属的分支（模块缺陷进 `module/<name>`，内核缺陷走内核更新）。
- refactor：先确认测试全绿，小步进行，不改变外部行为。

## 验证

在仓库根目录、已安装 dev 依赖的虚拟环境中：

```bash
python3 -m ruff check packages/harness-core/src tests/unit
python3 -m mypy packages/harness-core/src
PH_REQUIRE_SCENARIOS=1 python3 -m pytest -rs
git diff --check && git diff --cached --check
```

模块分支上的同一组命令检查的就是「内核 + 本模块」。跨仓检查在总仓运行 `python3 tools/checks/run_all.py`。

## 提交

- 用 `/ccg:commit`：Conventional Commits，祈使语气，首行不超过 72 字符；scope 为模块名、`harness-core` 或 `contracts`。
- 正文描述改动本身及其在设计中的位置，不写开发过程。
- 公共契约（`contracts/`）不在本仓直接修改，变更回总仓登记 D13+。

## 决策记录

做出以下决策时，追加到 `.context/current/branches/<当前分支>/session.log`（不提交，`/ccg:commit` 时归档到 `history/`）：

1. 方案选择：选 A 不选 B 的原因。
2. 缺陷：根因、修复方法与教训。
3. API 或架构决策：接口设计的取舍。
4. 放弃的方案及原因。

格式：

```markdown
## <ISO-8601 时间>
**Decision**: <选择>
**Alternatives**: <被排除的方案>
**Reason**: <原因>
**Risk**: <潜在风险>
```

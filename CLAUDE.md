# Policy Harness 工作约定

## 设计依据

跨仓职责、裁决状态和协议变更以总仓的[决策登记](../docs/design/README.md#决策登记)为准。
执行受理、取消、幂等和权威回查遵循[协议 v1](docs/protocol-v1.md)。
S2 的调度、证据提交与恢复边界见 [Harness Core 设计](docs/harness-design.md)。

## 契约变更

改公共契约（schemas、examples、openapi）不得在子仓直接改，须回总仓登记 D13+，裁决后再升契约版本、两端更新钉住的修订。

## 验证

在本仓使用独立虚拟环境安装 `requirements-dev.txt`。摘要测试还需要 Node.js。
在本仓运行 `python3 -m pytest tests/contract`。
在总仓运行 `python3 tools/checks/run_all.py`，一并验证目录投影、用例、链接与契约。

模型选择和调用预算遵循 `~/.claude/rules/model-budget.md`。

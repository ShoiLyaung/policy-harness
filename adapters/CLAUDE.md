[根目录](../CLAUDE.md) > **adapters**

# 宿主 Adapter（adapters）

## 模块职责

把上层 Agent 宿主的用户请求与工具调用映射到 Harness Core API，负责参数映射、身份传播、回执与宿主格式转换。
Adapter 只读解释进度，不承担任务分解、子任务委派与重规划，这些由 [Harness Core](../packages/harness-core/CLAUDE.md) 管理。
宿主依赖留在各自 Adapter 内，每个 Adapter 可按宿主需要独立选择语言与打包方式。

| 子目录 | 宿主 | 状态 |
|---|---|---|
| `codex-mcp/` | Codex（MCP Server 形式） | 占位，仅 `.gitkeep` |
| `dsh-plugin/` | DSH（插件形式） | 占位，仅 `.gitkeep` |

根 `.gitignore` 在 “Adapter dependencies” 下忽略 `node_modules/`，为基于 Node 的 Adapter 预留。

## 入口与启动

暂无实现与入口。新增 Adapter 时在各自子目录放打包配置、入口与测试，不要把宿主依赖加入 `packages/harness-core/`。

## 对外接口（设计约定，尚未实现）

各 Adapter 都调用同一组 Core 操作，语义见 [Harness Core 设计](../docs/harness-design.md) 第 2 节：

| Core 操作 | 用途 |
|---|---|
| `submit_task` | 提交任务；重复提交以 `principal`、`client_request_id` 与负载摘要关联同一任务 |
| `query_task` | 查询经授权的任务、节点、效果与隔离状态快照 |
| `cancel_task` | 登记取消；回执只表示 Core 已登记，机器人停止状态以执行与 S0 回执呈现 |
| `stream_task_events` | 按游标可恢复地读取任务事件，消费者按事件 ID 去重 |

宿主侧注意事项：

- 调用方断线后，用相同身份查询任务，或从上次游标重新订阅。
- 向用户展示时可把受理、执行、验证和隔离分为不同状态。
- 验收场景“替换宿主适配器”要求同一 Core API 提交任务，取消与进度含义保持一致。

## 关键依赖与配置

尚无。各 Adapter 自行声明依赖，不与 Core 或契约测试共享依赖文件。

## 数据模型

Adapter 不定义公共报文；任务、事件与回执的形状由 Core API 决定。跨进程协议对象以 `contracts/v1/` 为准。

## 测试与质量

尚无测试。建议每个 Adapter 在自己的子目录内放置测试，验证宿主格式与 Core API 之间的映射；公共契约兼容性仍由 [契约测试](../tests/contract/CLAUDE.md) 负责。

## 常见问题 (FAQ)

- **Adapter 能否直接调用 S1 的 HTTP 接口**：不应如此。S1 的 `core-execution` 由 Core 消费，Adapter 只经 Core API 交互。
- **新增其他宿主**：在 `adapters/` 下新建同级目录，遵循同一组 Core 操作；系统边界见总仓 [README](../../README.md)。

## 相关文件清单

- [Harness Core 设计](../docs/harness-design.md)
- [harness-core 模块说明](../packages/harness-core/CLAUDE.md)
- [.gitignore](../.gitignore)

## 变更记录 (Changelog)

- 2026-11-29 04:31:40：初始化扫描生成本文档；两个 Adapter 目录均为占位。

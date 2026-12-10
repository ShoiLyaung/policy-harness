# 编码规范

> 本仓所有开发者与 LLM 工具修改代码时遵守。工作流见 [workflow.md](workflow.md)。

## 通用

- 改动小而可审，不夹带无关重构。
- 函数保持短小，嵌套不超过三层；命名明确，循环计数之外不用单字母变量。
- 错误显式处理，不静默吞掉。

## Python

- 双引号、尾随逗号的 Black 风格；以 Ruff 检查。
- 源码通过严格 mypy；公开接口带完整类型。
- 用 `Path(__file__).resolve()` 定位文件，不依赖工作目录。
- 内核不 import 模块，模块之间不互相 import；跨模块交互只经 Events、Queries 和 Keys。
- 持久状态的写入与它触发的事件放在同一事务；对外发送的报文先持久化再发送，重投沿用原键与原字节。

## 契约与数据

- Schema 为 JSON Schema 2020-12，对象字段默认封闭；提供者元数据只放在 `x-` 前缀的 `extensions` 中。
- 空间量带 `frame_id` 与单位；时间戳为 uint64 纳秒十进制字符串加 `clock_domain`。
- 摘要为 RFC 8785 规范化后的 SHA-256。
- 不修改 `contracts/`；需要变更时回总仓登记。

## 测试

- 每个 feat 或 fix 带测试，与功能在同一提交。
- fix 先写失败测试，再修复。
- 测试按归属放在 `tests/unit/{core,kernel,modules/<name>,integration}/`，文件名描述测试内容。
- 修改 `docs/` 前，先在 `tests/contract/test_monitoring.py` 中搜索被断言的术语。

## 提交

- Conventional Commits，祈使语气，一次提交只做一件事。

## 安全

- 不记录密钥、令牌或签名材料。
- 在信任边界校验输入：S1 回复、S0 回执、Monitor 事件和宿主请求都先验证再使用。

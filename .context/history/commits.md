# Commit Decision History

> 此文件是 `commits.jsonl` 的人类可读视图，可由工具重生成。
> Canonical store: `commits.jsonl` (JSONL, append-only)

| Date | Context-Id | Commit | Summary | Decisions | Bugs | Risk |
|------|-----------|--------|---------|-----------|------|------|
| 2026-12-08 | 01a25262-d114-7ff8-af0d-01b68acaa224 | main | docs: record the kernel and module branch workflow | 内核 + 可选模块；内核闭合重规划环；取消由内核发出、reconcile 结算；五个模块对齐设计章节；`module/<name>` 命名、`main` 为根；从根提交起重写已发布历史 | C4 连续观测饿死取消；C3 失败分支不停止并行兄弟 | `main` 强制推送；`contracts-v1.0-alpha` 指向的提交不再位于 `main` 上 |
| 2026-12-11 | d81ef43f-b485-44a6-9760-0473107c34ac | feature/kernel-contract-alpha2 | feat(contracts): release core-execution binding 1.0.0-alpha.2 | 单分支落地 alpha.2；ID 联结用 `x-uniqueBy` 注解；未列出的 5XX 按 D13 可重投；D14 本体分层：大写种类归 `physical-body@1`，其他本体用命名空间种类，注册器按声明的 profile 选规则组 | 无 | 模块文件在模块分支之外修改，模块分支须先合并 `kernel-v2`；外部校验器须自行执行 ID 联结检查；Resolver 对必需信息种类的检查更严 |

# 研究目录（research）

> 本目录保存 2026-12 的独立审计与 RocketMQ 研究记录。它们提供证据与背景，
> 但**不是当前验收结论**；结论以 [docs/32](../32-1.0-checklist.md)、
> [docs/36](../36-最终验收审计.md) 与 [docs/20](../20-交付索引.md) 为准。

## 2026-12 审计（当前证据，按范围）

| 文档 | 内容 |
|---|---|
| [audit-2026-12-store](audit-2026-12-store.md) | 存储层：CommitLog / ConsumeQueue / IndexFile / 写入与保留 |
| [audit-2026-12-protocol](audit-2026-12-protocol.md) | 协议与接入层：Remoting / gRPC / 编码 |
| [audit-2026-12-features](audit-2026-12-features.md) | 消息语义与功能面：事务/延时/重试/DLQ/顺序 |
| [audit-2026-12-ha](audit-2026-12-ha.md) | 高可用 / 复制 / 控制器 / 部署 |

## RocketMQ 研究（部分结论已过时）

| 文档 | 内容 | 状态 |
|---|---|---|
| [rocketmq-architecture-notes](rocketmq-architecture-notes.md) | Apache RocketMQ 4.9.x / 5.x 事实型笔记 | 背景资料 |
| [rocketmq-alignment-plan](rocketmq-alignment-plan.md) | 对标执行规划与步骤 | 规划 |
| [rocketmq-execution-plan](rocketmq-execution-plan.md) | 结合差距与优先级的执行规划 | 规划 |
| [rocketmq-implementation-status](rocketmq-implementation-status.md) | 对标实施状态（R274–R294） | **已过时**，被 2026-12 审计取代 |
| [mq-rust-gap-analysis](mq-rust-gap-analysis.md) | 与 RocketMQ 目标能力差距（R273 口径） | **已过时**，部分结论已被后续轮次推翻 |

## 使用约定

1. 引用研究文档时注明其日期/口径，避免把历史差距当成当前结论；
2. 新审计放入本目录，命名 `<scope>-<date>.md`；
3. 研究结论被实现或推翻时，在文件头标注状态，并在 [docs/20](../20-交付索引.md) 说明。

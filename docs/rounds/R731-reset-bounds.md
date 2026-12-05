# R731 · 位点重置边界测试：220/222 参数校验与 queueId=-1

> 日期：2026-12-06
> 计划来源：[R729](../rounds/R729-reset-220.md)（管理码边界）
> 结果：新增边界测试，覆盖 220 缺参拒绝、`queueId=-1` 重置全部队列、222 参数缺失拒绝。测试 295 → 296。

---

## 1. 覆盖点

| 场景 | 期望 |
|---|---|
| 220 无 `consumerGroup/topic` | `SYSTEM_ERROR` + remark 含 "required" |
| 220 `queueId=-1` | 所有队列位点置为同一值（43 验证 queue0/queue1 均为 3） |
| 222 缺 `queueId/commitOffset` | `SYSTEM_ERROR` + remark 含 "queueId" |

## 2. 测试（+1）

`admin_topics.rs::reset_offset_parameter_validation`（两队列 broker）：
1. 空请求 220 → 拒绝；
2. 220 `all-group/all-topic` `queueId=-1 resetOffset=3` → SUCCESS，43 显示 queue0=3、queue1=3；
3. 222 仅带 group/topic → 拒绝且 remark 指向 queueId。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 296 passed / 0 failed
```

## 3. 下一步

- R732：终审归档到 296 项，或 ACL 热加载验证。

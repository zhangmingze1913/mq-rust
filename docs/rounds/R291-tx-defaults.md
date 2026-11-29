# R291 · 事务 check-back 默认参数对齐

> 日期：2026-11-29  
> 结果：Broker 默认事务参数改为 RocketMQ 5.x 口径：回查间隔 60s、backoff 60s、Half 最大超时 4h、最大回查 15 次。

---

## 1. 默认值

| 参数 | 旧默认 | 新默认 | RocketMQ 参考 |
|---|---|---|---|
| `--tx-check-interval-ms` | 3,000 | **60,000** | 事务异常检查间隔 60s |
| `--tx-check-backoff-ms` | 3,000 | **60,000** | 回查间隔 |
| `--tx-timeout-ms` | 10,000 | **14,400,000** | Half 最大超时 4h |
| `--tx-check-max` | 15 | 15 | 最大 15 次（4.x 设计） |

## 2. 说明

- 参数仍可显式覆盖，测试可用短值；
- `max(500)` 下限保留；
- 单元/集成测试使用短参数或直接调用 store，不受默认值影响。

## 3. 测试

```text
workspace: 103 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 默认值对齐不等于回查调度与 RocketMQ 完全一致；
- 没有 4h 超时的 E2E 测试（会耗时长）；
- 回查扫描仍是 `due_half` 轮询，不是 RocketMQ 的定时服务模型。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（103 项）
```

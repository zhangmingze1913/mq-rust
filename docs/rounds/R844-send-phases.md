# R844 · SEND 阶段计时（定位到 append 阶段）

> 日期：2026-12-06
> 计划来源：R843 的"剩余 20% 未定位"
> 结果：新增阶段计时指标；异步下 append 阶段占 85%（169.7µs/条），parse 11µs、post 17.4µs。

---

## 1. 实现

- `metrics.rs`：`mq_broker_send_{parse,append,post}_us_sum/count`（counter，默认开启）；
- `server.rs`：SEND 分支在三个边界记录 `observe_send_phase`；
- 测试：`metrics_gauges` 断言三个阶段的 `_count 1`。

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 331 passed / 0 failed
```

## 2. 实测（异步 1 KiB、4 线程、25,000 条、TPS 12,225）

| 阶段 | 总 µs | 次数 | 平均 |
|---|---|---|---|
| parse | 275,350 | 25,000 | 11.0 µs |
| append | 4,243,205 | 25,000 | **169.7 µs** |
| post | 434,697 | 25,000 | 17.4 µs |

## 3. 结论

- append（写线程排队 + 落盘 + 索引/CQ）占 85%，是异步吞吐瓶颈；
- parse/post 合计 28µs，优化收益有限；
- 写线程序列化导致 append 含排队时间；服务时间约 83µs/条（按 12k/s 推算）。

## 4. 下一步

- R845：在写线程内部再加分段（log.append / dedup / index / CQ），定位 83µs 服务时间的构成；
- 之后只做有数据支撑的优化。

## 5. 状态

- 新增指标为通用可观测能力（非临时调试）；测试保持 331。

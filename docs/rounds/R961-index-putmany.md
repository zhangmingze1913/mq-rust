# R961 · 索引注册合并写 + 双客户端上限定位

> 日期：2026-12-09
> 目标：降低 register 延迟；用双客户端确认吞吐上限归属
> 结果：单条消息的 index 写入改为一次 `put_many`（register −14%）；双客户端合计仍 ~17.5k，
> 上限在 broker 侧；commitlog 多分片反而更差。

---

## 1. 优化：index 注册合并写

- 旧：每条消息对每个索引键调用 `index.put()`，每次调用都重写 IndexFile 头（N 次/条）；
- 新：收集全部键后一次 `index.put_many(&entries)`，一次加锁、一次头写入。
- 位置：`crates/mq-broker/src/store/append.rs` `register_message`。

| 指标（23k 样本，4 线程 async） | 优化前 | 优化后 |
|---|---|---|
| `append_register_us` / 条 | 15.2 / 18.4µs（中位 16.8） | 14.7 / 14.2µs（中位 14.5，**−14%**） |
| TPS | 16,935 / 15,748 | 17,730 / 16,807 |

功能验证：`cargo test --workspace` 350 项全绿（含 index 查询路径）。

## 2. 双客户端上限定位

同一 broker，两个 4 线程异步客户端（各 30k）：

```text
shards=1：8,805 + 8,729 = 17,534 TPS   （单客户端约 16.5k）
shards=4：7,335 + 7,380 = 14,715 TPS
shards=8：7,453 + 7,378 = 14,831 TPS
```

- 双客户端合计与单客户端接近 → **上限在 broker 侧**，不是单个客户端；
- 增加 commitlog 分片（4/8）反而下降（每片独立文件与锁开销，未见并行收益）；
- 16 线程/16 实例更差（此前测 14.6k），说明当前瓶颈不是并发连接数。

## 3. 下一轮（R962）

1. 双客户端同时采样 broker CPU（`top`/`/proc`），确认是 CPU 饱和还是锁串行；
2. 若锁串行：评估 CQ 批量写、index log 批量写（合并为每批一次）；
3. 若 CPU：看 register/encode 热点，考虑消息编码复用与锁分片；
4. 每次改动保持 A/B ≥3 对、p99 不退化，并同步 docs/42。

## 4. 验证

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
docs consistency → OK (tests=350, round=R961)
```

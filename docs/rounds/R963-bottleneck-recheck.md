# R963 · 瓶颈复核：broker 未饱和，上限在客户端

> 日期：2026-12-09
> 目标：系统验证"broker 是性能瓶颈"的假设
> 结果：新增 `scripts/perf-cpu.sh`；实测 broker 在 16.8k TPS 时仅 0.44 核、26µs CPU/条；
> 增加 Java 客户端不提升合计吞吐 → 上限在客户端侧。

---

## 1. 新增工具

`scripts/perf-cpu.sh [port] [count] [threads]`：全新 namesrv/broker/store，跑 Java 异步发送，
从 `/proc/<pid>/stat` 统计 broker 的 utime+stime，输出 `broker_cpu_ms`、`wall_ms` 与客户端 JSON；
支持 `BROKER_ARGS` 追加 broker 参数。

## 2. 数据（同批干净环境）

| case | TPS | broker CPU（20k 条） | CPU/条 |
|---|---|---|---|
| 默认 ×2 | 13,976 / 16,584 | 520 / 540 ms | 26 / 27µs |
| `--no-index-file --no-index-log` | 16,878 | 470 ms | 23.5µs |
| `--index-log-async`（同批对照） | 5,576 | 1,910 ms | 95.5µs（该批宿主降速，仅相对可读） |

- 服务端单请求耗时（`send_latency_us_sum/count`）≈ **31µs**（parse 1.4 + append 26 + post 3）；
- 8 vCPU 下 16.8k × 26µs ≈ **0.44 核**，broker 远未饱和。

## 3. 并发客户端

| 客户端 | 合计 TPS |
|---|---|
| 1 × 4 线程 | 13.9–16.6k |
| 2 × 4 线程 | 8.8k + 8.7k = 17.5k |
| 4 × 4 线程 | 2.5k×4 = 10.3k |

增加客户端不提升（甚至降低）合计吞吐，broker CPU 始终远低于 8 核；结合压测时 Java 进程
占用数核，上限来自客户端异步发送栈与多 JVM 争抢 vCPU。

## 4. 结论

- 当前证据不支持"broker 是吞吐瓶颈"；broker 在 16.8k 时仍有 ~7.5 核余量；
- 在 broker 上继续做微优化无法用 TPS 验证，只能看 CPU/条、p99 与服务端耗时；
- 需要低开销 Rust 负载发生器（持久连接 + 多条在途）才能测出 broker 真实上限。

## 5. 下一轮（R964）

1. 新增 `tools/mq-loadgen`（Rust + tokio）：持久 TCP 连接、多条在途 `SEND_MESSAGE_V2`、可配置连接数；
2. 用它测 broker 上限与 CPU/条，再决定 commitlog/CQ/index 路径是否值得重构；
3. 把结论并入 docs/42 性能总表与版本说明。

## 6. 验证

```text
cargo test --workspace → 350 passed（本轮无 Rust 变更）
acceptance.sh quick → 350（沿用 R962 绿）
docs consistency → OK (tests=350, round=R963)
```

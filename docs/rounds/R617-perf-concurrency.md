# R617 · M7 并发压测与 sync flush 对比（脚本化基线）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M7
> 结果：`mq-bench` 支持 `--concurrency` 多连接并发发送；新增可复现脚本 `scripts/perf-baseline.sh`（store + async/sync + 1/4 并发）。测试数不变（210）。

---

## 1. 工具与脚本

### 1.1 `mq-bench --concurrency N`

- 发送阶段按 N 个线程各建一条 Remoting 连接，`messages` 均分（余数给线程 0）；
- 每线程记录逐条 SEND 延迟，主线程合并后计算总吞吐与 p50/p99；
- 拉取阶段单连接按 `--batch` 拉完，输出新增 `concurrency=` 字段；
- 错误类型统一为 `Box<dyn Error + Send + Sync>` 以便线程返回。

### 1.2 `scripts/perf-baseline.sh`

```bash
STORE_MESSAGES=100000 MESSAGES=20000 SYNC_MESSAGES=2000 CONCURRENCY=4 scripts/perf-baseline.sh
```

- `cargo build --release` 后依次跑：store 微基准、`async` 并发 1、`async` 并发 4、`sync` 并发 1（用 `SYNC_MESSAGES` 控制，避免 fsync 拖长脚本）；
- 每组用独立 broker（独立目录/端口），跑完 kill 并清理；
- 末尾输出 `BASELINE_DONE` 并 `exit 0`。

## 2. 测量结果（同机 3 次，WSL2 / i7-1165G7 / 8 vCPU）

| 指标 | 第 1 次（R616） | 第 2 次 | 第 3 次 | 范围 / 中位 |
|---|---|---|---|---|
| store 100k×128B ops/s | 703,850 | 501,506 | 386,598 | 387k–704k / ~500k |
| store p50 / p99 | 0.7 / 2.7 µs | 1.0 / 4.1 µs | 1.2 / 5.0 µs | — |
| async 发送 并发1 msg/s | 16,293 | 7,357 | 5,550 | 5.6k–16.3k / ~7.4k |
| async 并发1 p50 / p99 | 50 / 158 µs | 97 / 313 µs | 138 / 381 µs | — |
| async 发送 并发4 msg/s | —（R617 新增） | 17,564 | 14,342 | 14.3k–17.6k |
| async 并发4 p50 / p99 | — | 193 / 474 µs | 240 / 611 µs | — |
| sync 发送 并发1 msg/s | — | 115 | 119 | ~117 |
| sync 并发1 p50 / p99 | — | 7.9 / 38.1 ms | 7.8 / 20.6 ms | — |
| 拉取 msg/s（batch 32） | 303,695 | 147,332 | 61,365 | 61k–304k |

（第 2 次为 20k async + 20k sync 的首次脚本运行；第 3 次 sync 用 2k、async 20k。）

## 3. 解读

- **并发有效**：4 条连接把 async 发送从约 5.6–7.4k msg/s 提到 14.3–17.6k（约 **2–2.6×**），单条延迟从 ~100–140µs 升到 ~200–240µs（p50），符合吞吐换延迟；
- **sync flush 代价明确**：每条消息一次 fsync，~115 msg/s、p50 ≈ 7.8ms，比 async 慢约 **50–100×**；生产上不应以 SYNC 作为默认写盘策略；
- **store 追加很快**（亚微秒级 p50），瓶颈在连接处理与 fsync，而非内存/CommitLog 追加；
- **方差大**：同一台机器上 broker 与 bench 共享 8 vCPU，且 WSL2 页缓存/调度抖动明显；三次 async 并发1 相差近 3×。**结论应看区间与中位数，单次数字不作回归阈值**。

## 4. 局限

| 项 | 说明 |
|---|---|
| 隔离性 | broker 与压测客户端同机同 CPU，未做 cpuset/容器隔离（Kiri/K8s 矩阵仍缺） |
| 多队列 | 所有发送固定 `queueId=0`，未覆盖多队列并行写入 |
| 网络 | 本机 loopback，无真实网络 RTT/丢包 |
| 阈值 | 脚本只输出数据，未做基线阈值断言（方差过大，暂不适合门禁） |
| JVM 对比 | 未与 RocketMQ Java 同机对比 |

## 5. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 210 passed / 0 failed（本轮无新增测试）
scripts/perf-baseline.sh → BASELINE_DONE（3 组场景均完成）
```

## 6. 下一步

- R618：把 broker 与压测进程做 CPU 隔离（`taskset`）后重测，或补多队列/批量发送；也可继续 4.9.8 的 SLAVE 角色拉取分支。

# R616 · M7 性能基线（store 微基准 + Remoting 端到端）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M7
> 结果：`mq-bench` 新增 Remoting 端到端模式，并记录本机基线。测试数不变（210），本轮为可复现的测量 + 工具增强。

---

## 1. 环境

| 项 | 值 |
|---|---|
| 宿主 | Windows 11 + WSL2 Ubuntu 24.04.5 |
| CPU | 11th Gen Intel Core i7-1165G7 @ 2.80GHz（`nproc` = 8） |
| 工具链 | rustc 1.100.1，`--release`（opt-level 3） |
| 存储 | WSL 默认 ext4（`/tmp`，tmpfs/磁盘缓存影响明显） |
| 编译 | `cargo build --release -p mq-broker --bin mq-broker --bin mq-bench`（约 5m38s 首次，后续 12–24s） |

## 2. 工具增强（`crates/mq-broker/src/bin/mq-bench.rs`）

- 新增 `--addr`：连接运行中的 broker，执行 **N 次同步 SEND_MESSAGE**，再以 `--batch` 拉取直到追平；
- 输出：发送/拉取耗时、ops/s、p50/p99；
- 修正消息体计数：`StoredMessage::encode` 的 4 字节 total_size **包含自身**，按 `size` 步进而非 `size+4`；
- 对 `PULL_NOT_FOUND(19)`（消费队列异步派发尚未追平）做 2ms 重试，`PULL_RETRY_IMMEDIATELY(20)` 直接重试。

## 3. 基线结果

### 3.1 进程内 store 微基准（100k 条，128B）

```text
./target/release/mq-bench --messages 100000 --payload 128
BENCH messages=100000 sent=100000 read=100000 bytes=12800000
      elapsed_ms=142 ops_per_sec=703850 p50_us=0.7 p99_us=2.7
```

同一命令首次运行（冷缓存/刚编译后）为 `elapsed_ms=322 ops_per_sec=309708 p50_us=1.6 p99_us=6.4` — 说明该微基准受页缓存影响较大，**应看多次运行的区间**（约 31–70 万 ops/s，p99 2.7–6.4µs）。

### 3.2 Remoting 端到端（20k 条，128B，单连接、单队列）

```text
./target/release/mq-bench --addr 127.0.0.1:39011 --messages 20000 --payload 128 --batch 32
NET messages=20000 payload=128 sent=20000 pulled=20000
    send_elapsed_ms=1227 send_ops_per_sec=16293 send_p50_us=50.2 send_p99_us=157.5
    pull_elapsed_ms=65 pull_ops_per_sec=303695 pull_p50_us=100.1 pull_p99_us=189.4
```

- 发送为**逐条同步**（等响应），16.3k msg/s、p50 50µs、p99 158µs；
- 拉取按 32 条/批，65ms 拉完 20k（≈304k msg/s）；单次 pull RTT p50 100µs、p99 189µs。

## 4. 解读与局限

| 项 | 说明 |
|---|---|
| 非压测结论 | 单客户端、单连接、无并发，不能代表吞吐上限；Kiri/K8s 多客户端矩阵仍未跑 |
| 磁盘 | 未区分页面缓存命中/落盘；`--flush-disk-type sync` 未测 |
| GC/语言差异 | 与 RocketMQ Java（JVM）不可直接对比，仅作本机纵向回归基线 |
| 消费队列异步派发 | 小批量时 `PULL_NOT_FOUND` 重试会拉长耗时；本基线已让派发追平 |
| 可复现性 | 数字随机器负载波动，建议同机连续跑 3 次取中位数 |

## 5. 复现命令

```bash
cargo build --release -p mq-broker --bin mq-broker --bin mq-bench
./target/release/mq-bench --messages 100000 --payload 128
# 另开一个终端启动 broker（--queues 4）后：
./target/release/mq-bench --addr 127.0.0.1:39011 --messages 20000 --payload 128 --batch 32
```

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 210 passed / 0 failed（本轮无新增测试）
```

## 6. 下一步

- R617：并发发送压测（`--concurrency`，多连接）与 `sync` flush 对比；或把基线纳入脚本化回归（`scripts/perf-baseline.sh` + 阈值告警）。

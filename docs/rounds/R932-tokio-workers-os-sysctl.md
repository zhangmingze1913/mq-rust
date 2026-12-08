# R932 · tokio worker 默认 4 + OS sysctl 对照

> 日期：2026-12-08
> 目标：tokio / TCP / 操作系统系统性调优
> 结果：tokio worker 默认改为 **min(4, cores)**（同批 **+8.5%**，纯 env 对照 +9.8%），`MQ_TOKIO_WORKERS` 可覆盖；OS sysctl 组合无效（-1.6%，噪声内）。

---

## 1. tokio worker 线程

纯环境变量对照（同一二进制，2 次）：

| workers | 中位 TPS |
|---|---|
| 2 | 14,938 |
| **4** | **16,221** |
| 8（原默认） | 14,778 |

改动：`#[tokio::main]` → 手写 runtime builder，默认 `min(4, available_parallelism)`，`MQ_TOKIO_WORKERS` 覆盖。

同批对照（新默认 4 vs 旧默认 8，release，3 对）：

| 对 | 新（4） | 旧（8） |
|---|---|---|
| 1 | 15,588 | 13,342 |
| 2 | 16,000 | 14,368 |
| 3 | 15,106 | 16,949 |
| 中位 | **15,588** | 14,368 |

+8.5%，2/3 对占优。

## 2. OS sysctl

`somaxconn 8192 / netdev_max_backlog 16384 / tcp_wmem 16MB / slow_start_after_idle=0 / mtu_probing=1` 组合：

| 对 | 调优 | 基线 |
|---|---|---|
| 1 | 15,186 | 12,895 |
| 2 | 14,265 | 16,000 |
| 3 | 15,349 | 15,432 |
| 中位 | 15,186 | 15,432 |

-1.6%、方向不一致 → 噪声内，未改默认。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy → 0
cargo test --workspace → 341 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS
                        QUICK_EXIT=0 / TOTAL=341
```

## 4. 文档

- 新增 [docs/46-系统调优清单.md](../46-系统调优清单.md)，汇总 socket/tokio/TCP/OS/客户端各项结论与复现命令。

## 5. 下一步

- R933：`tcp_fastopen=3`（服务端 TFO）评估、`SO_BUSY_POLL`（若 WSL 支持）、`accept` 分发（多 listener/SO_REUSEPORT）；
- 或转消费侧 socket 调优（pull 连接）。

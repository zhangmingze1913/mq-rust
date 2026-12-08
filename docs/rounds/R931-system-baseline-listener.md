# R931 · 系统调优基线：tokio/TCP/socket/OS 现状与 listener 调优

> 日期：2026-12-08
> 目标：系统性调优 tokio、TCP、socket、软件、网络、操作系统
> 结果：记录 WSL 现状（8 核、somaxconn 4096、netdev_max_backlog 1000、cubic、wmem 4MB、ulimit 10240）；listener 改为 TcpSocket + reuseaddr + backlog 4096，基准 **+0.1%（持平）**，作为连接突发/重启的健壮性改动保留。

---

## 1. 现状采集

| 项 | 值 |
|---|---|
| CPU | 8 |
| 内核 | 6.18.58.1-microsoft-standard-WSL2 |
| `net.core.somaxconn` | 4096 |
| `net.core.netdev_max_backlog` | 1000 |
| `net.ipv4.tcp_rmem` | 4096 / 131072 / 33554432 |
| `net.ipv4.tcp_wmem` | 4096 / 16384 / 4194304 |
| `tcp_congestion_control` | cubic |
| `tcp_tw_reuse` | 2 |
| `tcp_fastopen` | 1（仅客户端语义） |
| `ulimit -n` | 10240 |
| tokio runtime | `#[tokio::main]` 默认（worker = 8） |

## 2. listener 调优（保留）

`TcpListener::bind` → `TcpSocket::new_v4/v6` + `set_reuseaddr(true)` + `listen(4096)`：

| 对 | 新 | 旧 |
|---|---|---|
| 1 | 14,706 | 14,641 |
| 2 | 14,482 | 13,468 |
| 3 | 13,784 | 14,461 |
| 中位 | 14,482 | 14,461 |

基准 **+0.1%（持平）**：本负载只有 4 条连接，accept backlog 不是瓶颈；改动保留用于突发连接与快速重启（reuseaddr）。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy → 0（移除未使用的 TcpListener 导入）
cargo test --workspace → 341 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS，QUICK_EXIT=0 / TOTAL=341
```

## 4. 下一轮

- R932：OS sysctl A/B（`netdev_max_backlog`、`tcp_slow_start_after_idle=0`、`tcp_wmem` 上限、`somaxconn`），同批测量；
- R933：tokio worker 线程数（`TOKIO_WORKER_THREADS` 2/4/8）与 `tcp_fastopen` 评估。

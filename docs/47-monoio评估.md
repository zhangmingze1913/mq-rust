# 替换 tokio 为 monoio 的预期收益分析（R938）

> 日期：2026-12-08
> 结论先行：**在当前架构与负载下，预期吞吐收益 ≈ 0，CPU 节省上限约 0.02–0.05 核/实例，p999 由刷盘间隔主导、与调度器无关；迁移属重写级，不建议替换。**
> 依据全部来自本会话的实测（release 构建、WSL 回环），不含未验证的推测性数字。

---

## 1. 现状数据（本会话实测）

| 指标 | 数值 | 来源 |
|---|---|---|
| broker CPU（异步 4 线程） | **0.14 核 @ 14,567 TPS**（≈9.6µs CPU/条）；0.14 核 @ 19,861 TPS（≈7.05µs/条） | `/proc/<pid>/stat` 采样 |
| 纯 store 追加（release，batch=1，100k） | wall **710ms（7.1µs/条）**；user 0.55s（5.5µs/条）、sys 0.29s（2.9µs/条） | `bench-store` |
| 消费 | 1,463 TPS 时 broker **0.01 核** | 消费采样 |
| p999 | flush 200ms→**43ms**、默认 5–17ms、2000ms→**3.5ms** | R917 |
| 客户端调优 | `retry0` +11.4%、`callback16` +6.9%；更多线程/独立实例均为负 | R927/R928 |

关键点：**store 自身的 CPU（user 5.5µs + sys 2.9µs/条）已经占掉 broker 总 CPU 的绝大部分**；运行时与网络可压缩的空间有限。

## 2. 为什么 monoio 不会提升吞吐

1. **吞吐由客户端/网络决定**：broker 每核服务能力约 `1/9.6µs ≈ 104k msg/s`，4 个 worker 远超实测 18–20k TPS；即使把 broker CPU 减半（0.14→0.07 核），TPS 也不会变（客户端饱和，R927 已证）。
2. **io_uring 省的是 syscall/调度开销**：store-only 的 sys 约 2.9µs/条，其中 commitlog 与 CQ 的写入不可避免；网络读写每条仅约 1.2 次 syscall（R921：异步 6.7 帧/读），可节省的绝对量很小。
3. **尾延迟不归调度器**：p999 由 flush 间隔主导（3.5–43ms），io_uring 的批处理无法改变刷盘停顿。

## 3. 迁移成本与风险（代码事实）

| 项 | 现状 |
|---|---|
| tokio API 使用 | **189 处**：`time` 49、`spawn` 36、`sync` 25、`net` 15、`io` 14、`select` 3、`runtime` 2 |
| TLS | `tokio-rustls`（`TlsAcceptor`） |
| raft 传输 | **tonic gRPC 强依赖 tokio**（`mq-raft`），monoio 无等价生态 |
| 运行时模型 | monoio 为 thread-per-core + `!Send` future，现有跨任务共享（`Arc<RwLock/Mutex>`、通道）需重构 |
| 平台 | io_uring 仅 Linux；项目仍需 Windows 构建/测试 |
| 工具链 | tokio-console 等不可用，排障成本上升 |

结论：这不是"换一个 runtime"，而是**网络层 + TLS + raft 传输 + 并发模型**的整体重写。

## 4. 在什么情况下值得考虑

- broker CPU 成为瓶颈（如单节点 >100k msg/s，或小消息导致每核吞吐受限）；
- store 写入先改成异步/批量化（否则 io_uring 只能覆盖网络 I/O 这一小块）；
- 先证明确有 epoll 唤醒造成的尾延迟（当前 p999 由 flush 主导，不满足）。

## 5. 若坚持探索，建议的分阶段路径

| 阶段 | 内容 | 成本/判据 |
|---|---|---|
| 0 | 用 `tools/netprobe/io_uring_probe.c` 验证环境；把 store 写入批量化并测 sys/条占比 | 低；若 sys 占比 <1µs/条则直接放弃 |
| 1 | 只把连接读写换成 monoio 前端，store 仍由 tokio 线程执行（跨运行时通道） | 中；测出网络层收益上限 |
| 2 | 全量迁移 | 高；仅当阶段 1 >10% 且有 raft/TLS 替代方案 |

## 6. 复现命令

```bash
# broker CPU 采样（异步 20k）
bash /root/cpu_split.sh            # 本会话脚本；源码思路见 docs/39 §52
# 纯 store 追加耗时（release）
cargo build --release -p mq-broker --bin bench-store
time ./target/release/bench-store --store-root /tmp/bs --messages 100000 --batch 1
# io_uring 环境探测
gcc -O2 -o /tmp/io_uring_probe tools/netprobe/io_uring_probe.c && /tmp/io_uring_probe
```

## 7. 结论

- **不建议替换 tokio**；预期收益不足以覆盖重写风险。
- 若目标是提升异步吞吐，继续在客户端配置（retry0/callback）与 store CPU 上投入更划算；
- 若目标是验证 io_uring，按第 5 节阶段 0/1 做隔离试验，而不是直接全量迁移。

> 边界：以上为 WSL 回环、4 连接、release 构建下的结论；多机高连接场景需重新评估。

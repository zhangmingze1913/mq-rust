# R933 · socket 缓冲区调优（负结果，env 开关保留）

> 日期：2026-12-08
> 目标：socket 层系统性调优
> 结果：把监听 socket 的 `SO_SNDBUF`/`SO_RCVBUF` 设为 256KB（Linux 会继承给 accept 的连接）后 **-11.9%（中位）**，默认内核自动调优更优；开关保留为 env（默认不生效）。

---

## 1. 改动

listener 构建时读取可选环境变量：

```text
MQ_SOCKET_SNDBUF / MQ_SOCKET_RCVBUF（字节，>=4096）
```

- 未设置时保持内核默认，行为不变；
- 设置时调用 `TcpSocket::set_send_buffer_size` / `set_recv_buffer_size`（Linux 上监听 socket 的缓冲区会被 accept 的连接继承）。

## 2. A/B（release、3 对、异步 4 线程）

| 对 | 256KB 缓冲 | 默认 |
|---|---|---|
| 1 | 16,807 | 19,380 |
| 2 | 18,215 | 16,807 |
| 3 | 16,038 | 19,066 |
| 中位 | 16,807 | **19,066** |

**-11.9%**：回环 + 1KB 小消息场景下，更大的 socket 缓冲没有收益，反而可能放大批处理/延迟效应。默认交给内核。

## 3. 结论

- socket 缓冲区不调优（内核默认最佳）；
- 保留 env 开关用于其它网络条件（高 BDP/跨机）的实验，默认关闭。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy → 0
cargo test --workspace → 341 passed
acceptance.sh quick → 见 docs/46 记录
```

## 5. 下一步

- R934：SO_REUSEPORT 多 listener（tokio accept 并发）评估；
- 或 `TCP_FASTOPEN` 服务端（需额外的 setsockopt，WSL 支持未知）——先做可行性探测。

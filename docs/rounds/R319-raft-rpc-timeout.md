# R319 · Raft RPC 超时与 TCP_NODELAY

> 日期：2026-11-30  
> 结果：`NetworkClient` 增加 2s RPC 超时、失败后重连；TCP 连接启用 `TCP_NODELAY`，避免小包延迟与挂起请求长期占用连接。

---

## 1. 变更

- `call_with_timeout`：`exchange` 外层 `tokio::time::timeout(2s)`；
- 超时后关闭当前连接、重连一次；
- `TcpStream::set_nodelay(true)`：
  - 客户端 connect 后；
  - 服务端 accept 后。

## 2. 动机

Kiri 中 broker 2/3：

```text
timeout while requesting vote: timeout after 1.5s
HeartbeatWorker ... Elapsed
```

TCP 已建立但 Raft RPC 无响应；挂起请求可能长期占用 `conn` mutex。超时+重连避免级联阻塞，NODELAY 降低小包延迟。

## 3. 验证

```text
mq-raft: 7 项通过
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 2s 超时硬编码；
- 未在 Kiri 重建镜像复测；
- 不保证修复容器网络/运行时阻塞根因。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

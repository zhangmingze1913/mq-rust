# R320 · Raft 每 RPC 独立连接

> 日期：2026-11-30  
> 结果：移除 `NetworkClient` 的共享连接 Mutex，改为每个 Raft RPC 新建 TCP 连接（2 次尝试），避免 slow append 阻塞心跳/投票。

---

## 1. 问题

原实现：

```text
NetworkClient { conn: Mutex<Option<TcpStream>> }
```

同一目标的 append/vote/heartbeat 共用一条连接并串行化。一个慢 RPC 会让后续心跳/投票排队，最终：

```text
timeout while requesting vote
HeartbeatWorker ... Elapsed
```

## 2. 变更

- 删除 `conn` 字段与 Mutex；
- `call` 每次：
  1. `TcpStream::connect`；
  2. `set_nodelay(true)`；
  3. `call_with_timeout`（2s）；
  4. 失败重试一次；
- 服务端仍复用连接循环读取。

代价：每次 Raft RPC 多一次 TCP 握手；本地/容器网络开销可接受。

## 3. 验证

```text
mq-raft: 7 项通过
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未重建 Kiri 镜像复测；
- 每 RPC 建连在高吞吐下可能增加延迟；
- 没有连接池/多路复用。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

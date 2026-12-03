# R541 · Raft RPC 短连接与选主分析

> 日期：2026-12-03  
> 结果：代码审查确认每次 Raft RPC 都新建 TCP 连接（有意避免队头阻塞）；结合 R540 的 13 条 `raft rpc timeout` 与 leader_changes=3，选主更可能来自宿主长停顿，而非连接复用。

---

## 1. 代码事实

```rust
/// One connection per RPC: Raft heartbeats and votes must not head-of-line
/// block behind a slow append on a shared connection.
async fn call(&self, req: &RpcRequest) -> Result<RpcResponse, String> {
    let mut stream = TcpStream::connect(&self.addr).await?;
    ...
}
```

- 每次 append_entries / vote / forward / snapshot 都新建连接；
- 好处：心跳不会被大 Append 阻塞；
- 代价：连接数高、握手与内核队列开销。

## 2. R540 证据

```text
raft rpc timeout 日志：13 条
leader_changes：3
failed：22,016 / sent 626,688（3.5%）
p99：11.5s
```

- 连接握手本身不可能造成 15s 停顿；
- 更可能是宿主 I/O/CPU 长停顿导致心跳/复制一起卡住；
- 也可能是 follower 处理大 Append 时单线程阻塞。

## 3. 可做的实验

1. 在 `call` 中记录 connect/roundtrip 分段时间，确认是否连接慢；
2. 固定 cpuset、关闭其它容器后复测 leader_changes；
3. 为 heartbeat 单独保留长连接（与数据连接分离）；
4. 限制单次 Append 条目数，避免 follower 长时间处理一个请求。

## 4. 本轮结论

- 不做代码改动，先避免在没有分段数据时引入连接复用风险；
- 默认 5s RPC 超时 + 15s 选举保留；
- 不宣称 5 万 TPS。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

# R542 · `/raft/state` 增加 RPC connect/exchange 耗时

> 日期：2026-12-03  
> 结果：`mq_raft::rpc_stats()` 返回累计连接耗时与往返耗时，`/raft/state` 暴露 `rpc_connect_us`、`rpc_exchange_us`，用于区分“连接慢”与“处理慢”。

---

## 1. 变更

```rust
static RPC_CONNECT_US: AtomicU64;
static RPC_EXCHANGE_US: AtomicU64;

pub fn rpc_stats() -> (u64, u64);
```

`NetworkClient::call`：

```text
connect 开始/结束 -> RPC_CONNECT_US
call_with_timeout 开始/结束 -> RPC_EXCHANGE_US
```

Admin：

```json
{"rpc_connect_us":1234,"rpc_exchange_us":5678}
```

## 2. 用途

R541 无法区分 15s 停顿发生在连接还是处理；现在跑 600s 后：

- 若 `rpc_connect_us` 占比高 → 连接/accept/内核队列问题；
- 若 `rpc_exchange_us` 占比高 → follower 处理或网络传输；
- 两者都低但 leader_changes 高 → 心跳调度/宿主停顿。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 后续

- 构建镜像跑 600s；
- 对比 connect/exchange 与 leader_changes；
- 决定是否限制单次 Append 条目或复用连接。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

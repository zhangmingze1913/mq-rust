# R543 · 限制单次 Append 条目数（默认 64）

> 日期：2026-12-03  
> 结果：openraft `max_payload_entries` 从默认 300 降到 64（可配 `MQ_RAFT_MAX_PAYLOAD_ENTRIES`），避免一次 Append 携带 300×256≈7.6 万条消息、阻塞 follower。

---

## 1. 证据

R542 60s 后 leader `/raft/state`：

```text
rpc_connect_us=16,993,918
rpc_exchange_us=55,809,957
```

- exchange 是 connect 的 3.3 倍；
- 每个客户端批次 256 条 = 一个 Raft entry；
- openraft 默认一次 Append 最多 300 个 entry ≈ 76,800 条消息；
- follower 单次处理过大，造成长尾和 RPC 超时。

## 2. 变更

```rust
max_payload_entries: env_ms("MQ_RAFT_MAX_PAYLOAD_ENTRIES", 64)
```

- 默认一次最多 64 个 entry ≈ 16,384 条消息；
- 更多往返，但单次处理时间可控；
- 可按环境调大。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 60s/600s 的 `rpc_exchange_us` 是否下降；
- p99 与 failed 是否改善；
- 吞吐是否因往返增多而下降。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

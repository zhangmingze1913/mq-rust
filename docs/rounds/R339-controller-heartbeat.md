# R339 · Controller 心跳与存活选举

> 日期：2026-11-30  
> 结果：ControllerState 增加 heartbeats；`/controller/heartbeat` 更新存活时间；`elect` 只从 10s 内存活 broker 中选主。

---

## 1. 变更

`ControllerState`：

```json
{
  "epoch": 1,
  "master": "b:10911",
  "sync_state_set": ["a:10911", "b:10911"],
  "heartbeats": { "a:10911": 1000, "b:10911": 3000 }
}
```

- `heartbeat(addr, now)`：注册并记录时间；
- `alive(now, ttl)`：过滤 TTL 内的心跳；
- `elect(now, ttl)`：优先当前 master（若存活），否则选第一个存活者；master 变化才 epoch+1。

Admin：

```text
POST /controller/heartbeat?addr=...
POST /controller/elect
```

## 2. 测试

新增 `elect_requires_alive_broker_and_fails_over`：

```text
a/b 心跳 -> elect=a
a 过期、b 重新心跳 -> elect=b（epoch+1）
全部过期 -> None
```

集成测试增加 heartbeat 断言。

```text
workspace: 116 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 心跳由外部调用，broker 尚未自动上报；
- TTL 硬编码 10s；
- 仍不是 DLedger Controller RPC。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（116 项）
```

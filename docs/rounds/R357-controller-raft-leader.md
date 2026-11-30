# R357 · Controller Master 对齐 Raft Leader

> 日期：2026-11-30  
> 结果：Broker 心跳携带 `leader` 标志；NameServer 选主优先 Raft leader；实测 master 与 `leaders` 一致指向 `mq-broker-3`。

---

## 1. 变更

Broker：

```text
raft_leader: Arc<AtomicBool> 每 200ms 由 raft.is_leader() 更新
心跳: /controller/heartbeat?addr=...&leader=true|false
```

NameServer：

- `ControllerState.leaders: HashMap<String,bool>`；
- `heartbeat_with_leader`；
- `elect` 优先选择存活且 `leader=true` 的 broker，其次当前 master，最后第一个存活者。

## 2. 实测

```json
{
  "epoch": 1,
  "master": "mq-broker-3:10921",
  "leaders": {
    "mq-broker-3:10921": true,
    "mq-broker-1:10921": false,
    "mq-broker-2:10921": false
  }
}
```

master 与 Raft leader 一致。

## 3. 测试

新增 `elect_prefers_raft_leader`。

```text
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 切换仍有 5s 心跳周期延迟；
- 无 fencing 自动触发；
- 仍是 HTTP Controller。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

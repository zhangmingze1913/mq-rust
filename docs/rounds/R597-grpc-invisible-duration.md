# R597 · 5.x gRPC：不可见时长与 ChangeInvisibleDuration

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：gRPC 消费增加**不可见窗口**——已投递未 ack 的消息在窗口内不再投递；`ChangeInvisibleDuration` 可提前/延后可见时间触发重投。测试 187 → 188。

---

## 1. 问题

R595 的 `ReceiveMessage` 只按已提交位点读：同一条消息在下一次 `ReceiveMessage`（同一 group）会**立即重复投递**；也没有 5.x 的 receipt handle 续期语义。这会让简单消费者无法实现“处理中”状态。

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

### 2.1 不可见表

- `MessagingSvc` 新增 `invisible: Arc<Mutex<Vec<InvisibleEntry>>>`；
- `InvisibleEntry { group, topic, queue_id, offset, visible_at: Instant }`；
- 每次操作先清理过期条目（`visible_at <= now`）。

### 2.2 ReceiveMessage

1. 起始位点 = `store.query_offset(group, topic, queue)`；
2. 计算本次 `invisible_for = duration_ms(request.invisible_duration, 60_000)`（默认 60s）；
3. 过滤：跳过该 (group, topic, queue) 中仍在不可见窗口内的 offset；
4. 命中消息写入不可见表（`visible_at = now + invisible_for`），最多 `batch_size` 条（`store.read` 最多取 `batch*2` 条用于跳过不可见项）。

### 2.3 AckMessage

- 去掉该 offset 的不可见表项；
- 仅当 `offset >= committed` 时把已提交位点推进到 `offset+1`（避免乱序 ack 让位点回退）。

### 2.4 ChangeInvisibleDuration（新 RPC）

- 解析 receipt handle（`group/topic/queue/offset`）；
- 找到不可见项则更新 `visible_at = now + 新时长`，不存在则插入；
- 时长为 0 表示**立即可见**（用于立即重投）；
- 非法 receipt handle → `BAD_REQUEST`。

## 3. 测试（+1）

`grpc_invisible_duration_controls_redelivery`：
1. 发送 2 条（`inv-0`/`inv-1`）；
2. `ReceiveMessage(batch=2, invisible=60s)` → 收到 2 条；
3. 再次 `ReceiveMessage` → **0 条**（都在不可见窗口）；
4. 对 `inv-1` 调用 `ChangeInvisibleDuration(0s)` → `OK`；
5. 再次 `ReceiveMessage` → **只有 `inv-1`**（`inv-0` 仍不可见）；
6. ack `inv-1` → 位点推进到 2 → 再 `ReceiveMessage` 返回 0 条。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 188 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 持久化 | 不可见表在内存中：broker 重启后丢失（未 ack 消息会按已提交位点重新投递，语义上仍 at-least-once） |
| 多实例 | 单 broker 进程内有效；多副本部署需共享/路由到 owner |
| `auto_renew` | 未实现自动续期 |
| 投递次数 | 重投时 `delivery_attempt` 未递增 |
| 乱序 ack | 只保证位点不回退，未维护区间完成表 |
| 过滤/长轮询/认证 | 仍未实现 |

## 5. 下一步

- R598：`Telemetry`/`NotifyClientTermination`（客户端生命周期）或 `EndTransaction`（事务消息 gRPC 入口）；也可回到 4.9.8 侧补 `suggestWhichBrokerId` 读扩散（G6）。按 5.x 完整性优先 Telemetry。

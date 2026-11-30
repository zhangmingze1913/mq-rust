# R342 · Controller 心跳自动选主

> 日期：2026-11-30  
> 结果：NameServer 收到心跳后自动 `elect`；3 broker 上报后 controller.json 自动选出 `mq-broker-1` 为 master。

---

## 1. 变更

NameServer `/controller/heartbeat`：

```text
heartbeat(addr, now)
elected = elect(now, 10s)
save()
```

首个心跳即触发选主；后续心跳在 master 存活时保持幂等。

## 2. 实测

3 broker 启动 60s 后：

```json
{
  "epoch": 1,
  "master": "mq-broker-1:10921",
  "sync_state_set": [
    "mq-broker-1:10921",
    "mq-broker-2:10921",
    "mq-broker-3:10921"
  ],
  "heartbeats": {
    "mq-broker-2:10921": 1796037705707,
    "mq-broker-1:10921": 1796037705650,
    "mq-broker-3:10921": 1796037705824
  }
}
```

- 地址已是 `--advertise`（R341 修复）；
- master 自动选出；
- epoch=1。

## 3. 验证

```text
mq-namesrv: 3 项通过
workspace: 117 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仍为 HTTP Controller；
- 心跳 TTL 10s，master 失活要等 TTL 后由下一次心跳触发切换；
- 没有 fencing/epoch 下发到 broker。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（117 项）
```

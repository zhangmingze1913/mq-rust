# R412 · 10s 心跳：切换 20s，但 600s 降到 689k

> 日期：2026-12-01  
> 结果：10s 心跳 + 30s TTL 使 master 切换 ≤20s，但 600s 仅 687,616，p99 127s；已回退 30s/90s。

---

## 1. 切换

`kill mq-broker-3` 后 20s：

```json
{
  "alive": ["mq-broker-1", "mq-broker-2", "mq-broker-3"],
  "elected": "mq-broker-2",
  "master": "mq-broker-2"
}
```

切换成功，旧 broker 在 TTL 内仍列 alive。

## 2. 600s

```text
sent=687,616
failed=47,360
received=719,808
p50=117ms
p99=126,792ms
```

## 3. 对照

| 心跳/TTL | sent | p50 | p99 | 切换 |
|---|---|---|---|---|
| 30s/90s | 1.0–1.14M | 88–100ms | 13–25s | 最坏 90s |
| **10s/30s** | **687,616** | 117ms | 127s | ≤20s |

## 4. 判断

- 10s 心跳把切换从 90s 降到 20s；
- 但 600s 吞吐下降约 35–40%，p99 明显恶化；
- 当前以吞吐优先，回退默认 30s/90s；
- 需要更轻的故障检测（如只读探测/独立线程）再兼顾。

## 5. 回退

```text
broker --controller-heartbeat-ms 默认 30000
namesrv --controller-ttl-ms 默认 90000
```

## 6. 验证

```text
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

# R411 · Controller 视图实测与故障切换延迟

> 日期：2026-12-01  
> 结果：`/controller/view` 正常返回；kill master 后 12s 视图仍是旧 master，原因是心跳 30s + TTL 90s。

---

## 1. 视图

```json
{
  "addr": "mq-broker-1:10921",
  "alive": ["mq-broker-1:10921", "mq-broker-3:10921"],
  "elected": "mq-broker-3:10921",
  "fenced": false,
  "master": "mq-broker-3:10921"
}
```

- Broker 缓存最近一次心跳响应；
- 响应暂不含 epoch/sync_state_set。

## 2. 故障切换

`docker kill mq-broker-3` 后 12s：

```json
{
  "alive": ["mq-broker-1:10921", "mq-broker-3:10921"],
  "master": "mq-broker-3:10921"
}
```

- 旧 master 仍在 alive；
- 未触发重新 elect。

## 3. 原因

- Broker 心跳默认 30s（R373）；
- Controller TTL 默认 90s；
- 因此故障检测最坏 90s，12s 内不会切换。

## 4. 建议

- 心跳 10s + TTL 30s，切换 ≤30s；
- 需要重新做 600s 性能矩阵，确认 10s 心跳的代价；
- Controller 响应补 epoch/sync_state_set。

## 5. 质量门禁

```text
workspace: 130 项通过（代码未变）
```

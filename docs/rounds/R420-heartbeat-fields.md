# R420 · Controller 心跳响应补 epoch/syncStateSet/leaders

> 日期：2026-12-01  
> 结果：`/controller/heartbeat` 响应新增 `epoch`、`syncStateSet`、`leaders`，Broker 的 `/controller/view` 随之可见完整状态。

---

## 1. 变更

```json
{
  "addr": "...",
  "alive": [...],
  "master": "...",
  "elected": "...",
  "fenced": false,
  "epoch": 2,
  "syncStateSet": ["...", "..."],
  "leaders": {"...": true}
}
```

## 2. 影响

- Broker 心跳线程原样缓存响应体；
- `GET /controller/view` 现在包含完整 Controller 状态；
- 未改变 Broker 行为（仍只消费 `fenced`）。

## 3. 验证

```text
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未做 HTTP 层快照测试；
- `leaders` 可能包含离线 broker；
- 未消费 master/epoch 做路由。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

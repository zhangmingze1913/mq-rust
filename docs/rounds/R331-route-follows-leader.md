# R331 · Namesrv 路由跟随当前 Raft Leader

> 日期：2026-11-30  
> 结果：Raft leader 每 500ms 重发路由；namesrv 仅在地址变化时递增 epoch，避免路由停留在旧 leader。

---

## 1. 现象

smoke 日志：

```text
route lookup topic="TBW102" broker=mq-broker-3:10921
```

实际 leader 为 broker1，但 namesrv 路由指向 broker3，导致客户端写入 follower 后挂起/超时。

## 2. 原因

- `spawn_raft_route` 只在 leader 状态**首次变化**时 POST `/broker/{addr}`；
- 选举抖动时旧 leader 的地址可能残留；
- namesrv `/broker` 每次 POST 都 `epoch += 1`，不能安全地周期重发。

## 3. 变更

- Raft route 线程在 leader 期间每 500ms POST 一次；
- namesrv `/broker/{addr}`：
  - 地址未变：不递增 epoch；
  - 地址变化：更新并递增 epoch。

这样路由会跟随当前 leader，epoch 不会因心跳式重发膨胀。

## 4. 验证

```text
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 无 leader 时最后一次路由仍保留；
- 未在 Kiri 复测 smoke；
- `/broker` 仍是单地址静态路由，不是完整 Broker 注册表。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```

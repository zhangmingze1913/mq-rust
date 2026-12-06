# R796 · `ADJUST_CONSUMER_THREAD_POOL(213)` 实现

> 日期：2026-12-06
> 计划来源：请求码覆盖复核（213 未实现）
> 结果：213 转发给消费端并返回其响应。测试 322 → 323。

---

## 1. 实现

- `protocol`：`ADJUST_CONSUMER_THREAD_POOL = 213`；
- `server` 数值分支 `213`：读取 `consumerGroup`/`clientId`，经既有 `forward_to_consumer`（带 opaque 关联与 5s 超时）转发 213 到消费端，返回客户端响应；
- 缺 group → `SYSTEM_ERROR`；消费端不在线时沿用 `CONSUMER_NOT_ONLINE`。

## 2. 测试（+1）

`adjust_thread_pool.rs::adjust_thread_pool_is_proxied_to_the_consumer`：
1. 消费连接心跳注册 `adjust-group/cid-213`；
2. 消费线程收到 213 后回 `SUCCESS` + `threadPoolNums=8`；
3. 管理端发 213 → `SUCCESS`，响应 ext `threadPoolNums == "8"`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 323 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 方向 | broker → 消费端代理，不修改 broker 本地状态 |
| 超时 | 5s（与 307/309 一致） |
| clientId 缺省 | 广播到该 group 任一在线消费端 |

## 4. 下一步

- R797：终审归档到 323 项；或 full/docker 轮换回归。

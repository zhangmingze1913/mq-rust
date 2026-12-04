# R592 · 客户端发送重试与路由刷新

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M5/客户端健壮性
> 结果：`Producer::send` 从“一次失败即返回”改为 **3 次尝试**（对齐 RocketMQ `retryTimesWhenSendFailed=2`）；每次失败**丢弃路由缓存**，下次重新向 NameServer 查询；`Invalid/Config` 错误不重试。测试 181 → 183。

---

## 1. 问题

R589–R591 的客户端实现中，`send` 只尝试一次：broker 短暂不可达、或路由缓存的地址已下线，调用方立即收到错误；缓存的 `TopicRouteData` 也永不失效——与 RocketMQ producer“失败换队列/重查路由”的语义差距明显，也是 HA 场景下最容易被放大的缺陷。

## 2. 实现（`crates/mq-client/src/lib.rs`）

- 新增 `pub const SEND_ATTEMPTS: usize = 3`（1 次首发 + 2 次重试，对齐 `retryTimesWhenSendFailed=2`）。
- `Producer::send` 改为循环：
  1. `try_send(&message)`：解析路由（缓存命中则用缓存）→ 选队列（`queue_id < 0` 时轮转）→ 组 `SEND_MESSAGE_V2` → `invoke` → 校验响应码；
  2. 失败且**不是** `MqError::Invalid/Config`（参数/配置错误重试无意义）→ `*route = None` 使缓存失效，进入下一次尝试；
  3. 3 次均失败返回最后一次错误。
- `try_send` 从原 `send` 抽取，消息体用 `Bytes::clone`（零拷贝）。

## 3. 语义

| 场景 | 之前 | 现在 |
|---|---|---|
| broker 连接失败 | 立即报错 | 丢弃路由、重查 namesrv、最多 3 次 |
| 缓存的 broker 地址下线 | 永久失败 | 下次尝试重新路由 |
| 参数非法（如空 topic 校验错误） | 报错 | 仍立即报错（不重试） |
| 重试的幂等性 | — | 每次尝试重新生成 `UNIQ_KEY`；**语义为 at-least-once**，服务端按 msgId 去重尚未实现（R590 已有重复 msg_id 幂等，按 broker 侧 msg_id 判重） |

## 4. 测试（+2）

| 用例 | 断言 |
|---|---|
| `send_retries_after_route_refresh` | namesrv 第一次返回**不可达**地址、第二次返回真实 broker 地址 → `send` 成功且路由查询次数 ≥2 |
| `send_fails_after_all_attempts` | namesrv 始终返回不可达地址 → `send` 失败，且路由查询次数恰为 3（每次尝试都重查） |

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 183 passed / 0 failed
```

## 5. 未覆盖

| 项 | 说明 |
|---|---|
| 退避 | 重试无 sleep/backoff（连接拒绝时立即重试） |
| 多 broker 故障转移 | `route_of` 只取第一个 broker；不会在兄弟 broker 间切换 |
| 队列轮转 | 用户指定 `queue_id >= 0` 时重试仍打同一队列 |
| 消费端重试 | `Consumer::pull` 无重试（语义上由调用方控制位点） |
| 幂等/去重 | 重试可能产生重复消息（at-least-once） |

## 6. 下一步

- R593：broker 侧按 `msg_id/UNIQ_KEY` 去重（把客户端 at-least-once 收敛为幂等），或 M5 gRPC 5.x 数据面最小闭环；也可补 `route_of` 的 broker 故障转移。

# R630 · 5.x SDK 冒烟诊断：卡在 send（进行中）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18（R629 遗留）
> 结果：把 R629 的"Producer 构建超时"缩小为 **build 成功、首条 send 失败**；确认 QueryRoute 响应正确、send 期间**没有到 broker 端点的 TCP 连接、也没有 SendMessage RPC**；排除 brokerName / endpoint scheme 两个猜测。测试保持 228。

---

## 1. 定位过程（逐步二分）

在 `tools/sdk-smoke/Smoke.java` 中加入阶段打印（provider → producer-build → send-loop → send-first）、send 计时与 cause 链打印；服务端在 7 个 Messaging 处理器加 `tracing::debug!`，并打印 QueryRoute 响应的队列数/host/port。

关键输出（`RUST_LOG=info,mq_broker=debug`）：

```text
STAGE provider        t=...374
STAGE producer-build  t=...460
STAGE send-loop       t=...230
STAGE send-first      t=...231
SEND_FAILED after 14236ms
SMOKE_EXCEPTION java.util.concurrent.CancellationException: Task was cancelled
```

服务端收到的 RPC：

```text
rpc=QueryRoute    (1)
rpc=QueryRoute response topic=sdk-smoke-topic queues=2 host=127.0.0.1 port=<grpc> broker=...
rpc=Telemetry     (1)
```

- **Producer.build 成功**（QueryRoute ≈ 0.4s 内完成，Telemetry 随后建立）；
- 首条 `producer.send()` 在 ~14.2s 后被取消（`CancellationException`，无 cause），期间服务端**没有收到 SendMessage**；
- 在 send 阶段抓 `/proc/net/tcp`：只有 gRPC 端口的 LISTEN 项，**没有到该端口的 ESTAB**（即客户端在这一阶段根本没有发起新的 TCP 连接）。

## 2. 已排除的猜测（各跑一次真实冒烟）

| 猜测 | 改动 | 结果 |
|---|---|---|
| `Broker.name` 用 host:port 不合法 | 改成 `broker-a` | 仍同样失败 |
| 端点 scheme 必须为 DOMAIN_NAME | `AddressScheme::DomainName` | 仍同样失败 |
| 需要服务端先发一帧 telemetry ack | 打开流即发 `Status OK` | 仍同样失败 |
| QueryRoute 响应缺队列/端点 | 打印确认 2 队列、host/port 正确 | 响应正确 |

以上实验均已回滚，仅保留调试用 `tracing::debug!` 与 QueryRoute 响应诊断日志。

## 3. 结论与下一步

当前事实：**route 已拿到，但 SDK 在 send 阶段未向 broker 端点发起连接**。最可能的方向：

1. SDK 内部对 `MessageQueue` 的可写性/类型过滤（permission、accept_message_types、broker id）在客户端侧失败，进入重试直到超时；
2. 或 SDK 在创建 broker 专用 RpcClient 时失败（TLS/命名解析），但未打印日志。

R631 建议：

- 绑定 SDK 可用的日志实现（shaded slf4j 需要 `org.apache.rocketmq.shaded.org.slf4j.impl.StaticLoggerBinder`，或改用 5.1.x 客户端对比）；
- 用上游 5.x broker 的 QueryRoute 响应做 **字段级 diff**（可用官方 broker 镜像或源码阅读）；
- 在 SDK 侧反射打印 `route.getMessageQueues()` 的每个队列字段，确认过滤发生在哪一步。

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 228 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → QueryRoute/Telemetry 成功，send 于 ~14s 取消（见 §1）
```

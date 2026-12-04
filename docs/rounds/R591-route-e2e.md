# R591 · 全链路：NameServer 路由 → broker → client

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M5（路由联调）
> 结果：新增全链路端到端——进程内 NameServer + 真实 `mq-broker` 进程（注册/心跳）+ `mq-client` **只配 NameServer 地址**完成 105 路由查询 → 310 发送 → 11 拉取。测试 180 → 181。

---

## 1. 背景

R590 的端到端用 `Producer::with_broker/Consumer::with_broker` 直连 broker；R589 的路由查询只对 fake namesrv 验证。二者都没有验证“**broker 注册进 NameServer → client 通过 105 拿到真实地址 → 发送/拉取**”的完整链路，而这正是 RocketMQ 的部署形态。

## 2. 实现（`crates/mq-broker/tests/client_route_e2e.rs`，新）

- **NameServer**：直接调用 `mq_namesrv::server::run(NameServerConfig)`（`mq-broker` 新增 dev-dependency `mq-namesrv`，无循环），监听临时端口；`RouteTable` 为空（走注册路径，不用静态回退）。
- **Broker**：`CARGO_BIN_EXE_mq-broker` 真实进程，参数含 `--namesrv <addr>` 与 `--register-interval-ms 300`，启动后立即注册并按 300ms 心跳。
- **就绪判定**：测试用 raw `GET_ROUTEINFO_BY_TOPIC(105)` 轮询 NameServer，直到 `brokerAddrs` 中出现非空地址（≤20s），避免在注册完成前拿到空的静态路由。
- **客户端**：`Producer::new("route-producer", vec![namesrv])`、`Consumer::new(..., vec![namesrv])`——**不传 broker 地址**。
- 发送 3 条 `routed-N`，断言 broker 返回 `msgId`；再拉取并断言 body 顺序一致。
- 收尾 `kill+wait` broker、`abort` namesrv 任务、清理临时目录（启动失败路径也先回收子进程）。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 181 passed / 0 failed
```
`client_resolves_route_and_round_trips_through_namesrv` 覆盖：REGISTER_BROKER → 路由表 → 105 查询 → 310 落盘 → 11 拉取 → 客户端解码。

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 多 broker / 多队列路由 | 单 broker、单队列（queue 0） |
| 心跳/剔除 | 注册间隔已配置，但未测 broker 停机后 TTL 剔除与客户端故障转移 |
| 真 namesrv 二进制 | 用库内启动；容器里运行 `mq-namesrv` 进程待验证 |
| 客户端重试 | 路由缓存后 broker 挂掉不重查 |
| TLS/ACL | 未覆盖 |

## 5. 下一步

- R592：M5 的 **gRPC 数据面**第一项（5.x `apache/rocketmq-apis` proto：`SendMessage`/`ReceiveMessage` 最小闭环），当前 0/17；或补客户端重试与路由刷新。

# R590 · mq-client 真实 broker 端到端

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M5（客户端联调）
> 结果：新增真实进程端到端测试——以 `CARGO_BIN_EXE_mq-broker` 启动**真实 broker 二进制**（临时端口/临时目录），`mq-client` 发送 3 条消息后原样拉回。测试 179 → 180。

---

## 1. 动机

R589 的 3 个客户端测试都跑在进程内 fake broker 上：证明了帧格式与字段，但没有经过真实 `mq-broker` 的请求处理、CommitLog 写入、ConsumeQueue 与 pull 读取路径。R590 把验证升级为**真链路**。

## 2. 实现（`crates/mq-broker/tests/client_e2e.rs`，新）

- 测试属于 `mq-broker` 包 → `env!("CARGO_BIN_EXE_mq-broker")` 直接拿到刚构建的 broker 可执行文件；
- 用 3 个临时端口（`TcpListener::bind("127.0.0.1:0")` 取空闲端口）分别作为 remoting / admin / metrics，避免与并行测试冲突；
- broker 参数：`--store-root <tempdir>`、`--advertise-addr`、`--queues 4`、`--register-interval-ms 0`（不连 namesrv）、`--trace-enabled false`、独立 audit/inbox 路径；
- 启动后轮询 TCP 连接，最多 30s；失败时先 `kill+wait` 再 panic（避免僵尸进程，clippy `zombie_processes`）；
- `Producer::with_broker(addr)` 发送 3 条 `hello-N`，断言 broker 返回非空 `msgId` 且 `queue_id == 0`；
- `Consumer::with_broker(addr)` 拉取并循环等待 ≤10s，断言 3 条消息的 body 顺序完全等于发送内容；
- 结束 `kill+wait`，清理临时目录。

`crates/mq-broker/Cargo.toml` 增加 `[dev-dependencies] mq-client`（broker 不依赖 client，无循环）。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 180 passed / 0 failed
```
其中 `client_sends_and_pulls_through_a_real_broker` 覆盖：真实 remoting 编解码 → broker 解析 310 请求 → CommitLog 落盘 → pull(11) 读回 → 客户端解码 3 条消息。

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| namesrv 路由链路 | 本测试用 `with_broker` 直连；namesrv 路由在 R589 用 fake 验证，真 namesrv 进程联调待做 |
| 消费组/位点 | 客户端无 heartbeat/offset 持久化 |
| 重试/故障转移 | 单次请求失败即报错 |
| TLS/ACL | 未覆盖 |
| 容器/K8s | 仍是本机进程级验证 |

## 5. 下一步

- R591：真 namesrv + broker 的完整路由端到端（client 仅配 namesrv 地址 → 105 路由 → 310 发送 → 11 拉取），或客户端重试与连接复用；也可转 M5 的 gRPC 数据面第一项。

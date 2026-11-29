# R308 · mq-proxy 端到端测试

> 日期：2026-11-30  
> 结果：新增 Rust 集成测试，启动真实 broker gRPC + `mq-proxy` 进程，经 proxy 完成 Send/Pull 往返。

---

## 1. 测试流程

```text
1. 随机端口启动 broker gRPC（AdminSvc + BrokerStore）
2. 等待 broker channel ready
3. spawn mq-proxy 进程，指向 broker
4. 等待 proxy channel ready
5. 经 proxy SendMessage(topic=proxy-e2e, body=hello-proxy)
6. 经 proxy PullMessage(offset=0)
```

断言：

```text
send.msg_id 非空
pull 返回 1 条
msg_id / topic 一致
```

## 2. 实现

`crates/mq-broker/tests/proxy_e2e.rs`：

- `free_port()` 分配随机端口；
- `wait_channel()` 重试连接；
- 泛型 `unary<Req,Resp>` 使用 `tonic::client::Grpc` + `ProstCodec`；
- 使用 `CARGO_BIN_EXE_mq-proxy` 启动代理二进制；
- 结束 `child.kill()`。

## 3. 验证

```text
workspace: 108 项通过
cargo fmt / clippy: 通过
```

耗时约 0.7s。

## 4. 边界

- 测试进程级代理，不是 RocketMQ 5.x 官方 Proxy；
- 未覆盖 TLS/重试/负载均衡；
- 端口随机，极小概率冲突。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（108 项）
```

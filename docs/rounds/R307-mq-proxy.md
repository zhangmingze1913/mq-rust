# R307 · mq-proxy 独立 gRPC 进程

> 日期：2026-11-30  
> 结果：新增 `mq-proxy` 二进制，把自定义 `mqrust.admin.v1.Admin` gRPC 面转发到 broker；仍不是 RocketMQ 5.x 官方 Proxy。

---

## 1. 用法

```bash
mq-proxy --listen 0.0.0.0:9092 --broker http://127.0.0.1:9091
```

客户端连接 proxy 的 `9092`，proxy 转发到 broker 的 gRPC `9091`。

## 2. 实现

- `Proxy` 持有 `tonic::transport::Channel`；
- 泛型 `forward<Req,Resp>`：
  - `tonic::client::Grpc` + `ProstCodec`；
  - `PathAndQuery` 指向 `/mqrust.admin.v1.Admin/*`；
- 实现 `Admin` 全部 RPC：
  - Health/Stats/TxStatus；
  - IndexQuery；
  - SendMessage/PullMessage。

## 3. 验证

```text
workspace: 107 项通过
cargo fmt / clippy: 通过
```

`mq-proxy` 无独立端到端测试；编译与现有 gRPC 单测通过。

## 4. 边界

- 只代理自定义 proto，不是 `apache.rocketmq.v2`；
- 无负载均衡/重试/TLS 客户端配置；
- 无独立鉴权；
- 没有把 Remoting 客户端转成 gRPC。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（107 项）
```

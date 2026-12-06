# R779 · 324/325/326 回复消息：可行性结论

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（SEND_REPLY_MESSAGE=324、SEND_REPLY_MESSAGE_V2=325、PUSH_REPLY_MESSAGE_TO_CLIENT=326 未实现）
> 结论：**不实现**（本轮给出理由与替代路径）；Rust 测试保持 315。

---

## 1. 4.9.8 语义（核对 `ReplyMessageProcessor`）

1. 客户端发送 324/325（`SendMessageRequestHeader` + 属性 `REPLY_TO_CLIENT`）；
2. broker 从 message 属性取 `REPLY_TO_CLIENT`（请求方 clientId），在 **producer 连接表**中按 clientId 找 channel；
3. broker 以 326 `PUSH_REPLY_MESSAGE_TO_CLIENT` 把回复推给该客户端，并**同步等待**客户端响应；
4. `storeReplyMessageEnable=true` 时还会把回复写入存储（默认 false）。

## 2. 为什么 mq-rust 暂不实现

| 需求 | 现状 |
|---|---|
| 按 clientId 定向 producer channel | `ProducerConnections` 只按 group 广播（`send(group)`），无 clientId→channel 索引 |
| 请求/回复相关性 | 推送需要 opaque 关联与响应等待；当前 producer 通道是 fire-and-forget |
| 消费者侧 request/reply 支持 | 4.9.8 有专用 Consumer 逻辑；mq-rust 客户端未覆盖 |

这是一条独立的"broker 主动 RPC 到 producer"链路，与现有 consumer 代理（307/309/223）不同：后者有 clientId 路由与 oneshot 关联，而 producer 侧没有。

## 3. 替代路径（当前可用）

- 请求/回复可退化为普通主题：请求方发送到 request topic，响应方消费后把回复发到 reply topic，请求方消费 reply topic；
- 与 5.x gRPC 的 request/reply 语义（若有）无关，不影响 17/17 覆盖。

## 4. 影响

- 依赖 `MQClientAPIImpl.sendReplyMessage`（4.9.8 的 request/reply 模式）的场景不可用；
- 普通生产/消费、事务、延时、SDK 冒烟均不受影响。

## 5. 后续可做（若确有需求）

1. 给 `ProducerConnections` 增加 clientId→sender 索引与 opaque 关联；
2. 实现 326 推送 + 324/325 转发；
3. 增加 storeReplyMessageEnable 配置项（默认 false，与 4.9.8 一致）。

## 6. 下一步

- R780：终审归档到 315 项并把 324/325/326 写入 docs/36 的"已知缺口"。

# R409 · DLedger 原生 Remoting RPC：协议差距与决定

> 日期：2026-12-01  
> 结果：明确 DLedger 原生 RPC 未实现的边界，记录已有 HTTP 语义映射与后续所需工作，不做“伪兼容”。

---

## 1. 背景

RocketMQ 5.x 的 DLedger Controller 使用自带的 Netty RPC（非 4.x Remoting `RequestCode`）在 Controller 与 Broker 之间通信。本项目已实现等价的 HTTP Controller：

```text
POST /controller/heartbeat
POST /controller/getNextBrokerId
POST /controller/applyBrokerId?brokerId=&addr=&registerCode=
POST /controller/fence
GET  /controller/status
GET  /controller/getSyncStateSet
```

Broker 侧：

```text
.broker.meta / .broker.meta.temp
getNextBrokerId -> applyBrokerId -> promote
```

## 2. 官方流程（参考）

- 首次上线：`GetNextBrokerId` -> `ApplyBrokerId`（携带 RegisterCode）-> `RegisterBrokerToController`；
- Master 选举：Controller 通过 DLedger 元数据共识写 `ElectMaster`，再通知副本组；
- SyncStateSet 由 Master 上报，Controller shrink/expand。

参考：

- [RocketMQ persistent unique broker id](https://raw.githubusercontent.com/apache/rocketmq/develop/docs/en/controller/persistent_unique_broker_id.md)
- [RocketMQ Controller design](https://apache.googlesource.com/rocketmq/+/HEAD/docs/cn/controller/design.md)

## 3. 差距

| 能力 | 官方 | 本项目 |
|---|---|---|
| 传输 | DLedger Netty RPC | HTTP JSON |
| 注册码 | `.broker.meta.temp` + CAS | ✅ 已实现 |
| getNext/apply | RPC header | ✅ HTTP |
| RegisterBrokerToController 响应 | master/syncStateSet/epoch | ⚠️ 心跳返回部分字段，Broker 未消费 |
| ElectMaster 事件 | DLedger 日志 | ⚠️ openraft + HTTP elect |
| 客户端兼容 | Java Broker 4.9/5.x Controller 模式 | ❌ 原生 Broker 无法直接接入 |

## 4. 决定

- 不实现没有协议规范的“DLedger RPC”；
- 保持 HTTP 语义等价，文档明确非原生兼容；
- 若未来要做，需要：
  1. 抓取/阅读 `DLedgerRpcService` 的请求体与 header；
  2. 实现 Netty 长度字段帧 + JSON/二进制编解码；
  3. 对齐 `RegisterBrokerToController` 响应与 SyncStateSet 生命周期；
  4. 用官方 Broker 做互操作测试。

## 5. 质量门禁

```text
workspace: 130 项通过（无代码改动）
```

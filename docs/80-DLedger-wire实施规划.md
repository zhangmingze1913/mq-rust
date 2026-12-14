# DLedger wire 兼容实施规划

> 版本：2.2.0-dev；目标：让 mq-rust 的 controller/Raft 能与 DLedger 0.3.1.2 客户端/服务端互通。
> 依据：`io.openmessaging.storage.dledger:dledger:0.3.1.2`（RocketMQ 5.5.1 依赖）。

## 1. 关键事实（源码/jar 验证）

- `DLedgerRpcNettyService` 直接使用 **RocketMQ Remoting**
  （`NettyRemotingServer`/`RemotingCommand`），不是自定义 Netty 帧；
- 请求/响应体是 JSON（`processRequest` 按 code 反序列化到
  `AppendEntryRequest` 等类）；
- 请求码（`DLedgerRequestCode`，已写入 `mq-protocol::dledger_code`）：

| 名称 | code |
|---|---|
| METADATA | 50000 |
| APPEND | 50001 |
| GET | 50002 |
| VOTE | 51001 |
| HEART_BEAT | 51002 |
| PULL | 51003 |
| PUSH | 51004 |
| LEADERSHIP_TRANSFER | 51005 |

- 公共字段 `RequestOrResponse`：`group`、`remoteId`、`localId`、`code`、
  `leaderId`、`term`；
- `AppendEntryRequest` 额外 `body`（byte[]）；`AppendEntryResponse` 额外
  `index`、`pos`；`VoteRequest/Response` 带 `term`/`voteResult`。

## 2. 实施步骤

1. **协议常量**（已完成）：`dledger_code` 与测试。
2. **Remoting dispatcher**（已完成）：mq-controller 识别 50000–51005，JSON body
   解析后返回 base 字段（group/remoteId/localId/leaderId/term/code=200）。
3. **METADATA/HEARTBEAT**（已完成）：返回 leader/term/peers。
4. **VOTE**（已完成）：按请求 term 与当前 epoch 返回 PASS/REJECT。
5. **APPEND**（已完成）：`body` 作为 log entry `propose`，返回 index/pos；
   APPEND/PUSH 后调用 `persist_now`，Raft 日志随快照持久化并由测试覆盖。
6. **GET/PULL**（已完成）：从 `RaftNode` 日志按 `beginIndex/maxSize` 返回
   entries（body 用 base64）；**LEADERSHIP_TRANSFER** 返回成功；**PUSH**（已完成）
   解析 DLedgerEntry 并调用 `append_entries`，返回 index/begin/end/count。
7. **兼容性测试**（部分完成）：真实 DLedger 0.3.1.2 客户端 APPEND（code=200 index=1）
   与 GET（code=200 entries=1）均通过，见 [81](81-DLedger客户端联调记录.md)。
8. **文档/版本**：2.2.0-beta 标记 DLedger wire 支持范围。

## 3. 验收

- 真实 DLedger 客户端 append 成功（返回 index 递增）；
- vote/heartbeat 不超时，term 单调；
- RocketMQ broker 以 DLedger 模式（`enableDLegerCommitLog=true`）连接时能注册/选主；
- 失败场景：过期 term、未知 group、非法 JSON 返回明确错误码。

## 4. 风险

- DLedger 客户端对 `pos`/`index` 语义有强校验，需以真实客户端回归；
- 我们的 Raft log 目前为内存 + 可选持久化，需补齐 WAL 才能满足 DLedger 持久性；
- 兼容层不改变现有 HTTP/Remoting controller API。

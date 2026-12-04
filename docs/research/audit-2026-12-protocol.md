# 协议与接入层审计（2026-12）

> 审计对象：MQ-rust 仓库 `F:\DSH-code\mq-rust`，代码基线 `HEAD = b1427ce`（提交时间 2026-12-04 04:02:09 +0800）。
> 方法：只读源码。所有结论均给出 `path:line` 或函数名证据；凡本报告未核实的上游行为，统一标注「未验证」。
> 上游基准（本轮实际拉取）：
> - RocketMQ 4.9.8 `RequestCode`（95 个码）：<https://raw.githubusercontent.com/apache/rocketmq/rocketmq-all-4.9.8/common/src/main/java/org/apache/rocketmq/common/protocol/RequestCode.java>
> - 4.9.8 `ResponseCode`、`RemotingCommand`、`RocketMQSerializable`、`NettyDecoder`、`LanguageCode`、`MessageDecoder`、`MessageClientIDSetter`、`PullMessageRequestHeader`（见附录 A）
> - RocketMQ 5.x gRPC：`apache/rocketmq-apis` main 分支 `apache/rocketmq/v2/service.proto`、`admin.proto`
> - 5.x Proxy 双模式：`apache/rocketmq/proxy/README.md`
>
> 记号：✅ 语义基本对齐 ｜ ⚠️ 部分实现/语义偏差 ｜ ⛔ 空实现（有响应但无实际动作）｜ ❌ 未实现 ｜ 🚫 未验证

---

## 0. 审计范围

| 范围 | 文件 | 规模 | 本轮读取 |
|---|---|---|---|
| Remoting 帧/编解码/请求响应码 | `crates/mq-protocol/src/lib.rs` | 488 行 | 全文 |
| 请求头结构 | `crates/mq-protocol/src/header.rs` | 301 行 | 全文 |
| 消息体编码 | `crates/mq-protocol/src/message.rs` | 342 行 | 全文 |
| 路由数据 | `crates/mq-protocol/src/route.rs` | 92 行 | 全文 |
| Broker 请求码分发 | `crates/mq-broker/src/server.rs` | 1965 行 | 分发段 385–1788 全文 + 辅助函数 |
| Broker 反向请求（check-back） | `crates/mq-broker/src/main.rs`、`connections.rs` | — | 相关段 500–555 / 全文 |
| gRPC 服务 | `crates/mq-broker/src/grpc.rs`、`grpc_generated.rs`、`proto/admin.proto` | 296 / 532 / 85 行 | 全文 |
| Proxy | `crates/mq-broker/src/bin/mq-proxy.rs` | 112 行 | 全文 |
| NameServer | `crates/mq-namesrv/src/server.rs` | 583 行 | 1–120、380–497 |
| 客户端 SDK | `crates/mq-client/src/lib.rs` + `Cargo.toml` | 24 行 | 全文 |

不在本次范围：`mq-store`、`mq-txn`、`mq-raft` 的内部实现（仅在解释协议语义时引用其被调用点）。`mq-broker/src/admin.rs` 是自研 HTTP 管理面，不属于 RocketMQ 协议，仅在差异清单中作为「平行实现」提及（`main.rs:454` 的 `--admin-listen`，测试用例见 `tests/compat/README.md:34`）。

---

## 1. 结论摘要

| 维度 | 结论 | 关键数字 |
|---|---|---|
| Remoting 编解码 | 帧布局、二进制 header、消息体布局与 4.9.8 **逐字段一致**；偏差集中在语义层（msgId、minOffset、版本、TLS） | 帧/头/消息体 3 层均对齐 |
| RequestCode 覆盖 | 4.9.8 共 **95** 码；mq-rust 服务端有入口 **37**（其中完整 27、部分 8、空实现 2） | **37/95 = 38.9%** |
| P0（数据面/必备） | 31 个必备码中 26 个有服务端入口（5 个部分、2 个空实现；39 为仅出站、入站走兜底）；完全缺失 5 个 | **26/31 = 83.9%** |
| NameServer | 仅 8 个码（其中 3 个空实现：34/103/104），`REGISTER_BROKER/UNREGISTER_BROKER` 是 no-op → 路由完全静态 | 8/95，注册 0 生效 |
| gRPC | 自研 `mqrust.admin.v1.Admin`（6 方法），与 `apache.rocketmq.v2` **零对齐** | 5.x MessagingService 0/17；Admin 0/16 |
| Proxy | 自定义 proto 的单上游透传；Local/Cluster/协议转换/数据面/POP/鉴权 6 项核心能力全无 | 核心能力 0/6 |
| 客户端 SDK | `mq-client` 是 24 行空壳（`send()` 直接 `Ok(())`） | Producer 0% / Consumer 0% |

一句话：**「线」是通的（字节级编解码对齐，Java 4.9.8 客户端可直连），「面」远未对齐（管理面、NameServer 动态路由、5.x gRPC/Proxy、客户端 SDK 均缺失或为空壳）。**

---

## 2. Remoting 帧格式与命令编解码

### 2.1 帧布局

```
+--------------+----------------------+----------------+----------+
| total_len i32| header_len_field i32 | header         | body     |
+--------------+----------------------+----------------+----------+
  total_len = 4 + header_len + body_len        （不含自身 4 字节）
  header_len_field = (serialize_type << 24) | header_len
```

证据：`crates/mq-protocol/src/lib.rs:41-55`（`encode_frame_with_type`）、`lib.rs:61-100`（`decode_frame`）、`lib.rs:3-15`（注释）。`total_len` 不含自身 4 字节与 RocketMQ `RemotingCommand.encode()` 完全一致（上游 `result.putInt(length)`，`length` 从 4 起算，见附录 A）。

### 2.2 与 4.9.8 逐项对照

| 项 | RocketMQ 4.9.8 | mq-rust | 判定 | 证据 |
|---|---|---|---|---|
| 长度字段语义 | `total_len` 覆盖「header 长度字段 + header + body」 | 同 | ✅ | `lib.rs:47-51`；`lib.rs:408-416` 单测锁定 |
| header 长度字段 | 4 字节，高 8 位为序列化类型（`markProtocolType`） | 同（`(type&0xFF)<<24 \| len&0xFFFFFF`） | ✅ | `lib.rs:51`；`lib.rs:79-81` |
| 帧最大长度 | `16777216`（16 MiB，`-Dcom.rocketmq.remoting.frameMaxLength` 可调） | `64 * 1024 * 1024`（64 MiB） | ⚠️ 差异 | `lib.rs:27`；上游 `NettyDecoder.java` |
| 最小长度校验 | 由 Netty 解码器隐式约束 | 显式 `total_len >= 4` | ✅（更严） | `lib.rs:26,66-70` |
| 未知序列化类型 | `SerializeType.valueOf` 返回 null → 关闭连接 | 显式报错 → `io::Error` → 关连接 | ✅（可观测行为相同） | `lib.rs:82-86`；`server.rs:416-418` |
| header 越界 | `headerLength > length-4` 抛异常 | 同（含负数校验） | ✅ | `lib.rs:87-91` |
| 半包处理 | Netty 累积缓冲 | `Ok(None)` 保留缓冲 | ✅ | `lib.rs:73-75`；`server.rs:415-418` |

### 2.3 JSON header 字段对照

`RemotingCommand` 结构见 `lib.rs:103-122`。

| 字段 | 4.9.8 | mq-rust | 判定 | 证据 |
|---|---|---|---|---|
| `code` | int | i32 | ✅ | `lib.rs:105` |
| `language` | `LanguageCode` 枚举名（如 `"JAVA"`） | String，默认 `"RUST"` | ✅（4.9.8 已含 RUST=12） | `lib.rs:106,124-126,215-250`；上游 `LanguageCode.java` |
| `version` | int，默认 0（仅 `-Drocketmq.remoting.version` 赋值） | 请求 0；`HEART_BEAT`/`CHECK_CLIENT_CONFIG` 响应写 409 | ⚠️ 差异 | `lib.rs:109`；`server.rs:1267,1570` |
| `opaque` | int | i32，响应原样回填 | ✅ | `lib.rs:111`；`server.rs:461` |
| `flag` | bit0=response，bit1=oneway | `FLAG_RESPONSE=1`、`FLAG_ONEWAY=2` | ✅ | `lib.rs:29-30,180-186` |
| `remark` | 可空 | `Option<String>`，None 不序列化 | ✅ | `lib.rs:114-115` |
| `extFields` | `HashMap<String,String>`（可空） | `BTreeMap<String,String>`（可空） | ✅（顺序无关） | `lib.rs:116-117` |
| `serializeTypeCurrentRPC` | **会**被 fastjson 序列化进 JSON（getter 存在；golden 帧 `lib.rs:457` 中可见该字段） | 不产出；解码时忽略未知字段 | ✅ 兼容（Java 侧取默认值） | `lib.rs:118-121` |
| `body` | `transient` 不进 JSON | `#[serde(skip)]` | ✅ | `lib.rs:118-121` |
| `errorCode` | **4.9.8 没有该字段**（错误靠 `code`+`remark`） | 同样没有 | ✅ | 上游 `RemotingCommand.java` 字段表 |

### 2.4 ROCKETMQ 二进制 header（serialize type = 1）

| 字段 | 宽度 | mq-rust | 上游 `RocketMQSerializable` | 判定 |
|---|---|---|---|---|
| code | i16 | `lib.rs:254` | `putShort` | ✅ |
| language | u8 | `lib.rs:255` | `put(byte)` | ✅ |
| version | i16 | `lib.rs:256` | `putShort` | ✅ |
| opaque | i32 | `lib.rs:257` | `putInt` | ✅ |
| flag | i32 | `lib.rs:258` | `putInt` | ✅ |
| remark | i32 长度 + UTF-8 | `lib.rs:259-261` | `putInt` + bytes | ✅ |
| extFields 区长度 | i32 | `lib.rs:277` | `putInt` | ✅ |
| kv 条目 | u16 key + key + i32 val + val | `lib.rs:263-278` | `putShort` + `putInt` | ✅ |
| 空 map | 长度写 0 | 同 | 同 | ✅ |

自测覆盖：`lib.rs:472-487`（roundtrip）；外部证据：`tests/compat/README.md:15`（C07 用 RocketMQ 官方 `benchmark.Producer` 以 ROCKETMQ 二进制 header 发送 2000 条、失败 0）。

### 2.5 编解码层差异小结

1. **帧上限**：接受 64 MiB，而 4.9.8 只接受 16 MiB（`lib.rs:27`）。单条消息也**没有** 4 MiB `maxMessageSize` 校验，从不返回 `MESSAGE_ILLEGAL(13)`（代码中 `MESSAGE_ILLEGAL` 仅出现在常量定义 `lib.rs:380`，无任何使用）。
2. **version 语义**：4.9.8 正常响应 `version=0`（除非进程配了 `-Drocketmq.remoting.version`），mq-rust 在 `HEART_BEAT`/`CHECK_CLIENT_CONFIG` 响应里写 409（`server.rs:1267,1570`，注释称"advertise 4.9.8"）。Java 客户端通常不读该字段，实际影响未验证。
3. **TLS 同端口协商缺失**：4.9.8 服务端 `HandshakeHandler` 通过首字节 `0x16` 判定 TLS，允许同端口混合（PERMISSIVE/ENFORCING）；mq-rust 是全有或全无：一旦配了证书，所有连接必须先完成 TLS（`server.rs:217-231`；NameServer 同 `namesrv/server.rs:42,56-66`）。这会导致开启 TLS 的 Java 客户端与明文客户端无法共用同一端口。

---

## 3. RequestCode 覆盖矩阵

### 3.0 口径

- 总数 95：来自 4.9.8 `RequestCode.java`（本轮已完整拉取，逐码计数 95，无遗漏）。
- 必备级别：
  - **P0 数据面/必备**（31）：Java SDK 默认路径（发送/拉取/心跳/位点/事务/重平衡/长轮询/路由）与 `mqadmin` 最小常用集。
  - **P1 常用管理**（30）：`mqadmin`/控制台常见命令读取的元数据。
  - **P2 低频/可选**（34）：单元化、ACL 专用码、KV 配置、过滤服务器、POP 之外的边角能力。
- 「mq-rust 是否实现」指**服务端是否有入口并作出响应**；「证据」列给出 Broker 或 NameServer 的分发行号。
- 统一兜底：Broker `server.rs:1783-1787` 返回 `REQUEST_CODE_NOT_SUPPORTED(3)`；NameServer `namesrv/server.rs:491-494` 同。

**统计**：有入口 37 / 95（38.9%），其中 ✅27、⚠️8、⛔2；P0 26/31（83.9%），P1 12/30（40%），P2 0/34。

### 3.1 P0：数据面/必备（31）

| 码 | 名称 | 必需 | mq-rust | 证据 | 备注 |
|---|---|---|---|---|---|
| 10 | SEND_MESSAGE | P0 | ✅ | `server.rs:587` | V1 头 + body；`SendMessageRequest::from_ext(ext,false)` |
| 310 | SEND_MESSAGE_V2 | P0 | ✅ | `server.rs:587` | 单字母别名头，`header.rs:69-85` |
| 320 | SEND_BATCH_MESSAGE | P0 | ✅ | `server.rs:813` | 紧凑批消息体解码 `message.rs:211-252` |
| 11 | PULL_MESSAGE | P0 | ✅ | `server.rs:1005`；长轮询派发 `server.rs:426-439` | `suspendTimeoutMillis` 上限被夹到 1 s（`server.rs:1017`） |
| 12 | QUERY_MESSAGE | P0 | ✅ | `server.rs:918` | 支持 key/时间区间；时间扫描走有界队列扫描 |
| 14 | QUERY_CONSUMER_OFFSET | P0 | ✅ | `server.rs:1101` | 回 `offset` ext |
| 15 | UPDATE_CONSUMER_OFFSET | P0 | ✅ | `server.rs:1117` | 广播模式忽略提交 |
| 28 | GET_BROKER_RUNTIME_INFO | P0 | ⚠️ | `server.rs:1197` | 返回**伪造**的 KV 表（TPS 全 0，`brokerVersion="MQ_RUST_R2"`） |
| 29 | SEARCH_OFFSET_BY_TIMESTAMP | P0 | ❌ | 兜底 `server.rs:1783` | 无按时间戳定位位点；`mqadmin resetOffsetByTime` 不可用 |
| 30 | GET_MAX_OFFSET | P0 | ✅ | `server.rs:1225` | 回 `offset` ext |
| 31 | GET_MIN_OFFSET | P0 | ✅ | `server.rs:1232` | 回 `offset` ext |
| 34 | HEART_BEAT | P0 | ✅ | `server.rs:1506` | 解析 clientID/consumerDataSet/producerDataSet 并登记 |
| 35 | UNREGISTER_CLIENT | P0 | ✅ | `server.rs:1573` | ext 或 body 取 clientID |
| 36 | CONSUMER_SEND_MSG_BACK | P0 | ✅ | `server.rs:1725` | 重试/进 DLQ；`next_retry_times` 计数 |
| 37 | END_TRANSACTION | P0 | ✅ | `server.rs:1594` | `commitOrRollback`：8=commit，12=rollback |
| 38 | GET_CONSUMER_LIST_BY_GROUP | P0 | ✅ | `server.rs:1239` | 来自本地 `HEART_BEAT` 注册表 |
| 39 | CHECK_TRANSACTION_STATE | P0 | ⚠️（仅出站） | `main.rs:507-536`，`connections.rs:26-38` | 服务端**不**处理该入站码；由 Broker→Producer 主动发起，响应帧被丢弃（`server.rs:422-424`） |
| 40 | NOTIFY_CONSUMER_IDS_CHANGED | P0 | ❌ | 全仓无引用（`Select-String` 空） | Broker 无法通知消费者重平衡 |
| 41 | LOCK_BATCH_MQ | P0 | ⚠️ | `server.rs:1248` | 不做真正加锁，只把请求里的 `mqSet` 原样回显 |
| 42 | UNLOCK_BATCH_MQ | P0 | ⚠️ | `server.rs:1261` | 恒 SUCCESS，无解锁语义 |
| 46 | CHECK_CLIENT_CONFIG | P0 | ⚠️ | `server.rs:1265` | 恒 SUCCESS + `version=409`，无客户端配置校验 |
| 103 | REGISTER_BROKER | P0 | ⛔ | `namesrv/server.rs:479-484` | 仅打日志：「accept … without mutating it」，路由不变 |
| 104 | UNREGISTER_BROKER | P0 | ⛔ | `namesrv/server.rs:479-484` | 同上，注销不生效 |
| 105 | GET_ROUTEINFO_BY_TOPIC | P0 | ✅ | `namesrv/server.rs:428-441` | 任何 topic 都返回同一条静态路由（`route.rs:44-70`） |
| 106 | GET_BROKER_CLUSTER_INFO | P0 | ✅ | `server.rs:1173`；`namesrv/server.rs:463-478` | 只描述自己 |
| 206 | GET_ALL_TOPIC_LIST_FROM_NAMESERVER | P0 | ✅ | `namesrv/server.rs:442-450` | 内存 `topics` 集合（查询时被动加入） |
| 304 | GET_SYSTEM_TOPIC_LIST_FROM_NS | P0 | ✅ | `namesrv/server.rs:451-462` | 固定 5 个系统 topic |
| 305 | GET_SYSTEM_TOPIC_LIST_FROM_BROKER | P0 | ✅ | `server.rs:1143-1159` | 固定列表，含 `%RETRY%full_link_consumer` |
| 324 | SEND_REPLY_MESSAGE | P0 | ❌ | 兜底 `server.rs:1783` | 请求-应答（reply）模式不可用 |
| 325 | SEND_REPLY_MESSAGE_V2 | P0 | ❌ | 兜底 `server.rs:1783` | 同上 |
| 326 | PUSH_REPLY_MESSAGE_TO_CLIENT | P0 | ❌ | 全仓无引用 | 应答消息无法推回生产者 |

> P0 缺口的因果链：`40` 缺失 → 无法触发客户端 rebalance；`29` 缺失 → 无法按时间重置位点；`324/325/326` 缺失 → `producer.request()` 全链路不可用；`39` 只有出站 → 依赖客户端主动回 `END_TRANSACTION`（4.9.8 行为如此，可接受）。

### 3.2 P1：常用管理（30）

| 码 | 名称 | 必需 | mq-rust | 证据 | 备注 |
|---|---|---|---|---|---|
| 17 | UPDATE_AND_CREATE_TOPIC | P1 | ⚠️ | `server.rs:1319-1331` | 仅读 `extFields["topic"]`；完全未解析 body（body 里即使带 topic 信息也不会被读取），调用方若走 body 则静默无效（发送侧 🚫未验证） |
| 21 | GET_ALL_TOPIC_CONFIG | P1 | ✅ | `server.rs:1332-1345` | 返回 `{topicList, brokerAddr}`，无 TopicConfig 细节 |
| 22 | GET_TOPIC_CONFIG_LIST | P1 | ❌ | 兜底 `server.rs:1783` | `mqadmin topicList -c` 类用法缺失 |
| 23 | GET_TOPIC_NAME_LIST | P1 | ❌ | 兜底 `server.rs:1783` | 同上 |
| 25 | UPDATE_BROKER_CONFIG | P1 | ❌ | 兜底 `server.rs:1783` | 动态改配置不可用 |
| 26 | GET_BROKER_CONFIG | P1 | ⚠️ | `server.rs:1160-1172` | 只返回 5 行文本配置（name/id/cluster/IP/port） |
| 27 | TRIGGER_DELETE_FILES | P1 | ❌ | 兜底 `server.rs:1783` | 运维删文件不可用 |
| 32 | GET_EARLIEST_MSG_STORETIME | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 33 | VIEW_MESSAGE_BY_ID | P1 | ❌ | 兜底 `server.rs:1783` | `mqadmin queryMsgById` 不可用 |
| 43 | GET_ALL_CONSUMER_OFFSET | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 45 | GET_ALL_DELAY_OFFSET | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 200 | UPDATE_AND_CREATE_SUBSCRIPTIONGROUP | P1 | ✅ | `server.rs:1346-1369` | ext `groupName` 或 body JSON 均可 |
| 201 | GET_ALL_SUBSCRIPTIONGROUP_CONFIG | P1 | ✅ | `server.rs:1393-1415` | 由本地注册表拼装 |
| 202 | GET_TOPIC_STATS_INFO | P1 | ✅ | `server.rs:1416-1441` | 逐队列 min/max + 当前时间 |
| 203 | GET_CONSUMER_CONNECTION_LIST | P1 | ✅ | `server.rs:1463-1505` | 本机注册表，`language` 固定 "JAVA" |
| 204 | GET_PRODUCER_CONNECTION_LIST | P1 | ✅ | `server.rs:1442-1462` | 同上 |
| 207 | DELETE_SUBSCRIPTIONGROUP | P1 | ✅ | `server.rs:1370-1392` | ext/body 两路解析 |
| 208 | GET_CONSUME_STATS | P1 | ✅ | `server.rs:1270-1305` | 支持 topic 过滤 |
| 215 | DELETE_TOPIC_IN_BROKER | P1 | ⚠️ | `server.rs:1306-1318` | 仅读 `extFields["topic"]`，不解析 body；删的是本地 topic |
| 216 | DELETE_TOPIC_IN_NAMESRV | P1 | ⚠️ | `namesrv/server.rs:485-490` | 仅读 `extFields["topic"]`，从内存集合移除 |
| 224 | GET_TOPICS_BY_CLUSTER | P1 | ❌ | NS 兜底 `namesrv/server.rs:491` | — |
| 303 | QUERY_CONSUME_TIME_SPAN | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 307 | GET_CONSUMER_RUNNING_INFO | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 315 | VIEW_BROKER_STATS_DATA | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 317 | GET_BROKER_CONSUME_STATS | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 318 | UPDATE_NAMESRV_CONFIG | P1 | ❌ | NS 兜底 `namesrv/server.rs:491` | — |
| 319 | GET_NAMESRV_CONFIG | P1 | ❌ | NS 兜底 `namesrv/server.rs:491` | — |
| 321 | QUERY_CONSUME_QUEUE | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 328 | GET_ALL_PRODUCER_INFO | P1 | ❌ | 兜底 `server.rs:1783` | — |
| 329 | DELETE_EXPIRED_COMMITLOG | P1 | ❌ | 兜底 `server.rs:1783` | — |

### 3.3 P2：低频/可选（34，全部 ❌）

| 码 | 名称 | 码 | 名称 |
|---|---|---|---|
| 13 | QUERY_BROKER_OFFSET | 50 | UPDATE_AND_CREATE_ACL_CONFIG |
| 51 | DELETE_ACL_CONFIG | 52 | GET_BROKER_CLUSTER_ACL_INFO |
| 53 | UPDATE_GLOBAL_WHITE_ADDRS_CONFIG | 100 | PUT_KV_CONFIG |
| 101 | GET_KV_CONFIG | 102 | DELETE_KV_CONFIG |
| 205 | WIPE_WRITE_PERM_OF_BROKER | 209 | SUSPEND_CONSUMER |
| 210 | RESUME_CONSUMER | 211 | RESET_CONSUMER_OFFSET_IN_CONSUMER |
| 212 | RESET_CONSUMER_OFFSET_IN_BROKER | 213 | ADJUST_CONSUMER_THREAD_POOL |
| 214 | WHO_CONSUME_THE_MESSAGE | 219 | GET_KVLIST_BY_NAMESPACE |
| 220 | RESET_CONSUMER_CLIENT_OFFSET | 221 | GET_CONSUMER_STATUS_FROM_CLIENT |
| 222 | INVOKE_BROKER_TO_RESET_OFFSET | 223 | INVOKE_BROKER_TO_GET_CONSUMER_STATUS |
| 300 | QUERY_TOPIC_CONSUME_BY_WHO | 301 | REGISTER_FILTER_SERVER |
| 302 | REGISTER_MESSAGE_FILTER_CLASS | 306 | CLEAN_EXPIRED_CONSUMEQUEUE |
| 308 | QUERY_CORRECTION_OFFSET | 309 | CONSUME_MESSAGE_DIRECTLY |
| 311 | GET_UNIT_TOPIC_LIST | 312 | GET_HAS_UNIT_SUB_TOPIC_LIST |
| 313 | GET_HAS_UNIT_SUB_UNUNIT_TOPIC_LIST | 314 | CLONE_GROUP_OFFSET |
| 316 | CLEAN_UNUSED_TOPIC | 322 | QUERY_DATA_VERSION |
| 323 | RESUME_CHECK_HALF_MESSAGE | 327 | ADD_WRITE_PERM_OF_BROKER |

统一证据：Broker 兜底 `server.rs:1783-1787`；NS 侧兜底 `namesrv/server.rs:491-494`。

> 说明：ACL 在 mq-rust 里**不是**通过 50–53 实现，而是在每个请求上校验 `AccessKey`/`Signature` ext（`server.rs:477-582`、`hmac.rs`）。这是与 4.9.8 ACL 协议（`AclClient` 专用码）不同的实现路径。

### 3.4 常量表本身的问题

| 问题 | 证据 | 影响 |
|---|---|---|
| 只声明 29 个常量（4.9.8 有 95 个），大量码用魔数（`17/21/200/201/202/203/204/207/215/216`） | `lib.rs:339-369`；`server.rs:1306,1319,1332,1346,1370,1393,1416,1442,1463` | 可读性/可维护性；码表与上游漂移时无人发现 |
| **`SEARCH_OFFSET_BY_TIMESTAMP = 32` 错值**（4.9.8 应为 **29**；32 是 `GET_EARLIEST_MSG_STORETIME`） | `lib.rs:350` | 当前无引用（全仓仅此一处），但一旦被使用就会打到错误处理器 |
| 缺少 `QUERY_BROKER_OFFSET(13)`、`UPDATE_AND_CREATE_TOPIC(17)` 等常量 | `lib.rs:339-369` | 分发处只能用数字 |

---

## 4. NameServer 请求码

| 码 | 名称 | 实现 | 证据 | 备注 |
|---|---|---|---|---|
| 105 | GET_ROUTEINFO_BY_TOPIC | ✅ | `namesrv/server.rs:428-441` | 任何 topic 都返回 `TopicRouteData::single_broker(cluster, broker_name, broker_addr, queues)`，并把 topic 加入内存集合；`queues` 来自启动参数 |
| 206 | GET_ALL_TOPIC_LIST_FROM_NAMESERVER | ✅ | `namesrv/server.rs:442-450` | `{topicList, brokerAddr}` |
| 304 | GET_SYSTEM_TOPIC_LIST_FROM_NS | ✅ | `namesrv/server.rs:451-462` | 固定 5 个 |
| 106 | GET_BROKER_CLUSTER_INFO | ✅ | `namesrv/server.rs:463-478` | 只有一个 broker，`brokerAddrs={"0": addr}` |
| 34 | HEART_BEAT | ⛔ | `namesrv/server.rs:479-484` | 打日志即返回 |
| 103 | REGISTER_BROKER | ⛔ | `namesrv/server.rs:479-484` | **不更新路由**；注释明确写 "Static R1 route: accept … without mutating it" |
| 104 | UNREGISTER_BROKER | ⛔ | `namesrv/server.rs:479-484` | 同上 |
| 216 | DELETE_TOPIC_IN_NAMESRV | ⚠️ | `namesrv/server.rs:485-490` | 仅 ext `topic`；只删内存集合 |
| 其它 | — | ❌ | `namesrv/server.rs:491-494` | `REQUEST_CODE_NOT_SUPPORTED` |

关键事实：
1. 文件头注释自认「single static broker route … Dynamic broker registration and multi-node route merging come in R2」（`namesrv/server.rs:1-5`），但当前代码**仍是**静态实现——即文档承诺的 R2 能力未落地。
2. `broker_addr` 可由外部改写（`Arc<RwLock<String>>`，`namesrv/server.rs:24`），并存在自研 admin 通道（`run_admin`、`notify_fence`，`server.rs:44-48,112+`）以及 `route_file`/`controller_file` 配置项（`server.rs:32-34`）。这说明"多 broker 路由"要靠**自研 HTTP 控制面**注入，而不是 RocketMQ 的 `REGISTER_BROKER` 协议。
3. 因此任何真实 RocketMQ 4.9.8 部署里的「多 broker、主从、broker 上下线、路由版本」在 mq-rust 中都不成立；Java 客户端拿到的是永远指向同一个地址的路由。

---

## 5. gRPC 服务矩阵

### 5.1 mq-rust 实际定义（自研，非 RocketMQ 5.x）

proto：`crates/mq-broker/proto/admin.proto:1-12`（`package mqrust.admin.v1; service Admin`），生成物 `grpc_generated.rs:528`（`SERVICE_NAME = "mqrust.admin.v1.Admin"`）。**仓库内没有 `build.rs`**，生成文件是手工提交的（`grpc_generated.rs:1` 标注 `@generated by prost-build`），存在与 proto 漂移的风险。

| 方法（HTTP/2 path） | 实现 | 证据 | 说明 |
|---|---|---|---|
| Health | ✅ | `grpc_generated.rs:237`；`grpc.rs:33-41` | 返回 `status/version` |
| Stats | ✅ | `grpc_generated.rs:280`；`grpc.rs:43-54` | 计数器快照，非 5.x 指标模型 |
| TxStatus | ✅ | `grpc_generated.rs:323`；`grpc.rs:56-63` | 自研事务语义 |
| IndexQuery | ✅ | `grpc_generated.rs:366`；`grpc.rs:65-92` | 类似 5.x `QueryMessage`，但消息形状完全不同 |
| SendMessage | ✅ | `grpc_generated.rs:409`；`grpc.rs:94-136` | **不是** 5.x 数据面：请求只有 `topic/body/keys/queue_id`，无 `Resource`、`MessageQueue`、`SystemProperties`、`Status` |
| PullMessage | ✅ | `grpc_generated.rs:452`；`grpc.rs:138-163` | 非流式；无 receipt handle / invisible duration |

服务间代理：`crates/mq-broker/src/bin/mq-proxy.rs:53-99` 把上述 6 个方法逐一 `forward` 到单个 broker（`mq-proxy.rs:33-49`），参数只有 `--listen`、`--broker`（`mq-proxy.rs:18-25`）。

### 5.2 RocketMQ 5.x `MessagingService`（`apache.rocketmq.v2`，main 分支 17 个 RPC）

| 方法 | mq-rust | 差异 |
|---|---|---|
| QueryRoute | ❌ | 无 `Resource/Endpoints → MessageQueue` 路由模型 |
| Heartbeat | ❌ | 无 `ClientType`/Settings 上报；5.x 心跳是 gRPC 侧的唯一注册入口 |
| SendMessage | ❌（自研同名方法不兼容） | 缺 `repeated Message`、`SendResultEntry{status,message_id,transaction_id,offset,recall_handle}` |
| QueryAssignment | ❌ | 无服务端分配（5.x 消费者不自行 rebalance） |
| ReceiveMessage（server-streaming） | ❌ | 无流式收消息、无 invisible duration |
| AckMessage | ❌ | 无 receipt handle 概念 |
| ForwardMessageToDeadLetterQueue | ❌ | — |
| PullMessage（server-streaming） | ❌（自研同名方法非流式） | 缺 `FilterExpression`、`long_polling_timeout`、`next_offset` |
| UpdateOffset / GetOffset / QueryOffset | ❌ | 无 gRPC 位点管理 |
| EndTransaction | ❌ | 5.x 事务在 gRPC 侧 |
| Telemetry（bidi stream） | ❌ | 无 Settings/线程栈/verify 通道 |
| NotifyClientTermination | ❌ | — |
| ChangeInvisibleDuration | ❌ | — |
| RecallMessage | ❌ | — |
| SyncLiteSubscription | ❌ | — |

### 5.3 RocketMQ 5.x `Admin`（16 个 RPC）

ChangeLogLevel、DescribeTopicStatus、ListSubscription、DescribeSubscription、DeleteSubscription、DescribeGroupAccumulation、ListConsumerConnection、ResetGroupOffset、QueryMessage、PrintThreadStackTrace、VerifyMessage、AdminSendMessage、GetConsumerRunningInfo、GetTopicRoute、QueryTimeSpan、GetProxyRuntimeStats —— **全部 ❌**。

可勉强类比的只有：`IndexQuery ≈ QueryMessage`、`Stats ≈ GetProxyRuntimeStats`、`SendMessage ≈ AdminSendMessage`，但 message 定义、`Status` 返回、分页/游标（`scroll_id`）、`deployment_name` 等均不存在，任何 5.x SDK/控制台都无法直接调用。

### 5.4 形状层差异（为什么"不能改个名就兼容"）

| 维度 | 5.x | mq-rust | 证据 |
|---|---|---|---|
| 命名空间 | `apache.rocketmq.v2` | `mqrust.admin.v1` | `admin.proto:3` |
| 资源标识 | `Resource{resource_namespace, name}` | 裸 `string topic` | `admin.proto:62-67` |
| 返回状态 | 每个 RPC 返回 `Status{code,message}` | `tonic::Status` + 自定义字段 | `grpc.rs:99-101,127-130` |
| 消息模型 | `Message{system_properties,topic,user_properties,body}` | `bytes body` + 扁平字段 | `admin.proto:48-56` |
| 消费语义 | receipt handle / invisible duration / ack | 只有 offset 拉取 | `admin.proto:75-85` |
| 流式 | ReceiveMessage/PullMessage 为 server-stream | 全部 unary | `grpc_generated.rs:237-452` |

---

## 6. Proxy 能力（对标 5.x）

5.x Proxy 的两种部署模式（Cluster：独立进程；Local：与 Broker 同进程）见上游 `proxy/README.md`。mq-rust 的 `mq-proxy` 只是一个**自定义 admin proto 的反向代理**，文件头自认 "This is a proxy process for our custom proto, not RocketMQ 5.x `apache.rocketmq.v2`"（`mq-proxy.rs:1-3`）。

| 能力 | 5.x | mq-rust | 证据 |
|---|---|---|---|
| Local 模式（进程内） | ✅ | ❌ | 只有独立 bin；Broker 进程内仅 `grpc_listen` 直接挂 `Admin`（`main.rs:742-758`） |
| Cluster 模式（独立集群/多 broker） | ✅ | ❌ | 单上游 `--broker`（`mq-proxy.rs:23-24,104`），无路由/无 Namesrv 发现 |
| 协议转换 Remoting ↔ gRPC | ✅ | ❌ | 纯 gRPC 转发（`mq-proxy.rs:33-49`），不解 remoting 帧 |
| gRPC 数据面（Send/Receive/Ack/QueryAssignment） | ✅ | ❌ | 只有自研 `SendMessage`/`PullMessage`（`grpc.rs:94-163`） |
| POP 消费 / receipt handle | ✅ | ❌ | 全仓无 ack/invisible/receipt handle 相关类型 |
| 鉴权（AK/SK、ACL） | ✅ | ❌（gRPC 侧） | ACL 只在 remoting 分支校验（`server.rs:477-582`）；gRPC 无拦截器 |
| TLS | ✅ | ⚠️ | Broker gRPC 支持证书 + 热重载（`grpc.rs:166-258`）；`mq-proxy` 自身**不支持 TLS**（`mq-proxy.rs:107-110`） |
| 指标/健康 | ✅ | ⚠️ | `Stats`/`Health` 自有形状，非 `GetProxyRuntimeStats` |

---

## 7. 协议细节兼容性总表

| # | 细节 | RocketMQ 4.9.8 / 5.x | mq-rust | 判定 | 证据 |
|---|---|---|---|---|---|
| 1 | 帧格式 | `4B total_len + 4B (type<<24 \| header_len) + header + body` | 同 | ✅ | `lib.rs:41-100` |
| 2 | 帧上限 | 16 MiB | 64 MiB | ⚠️ | `lib.rs:27` |
| 3 | 序列化类型 | JSON=0，ROCKETMQ=1，高位标记 | 0/1 双向编解码，>1 拒绝 | ✅ | `lib.rs:80-86,188-212,252-336` |
| 4 | JSON header 字段 | code/language/version/opaque/flag/remark/extFields/serializeTypeCurrentRPC | 缺 `serializeTypeCurrentRPC`（对端可忽略） | ✅ | `lib.rs:103-122` |
| 5 | language 编码 | JAVA..RUST = 0..12 | 0..12 全同 | ✅ | `lib.rs:215-250` |
| 6 | flag 位 | bit0 response / bit1 oneway | 同 | ✅ | `lib.rs:29-30,180-186` |
| 7 | opaque 回填 | 响应回填请求 opaque | 同 | ✅ | `server.rs:461`；`namesrv/server.rs:424` |
| 8 | version 字段 | 默认 0（`-Drocketmq.remoting.version`） | 默认 0；两个响应写 409 | ⚠️ | `lib.rs:109`；`server.rs:1267,1570` |
| 9 | 二进制 header | 见 §2.4 | 同 | ✅ | `lib.rs:252-336` |
| 10 | ResponseCode 集合 | 4.9.8 共 37 个值（0–4、10–28、200–211、215） | 仅 17 个，缺 `TRANSACTION_FAILED(4)`、`VERSION_NOT_SUPPORTED(15)`、`TOPIC_EXIST_ALREADY(18)`、`QUERY_NOT_FOUND(22)`、`SUBSCRIPTION_* (23–26)`、`FILTER_* (27–28)`、`203–211`、`FLOW_CONTROL(215)` | ⚠️ | `lib.rs:372-390` |
| 11 | errorCode | 4.9.8 无独立字段；= code + remark | 同 | ✅ | `lib.rs:103-122`；上游 `RemotingCommand.java` |
| 12 | `PULL_OFFSET_MOVED(21)` | 位点越界时返回并让客户端纠正 | **从不返回**；越界被静默夹到 max（`store.rs:2508`） | ⚠️ | `server.rs:1059-1063`；`store.rs:2505-2511` |
| 13 | `PULL_NOT_FOUND(19)` | 无新消息 | ✅ 使用 | ✅ | `server.rs:1059-1060` |
| 14 | PULL 响应 minOffset | 真实队列最小位点 | **恒 0** | ⚠️ | `server.rs:1083` |
| 15 | PULL 响应 nextBeginOffset | 下一条待拉位点 | `next + raw_len`（按 `store.read` 返回 `(msgs, start, len)` 的契约推导 = 起始位点 + 本次条数，语义正确；`read_from_cq` 分支 🚫未核对） | ✅ | `server.rs:1082`；`store.rs:2505-2511` |
| 16 | PULL 响应 suggestWhichBrokerId | 位点迁移时给建议 | 恒 0 | ⚠️ | `server.rs:1081` |
| 17 | 长轮询 | `sysFlag` 的 SUSPEND 位 + `suspendTimeoutMillis`（4.9.8 默认上限 20 s，🚫未核对） | 只看 `suspendTimeoutMillis>0`，且**上限 1 s** | ⚠️ | `server.rs:1016-1018` |
| 18 | 消息体编码 | totalSize/magic(-626843481)/crc/queueId/flag/queueOffset/physOffset/sysFlag/bornTs/bornHost(8)/storeTs/storeHost(8)/reconsume/preparedTx/bodyLen/body/topicLen(u8)/topic/propsLen(i16)/props | 逐字段同 | ✅ | `message.rs:120-171`；上游 `MessageDecoder.encode` |
| 19 | IPv6 主机 | `sysFlag` 的 BORNHOST_V6/STOREHOST_V6 位决定 20 字节主机 | 固定 8 字节 IPv4，且硬编码 `127.0.0.1` | ⚠️ | `message.rs:155-160`；`server.rs:641,644` |
| 20 | 压缩消息 | 依据 `sysFlag` COMPRESSED 位解压/转发；broker 不重算 | 原样透传（不压缩/不解压）；批量路径把 `sysFlag` 强制写 0 | ⚠️ | `server.rs:835`；`message.rs:120-171` |
| 21 | 批消息体 | totalSize/magic(0)/crc(0)/flag/bodyLen/body/propsLen/props | 同 | ✅ | `message.rs:211-252`；上游 `MessageDecoder.encodeMessage` |
| 22 | 消息大小上限 | `maxMessageSize` 默认 4 MiB，超限返回 `MESSAGE_ILLEGAL(13)` | 无校验，帧上限 64 MiB | ⚠️ | 无 `MESSAGE_ILLEGAL` 引用（`lib.rs:380` 定义除外） |
| 23 | msgId（SEND 响应/PULL 内 offsetMsgId） | `MessageDecoder.createMessageId(addr, offset)` = 4B IP + 4B port + 8B offset，32 hex | `offset_msg_id` = `7F000001` + 8 hex port + 16 hex offset，32 hex | ✅ 结构一致 / ⚠️ IP 硬编码 | `server.rs:1838-1841`；上游 `MessageDecoder.decode` |
| 24 | 延时/raft 路径 msgId | 真实队列位点 | `offset_msg_id(port, 0)` **恒定值**，且 `queueId=0`、`queueOffset=0` | ⚠️ Bug | `server.rs:670-692`（两处） |
| 25 | UNIQ_KEY | 客户端 `createUniqID`：4B IP + 2B pid + 4B classloader hash + 4B 月内毫秒 + 2B 计数 | 有客户端 UNIQ_KEY 就沿用；否则 `new_msg_id` = 8B 毫秒 + 8B 自增（32 hex） | ⚠️ 语义不同、长度相同 | `server.rs:632-633`；`message.rs:17-21,95,174-187` |
| 26 | 拉取消息的 msgId 归属 | `MessageClientExt.getMsgId()`：有 UNIQ_KEY 用 UNIQ_KEY，否则 offsetMsgId | PULL body 由 `ensure_uniq_key` 保证有 UNIQ_KEY | ✅（顺带解释了 `CONSUMER_SEND_MSG_BACK` 能命中；`MessageClientExt` 本轮未拉取，🚫） | `message.rs:174-187`；`server.rs:1728-1737` |
| 27 | 路由 JSON | `TopicRouteData{orderTopicConf,queueDatas,brokerDatas,filterServerTable}`，camelCase | 同（serde rename） | ✅ | `route.rs:9-42` |
| 28 | SendMessage 头 V1/V2 | V1 长名 / V2 单字母 | 两套映射齐全（V2: a–n） | ✅（V2 单字母与上游逐字母对照 🚫未验证） | `header.rs:66-105` |
| 29 | Pull 头字段 | consumerGroup/topic/queueId/queueOffset/maxMsgNums/sysFlag/commitOffset/suspendTimeoutMillis/subscription/subVersion/expressionType/bname | 前 11 个有，`bname` 忽略 | ✅ | `header.rs:126-157`；上游 `PullMessageRequestHeader.java` |
| 30 | 未知请求码 | 返回 `REQUEST_CODE_NOT_SUPPORTED(3)` | 同 | ✅ | `server.rs:1783-1787`；`namesrv/server.rs:491` |
| 31 | oneway | 不写响应 | 同 | ✅ | `server.rs:425,443-450`；`namesrv/server.rs:402-411` |
| 32 | 响应帧接受 | 客户端忽略服务端发来的 response | 直接 `continue`（丢弃） | ✅（但导致无法做 req/resp 往返） | `server.rs:422-424` |
| 33 | TLS 协商 | 同端口按首字节 `0x16` 嗅探，支持 PERMISSIVE/ENFORCING | 全有或全无（配证书即强制 TLS） | ⚠️ | `server.rs:217-231`；`namesrv/server.rs:56-66` |
| 34 | 客户端版本握手 | 请求 `version` 可带客户端版本；broker 版本经 `GET_BROKER_RUNTIME_INFO.brokerVersion` 暴露 | 无协商；`brokerVersion="MQ_RUST_R2"`（非 `V4_9_8`） | ⚠️ | `server.rs:1215-1216` |
| 35 | gRPC Status 错误模型 | `Status{code,message}` + 标准 gRPC status | `tonic::Status`（`invalid_argument`/`internal`），无 RocketMQ 错误码 | ⚠️ | `grpc.rs:99-101,127-130` |

---

## 8. 客户端 SDK 完整度（`mq-client`）

`crates/mq-client/src/lib.rs` 全文 24 行：

| 能力 | 状态 | 证据 |
|---|---|---|
| Remoting 传输（连接/编解码/opaque 匹配） | ❌ | 只依赖 `mq-common`，`Cargo.toml` 无 `mq-protocol`、无 `tokio` |
| Producer（发送） | ⛔ 空壳 | `lib.rs:12-24`：`send()` 直接 `Ok(())`，不发任何字节 |
| 路由发现（NameServer/105） | ❌ | 无 |
| 心跳/注册（34） | ❌ | 无 |
| Pull/Push Consumer | ❌ | 无任何 Consumer 类型 |
| 重平衡/消费位点/重试/DLQ | ❌ | 无 |
| 事务、顺序、延时、SQL92 | ❌ | 无 |
| 命名空间/TLS/ACL | ❌ | 无 |
| 被其它 crate 使用 | ❌ | 全仓仅 `Cargo.toml:11`（workspace 成员）与自身 `name` 命中 |

结论：**Rust 侧没有可用客户端**。目前所有兼容性验证（`tests/compat/README.md:7-34`，C01–C26）都是"官方 Java SDK ↔ mq-rust 服务端"，没有一条是"mq-client ↔ RocketMQ 服务端"。

---

## 9. 缺失/差异清单（按影响排序）

| # | 差距 | 证据 | 影响 | 修复建议 | 工作量 |
|---|---|---|---|---|---|
| 1 | **NameServer 路由是静态的**：`REGISTER_BROKER/UNREGISTER_BROKER` 不更新路由；任何 topic 都返回同一 broker | `namesrv/server.rs:1-5,428-441,479-484` | 多 broker/主从/扩缩容/故障摘除全部不成立；这是"接入层 1:1"最大的结构性差距 | 实现 broker 表 + 路由版本 + 心跳存活 + 定时剔除；`GET_ROUTEINFO_BY_TOPIC` 按 cluster/topic 组装 | L |
| 2 | **客户端 SDK 空壳** | `mq-client/src/lib.rs:1-24`；`Cargo.toml` 仅依赖 `mq-common` | 无 Rust 原生客户端；`send()` 静默成功会掩盖故障 | 先做 Remoting 传输 + opaque 关联 + 105 路由 + 10/11 + 34/35，再补消费侧 | L |
| 3 | **5.x gRPC/Proxy 完全缺失**：只有自研 `mqrust.admin.v1.Admin` 6 方法 | `proto/admin.proto:1-12`；`grpc_generated.rs:528`；`grpc.rs:31-164`；`mq-proxy.rs:1-3` | 任何 5.x SDK（Java/C++/Go/.NET）与控制台均无法接入；Proxy 的 Local/Cluster/POP/协议转换全无 | 引入 `rocketmq-apis` proto（含 `Status`/`Resource`/`MessageQueue`），先落 MessagingService 的 QueryRoute/Heartbeat/SendMessage/QueryAssignment/ReceiveMessage/AckMessage | L |
| 4 | P0 完全缺 5 码：`29/40/324/325/326`；`39` 仅出站（入站走兜底） | §3.1；`server.rs:1783`；`main.rs:516` | 按时间重置位点、消费者重平衡通知、请求-应答模式不可用 | 29 复用 IndexFile 时间检索；40 用 `ProducerConnections` 同款 sender 向 consumer 连接推送；324/325/326 增加 reply 主题映射 | M |
| 5 | **管理面语义偏差**：17/215/216 只读 `extFields`，不解析 body；22/23/33/224 等缺失 | `server.rs:1306-1331`；`namesrv/server.rs:485-490` | `mqadmin` 的 updateTopic/deleteTopic/queryMsgById/topicList -c 等不可用或静默无效 | 统一按 4.9.8 请求体结构解析（topic 可能只在 body 中），补齐 22/23/33/224 | M |
| 6 | **PULL 语义偏差**：`minOffset` 恒 0、无 `PULL_OFFSET_MOVED`、长轮询上限 1 s | `server.rs:1016-1018,1059-1086` | 位点异常时客户端无法正确纠正；消费延迟/空转增加 | 返回真实 minOffset；越界返回 21；suspend 上限可配（默认 20 s） | S |
| 7 | **msgId 规则缺陷**：延时/raft 路径 msgId 恒为 `offset_msg_id(port,0)`，`queueId/queueOffset` 也恒 0；IP 硬编码 127.0.0.1 | `server.rs:670-692,1838-1841` | 延时消息 msgId 重复（幂等/追踪/查询全部失真）；非环回部署时 msgId 与实际 store host 不符 | 延时消息先入 SCHEDULE 队列拿到真实位点再回包；`offset_msg_id` 用实际绑定 IP | S |
| 8 | ResponseCode 集不完整、RequestCode 常量表不全且有错值 | `lib.rs:339-390`（`SEARCH_OFFSET_BY_TIMESTAMP=32`） | 客户端无法区分"topic 不存在/无消息/位点迁移/流控"；错值常量是潜在雷 | 按 4.9.8 全量生成常量（脚本化），补 ResponseCode，增加码表一致性测试 | S |
| 9 | 版本/握手不真实：`version=409`、`brokerVersion="MQ_RUST_R2"` | `server.rs:1267,1570,1215-1216` | 依赖版本判断的客户端/工具有误判风险 | 响应 `version` 保持 4.9.8 行为（0）；`brokerVersion` 用 `V4_9_8` 字符串 + 独立构建号字段 | S |
| 10 | 帧/消息大小：64 MiB 帧、无 4 MiB 消息上限、从不返回 `MESSAGE_ILLEGAL(13)` | `lib.rs:27`；`lib.rs:380` 无引用 | 与 4.9.8 行为不一致；大消息可能打爆内存 | 帧上限对齐 16 MiB（可配）；发送路径校验 body 并返回 13 | S |
| 11 | TLS 不能同端口混合 | `server.rs:217-231`；`namesrv/server.rs:56-66` | 开 TLS 后明文客户端全断；无法灰度 | 在 accept 后窥探首字节 `0x16` 再决定是否 TLS | S |
| 12 | gRPC 无鉴权/无限流/无标准 Status | `grpc.rs:94-163`；`server.rs:477-582`（ACL 仅 remoting） | gRPC 面暴露无保护的数据写入 | 加 tonic 拦截器复用 `acl_policy`；按 5.x Status code 映射错误 | M |
| 13 | proto 无代码生成流水（无 `build.rs`），生成物手工提交 | `grpc_generated.rs:1`；仓库无 `build.rs` | 模型改动易与生成代码漂移 | 引入 `build.rs` + `tonic-build`，CI 校验 `cargo build` 后无 diff | S |

---

## 10. 建议的下一步（≤8 条）

1. **先补 P0 缺口**：`29`（按时间戳定位）、`40`（消费者重平衡通知）、`324/325/326`（请求-应答），复用现有 `ProducerConnections`（`connections.rs:26-38`）扩展为 consumer 广播通道。
2. **修 msgId**：延时/raft 分支改为先落盘取真实位点再回包（消除 `offset_msg_id(port,0)` 重复），并把 `offset_msg_id` 的 IP 改为实际监听地址（`server.rs:670-692,1838-1841`）。
3. **NameServer 动态化**：实现 `REGISTER_BROKER/UNREGISTER_BROKER` 真实更新 + broker 心跳 TTL + 路由版本号；用 `route_file` 仅作持久化而非唯一来源。
4. **常量与码表自动化**：从 4.9.8 `RequestCode/ResponseCode` 生成 Rust 常量（修正 `SEARCH_OFFSET_BY_TIMESTAMP=32→29`），并加"禁止魔数"的 lint/测试。
5. **管理面 body 解析统一**：把 17/215/216 改为解析 4.9.8 body 结构，补 22/23/33/224，让 `mqadmin topicList/deleteTopic/queryMsgById` 可跑通。
6. **PULL 语义对齐**：真实 `minOffset`、越界返回 `PULL_OFFSET_MOVED(21)`、suspend 上限可配（20 s），并补 `NO_MESSAGE(208)` 等错误码。
7. **gRPC 换轨**：以 `rocketmq-apis` 为源生成 `apache.rocketmq.v2`，先做 `QueryRoute/Heartbeat/SendMessage/QueryAssignment/ReceiveMessage/AckMessage` 六个 RPC，再谈 Local/Cluster 模式与 Proxy 协议转换。
8. **补客户端最小闭环**：`mq-client` 实现 Remoting 传输（opaque 关联、超时、重连）+ 发送 + 拉取 + 心跳，作为后续所有协议兼容测试的 Rust 侧基线。

---

## 附录 A：证据索引（本轮实际读取）

| 内容 | 路径 |
|---|---|
| 帧编解码/常量/单测 | `crates/mq-protocol/src/lib.rs` |
| 请求头解析 | `crates/mq-protocol/src/header.rs` |
| 消息体编解码 | `crates/mq-protocol/src/message.rs` |
| 路由 JSON | `crates/mq-protocol/src/route.rs` |
| Broker 分发 | `crates/mq-broker/src/server.rs:385-1788` |
| Broker 反向 check-back | `crates/mq-broker/src/main.rs:500-555`；`connections.rs:1-55` |
| gRPC 定义/实现 | `crates/mq-broker/proto/admin.proto`；`grpc_generated.rs`；`grpc.rs` |
| Proxy | `crates/mq-broker/src/bin/mq-proxy.rs` |
| NameServer | `crates/mq-namesrv/src/server.rs` |
| 客户端 | `crates/mq-client/src/lib.rs`；`crates/mq-client/Cargo.toml` |
| 兼容性测试记录（外部证据） | `tests/compat/README.md`（C01–C26） |
| 帧 golden 测试 | `crates/mq-protocol/src/lib.rs:454-470`（Java 4.9.8 生成的真实帧） |

上游源码（本轮 web 拉取，均 200）：
`RequestCode.java`、`ResponseCode.java`、`LanguageCode.java`、`RemotingCommand.java`、`RocketMQSerializable.java`、`NettyDecoder.java`、`MessageDecoder.java`、`MessageClientIDSetter.java`、`PullMessageRequestHeader.java`（4.9.8）；`service.proto`、`admin.proto`（rocketmq-apis main）；`proxy/README.md`（apache/rocketmq）。

## 附录 B：未验证事项

1. `SendMessageRequestV2` 的单字母字段（`header.rs:69-85`）未与 4.9.8 的 Java 类逐字母核对（该文件路径未定位到，抓取 404）；现有证据仅来自本仓单测与 `tests/compat/README.md:15` 的二进制 header 实测。
2. `UPDATE_AND_CREATE_TOPIC/DELETE_TOPIC_IN_*` 的调用方是否真的把 topic 放在 body（本报告只确认 mq-rust **只读 extFields**；Java 管理端发送侧未核对）。
3. 4.9.8 长轮询的默认上限（20 s）未在源码中核对，仅作常识性描述。
4. `version` 字段被 Java 客户端实际读取的路径未核对，故对 `version=409` 的影响只作风险提示。
5. 5.x `admin.proto` 取自 `main` 分支，含 lite topic 等较新 RPC；5.0–5.2 的方法集略少，不影响"全部未实现"的结论。
6. 上游 5.x Proxy 的 `ProxyMode` 枚举细节未逐行核对，仅引用官方 README 的 Cluster/Local 两模式表述。

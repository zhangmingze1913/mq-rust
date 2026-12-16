# gRPC 数据面与 RocketMQ 5.5.1 Proxy 逻辑对齐

> 日期：2026-12-16；对照 `rocketmq-all-5.5.1/proxy/.../grpc/v2`。

## 1. 源码对照点

阅读了 5.5.1 Proxy 的以下逻辑：
- `consumer/ReceiveMessageActivity`：pollingTime 取 client deadline/配置、invisible time 最小
  10s、filter 表达式校验；
- `producer/SendMessageActivity`：topic 校验、body 非空/≤4MB、tag/key/group/delay 校验；
- `consumer/AckMessageActivity` / `ChangeInvisibleDurationActivity`：topic/group 校验、
  invisible time 校验；
- `common/GrpcValidator`、`config/ProxyConfig` 默认值（minInvisible 10s、
  maxInvisible 12h、maxMessageGroup 64B、maxDelay 1d、maxMessageSize 4MB）。

## 2. 已对齐实现（本轮）

1. `messaging_min.proto` 的 `Code` 枚举扩展为官方 rocketmq-apis 的完整取值
   （40001–40017、40100–40300、40400–40403、40800、41300/41301、42800–43101、
   50000–50502、60000）。
2. **发送路径**：
   - topic：非空、长度 ≤127、仅 `%|a-zA-Z0-9_-`、禁止系统 topic → `ILLEGAL_TOPIC`；
   - tag：非空白、禁止 `|`、禁止控制字符 → `ILLEGAL_MESSAGE_TAG`；
   - keys：禁止空白/控制字符 → `ILLEGAL_MESSAGE_KEY`；
   - message group：非空白、<64 字节、无控制字符 → `ILLEGAL_MESSAGE_GROUP`；
   - delay：超过 1 天 → `ILLEGAL_DELIVERY_TIME`；
   - body：>4MB → `MESSAGE_BODY_TOO_LARGE`。
3. **接收路径**：
   - 校验 topic/group 格式与系统资源 → `ILLEGAL_TOPIC` / `ILLEGAL_CONSUMER_GROUP`；
   - `invisible_duration` 必须在 [10s, 12h] → `ILLEGAL_INVISIBLE_TIME`；
   - tag 过滤器表达式校验 → `ILLEGAL_FILTER_EXPRESSION`；
   - **跨队列 POP**：与 5.5.1 `ReceiveMessageQueueSelector(brokerName)` 一致，
     ReceiveMessage 扫描 topic 的全部本地队列（不再局限请求 messageQueue.id），
     避免多队列下空队列长轮询饿死客户端；
   - **pollingTime**：无 `MQ_GRPC_LONG_POLL_MS` 时按 5.5.1 公式
     `deadline - requestTimeout/2` 并夹在 [5s, 20s]；测试用环境变量覆盖保持快速。
4. **ACK / 修改不可见时间**：
   - topic/group 校验；无效 receipt handle → `INVALID_RECEIPT_HANDLE`；
   - ChangeInvisibleDuration 上限 12h。
5. **QueryRoute / QueryAssignment**：topic/group 格式与系统资源校验。

## 3. 测试

- 新增 `grpc_messaging::grpc_validation_codes_match_rocketmq_5_5_1`：
  TBW102→ILLEGAL_TOPIC、`a|b` tag→ILLEGAL_MESSAGE_TAG、2 天延迟→ILLEGAL_DELIVERY_TIME、
  1s invisible→ILLEGAL_INVISIBLE_TIME、CID_RMQ_SYS_*→ILLEGAL_CONSUMER_GROUP、
  非法 receipt handle→INVALID_RECEIPT_HANDLE；
- `grpc_messaging` 共 30 个测试通过；
- 因 5.5.1 receive 最小不可见时间为 10s，`java-matrix5` 的 SimpleConsumer
  invisible 从 3s 调整为 15s，重跑 5.2.2 矩阵仍 **7/7**；
- `run-clients.sh go node python csharp` 复测（各 30 条）仍全部通过；Rust 10/10；
- Java Matrix5 在跨队列 POP 后重跑 5.2.2 矩阵仍 **7/7**（push/FIFO 因 5–20s
  长轮询有 22s 级耗时但通过）；
- workspace tests 458 passed。

## 4. 尚未对齐/说明

- 5.5.1 在 deadline 不足最小轮询时间时返回 BAD_REQUEST/ILLEGAL_POLLING_TIME；本实现
  回退到 `deadline - 200ms`（避免 gRPC deadline 竞态），未返回该错误码；
- 请求级显式 `long_polling_timeout` 字段不在 5.x 客户端 proto 中，未建模；
- 5.5.1 的 `MESSAGE_BODY_EMPTY`（空 body 检查默认开启）未在客户端 proto 中提供，
  本实现暂不拒绝空 body；
- 5.5.1 对 message property 总大小、事务恢复时长等限制未全部纳入。

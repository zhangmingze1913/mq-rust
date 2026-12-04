# R596 · 5.x gRPC：QueryRoute / QueryAssignment / Heartbeat

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：5.x 客户端启动所需的路由发现与保活三件套可用——`QueryRoute` 返回队列与 broker 地址、`QueryAssignment` 返回队列分配、`Heartbeat` 校验 `client_type` 并返回 OK。测试 186 → 187。

---

## 1. Proto 补充（`messaging_min.proto`，字段号与上游一致）

- `AddressScheme`/`Address`/`Endpoints`（`scheme=1`、`addresses=2`；`host=1`、`port=2`）
- `Permission`（NONE=1/READ=2/WRITE=3/READ_WRITE=4）
- `Broker`（`name=1`、`id=2`、`endpoints=3`）
- `MessageQueue` 扩展：`permission=3`、`broker=4`、`accept_message_types=5`
- `ClientType`（PRODUCER=1/PUSH_CONSUMER=2/SIMPLE_CONSUMER=3）
- `Assignment{message_queue=1}`
- `QueryRouteRequest{topic=1,endpoints=2}` / `QueryRouteResponse{status=1,message_queues=2}`
- `QueryAssignmentRequest{topic=1,group=2,endpoints=3}` / `QueryAssignmentResponse{status=1,assignments=2}`
- `HeartbeatRequest{group=1,client_type=2}` / `HeartbeatResponse{status=1}`

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

- `MessagingSvc` 新增 `advertise: Arc<String>`，`grpc::serve` 增加同名参数（`main` 传入 `--advertise-addr`，测试传固定地址）。
- `queues_of(topic)`：按 `store.queue_nums()` 生成队列 0..N-1，权限 `READ_WRITE`，`broker` 为当前 broker（name=advertise、id=0、endpoints 由 advertise 解析 host/port，scheme=IPv4），`accept_message_types=[NORMAL]`。
- `QueryRoute`：topic 空 → `ILLEGAL_TOPIC`；否则返回队列列表。
- `QueryAssignment`：topic/group 任一为空 → `BAD_REQUEST`；否则每个队列一个 `Assignment`。
- `Heartbeat`：`client_type=CLIENT_TYPE_UNSPECIFIED` → `BAD_REQUEST("client_type is required")`，否则 `OK`。
- `proxy_e2e` 中 `grpc::serve` 调用补传 advertise 参数。

## 3. 测试（+1）

`grpc_route_assignment_and_heartbeat`（真实 broker 进程，`--queues 4`）：
- `QueryRoute` → `OK`、4 个队列（id 0..3）、`permission=READ_WRITE`、broker 端点 host=`127.0.0.1`、port=remoting 端口；
- `QueryAssignment` → `OK`、4 个 assignment，队列 id 与 route 一致；
- `Heartbeat(PUSH_CONSUMER)` → `OK`；
- `Heartbeat(client_type=未指定)` → `BAD_REQUEST`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 187 passed / 0 failed
```
过程中修复了 `mq-client` 两个重试用例的竞态：`dead_addr()` 原先 bind 后立刻释放端口，并行测试可能抢占该端口使“死地址”变成活服务；改为**保持监听并立即关闭连接**的端点（端口不再被复用）。

## 4. 未覆盖（G18 剩余）

| 项 | 说明 |
|---|---|
| Assignment 负载均衡 | 每次返回全部队列，无按 client 分配/重平衡 |
| 路由变化 | 无 broker 上下线推送（`Telemetry`/路由版本） |
| 多 broker | 只返回本 broker，未合并 NameServer 路由表 |
| `client_type` 校验 | 只校验非 0；未知枚举值未拒绝 |
| 认证 | 5.x 签名头未校验 |
| 其余 RPC | ChangeInvisibleDuration、EndTransaction、NotifyClientTermination、Telemetry、ForwardToDLQ |

## 5. 下一步

- R597：`ChangeInvisibleDuration` + 简易不可见队列（修正消费语义：ack 前同一 group 不可重复收到），或补 `Telemetry`/认证。优先不可见时长，因为它直接影响消费正确性。

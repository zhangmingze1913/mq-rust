# R612 · 5.x gRPC 细粒度授权（topic READ/WRITE）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：R611 只验证签名，任何合法密钥可读写任意 topic；本轮把 ACL 权限应用到 gRPC 数据面（发送=WRITE、消费/Pull/Ack=READ）。测试 205 → 206。

---

## 1. 实现

### 1.1 传递身份（`crates/mq-broker/src/grpc_auth.rs`）

- 新增 `pub struct AccessKey(pub String)`；
- interceptor 验签成功后把 access key 写入 **request extensions**；
- 新增 `GrpcAuth::allows(access_key, topic, action)` 与 `allows_group(...)`，直接复用 `AclPolicy`（与 Remoting 同一份 ACL 文件、同一套 `READ/WRITE/ANY/ALL/DENY` 语义）。

### 1.2 处理器授权（`crates/mq-broker/src/grpc.rs`）

- `MessagingSvc` 增加 `auth: Option<Arc<GrpcAuth>>`；
- 私有方法 `authorize(request, topic, action)`：
  - `auth` 未配置 → 放行；
  - 缺少 `AccessKey` 扩展 → `UNAUTHENTICATED`（理论上前置 interceptor 已拦截）；
  - ACL 不允许 → `PERMISSION_DENIED("access key is not allowed to <action> topic <topic>")`。
- 应用点：

| RPC | 动作 |
|---|---|
| `SendMessage` | 每条消息的 topic 做 **WRITE** 检查（空 topic 交由原有 `BAD_REQUEST` 分支） |
| `ReceiveMessage` | message_queue.topic **READ** |
| `PullMessage` | message_queue.topic **READ** |
| `AckMessage` | request.topic **READ** |

## 2. 测试（+1）

`grpc_topic_authorization`（真实 broker + ACL 文件，两个账户）：
- `writer`：`write-topic` 仅 `WRITE`；`reader`：同 topic 仅 `READ`；
- writer 发送 → `OK`；
- reader 发送 → `PERMISSION_DENIED`（gRPC 状态，客户端 `tonic::Code::PermissionDenied`）；
- reader Pull → 成功且收到 1 条；
- writer Pull → `PERMISSION_DENIED`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 206 passed / 0 failed
```

## 3. 未覆盖

| 项 | 说明 |
|---|---|
| Admin RPC | 未按 topic/group 授权（只要求有效签名；`DeleteSubscription` 等仍可被任意合法密钥调用） |
| group 级权限 | `ReceiveMessage` 未校验 group 维度（`allows_group` 已提供但未接入） |
| `AckMessage` | 只检查请求级 topic；批量 entry 内 topic 未逐个校验 |
| 缓存 | 每次 RPC 线性遍历 permissions，未做编译/缓存 |
| ACL 热加载 | 仍需重启 |
| 防重放 | 未加时间戳/nonce |

## 4. 下一步

- R613：Admin RPC 授权（按 topic/group 校验 + 管理动作要求 `ANY/ALL`）、group 维度接入；或 ACL 热加载；也可回到 4.9.8 的 G6 `suggestWhichBrokerId` 读扩散。

# R611 · 5.x gRPC 认证（x-mq-authorization）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：新增 gRPC 认证层——校验 5.x 客户端的 `x-mq-authorization`（MQv2-HMAC-SHA1）签名，ACL 文件与 Remoting 复用。测试 202 → 205。

---

## 1. 背景与复用

仓库已有 Remoting 侧的 `acl.rs`（ACL JSON：`accounts[].accessKey/secretKey/permissions`）与 `hmac.rs`（纯 Rust 的 SHA1/HMAC-SHA1/Base64），本轮直接复用，避免新增加密依赖（不引 `hmac`/`sha1`/`base64` crate）。

## 2. 协议格式

5.x 客户端在 metadata 中发送：

```text
x-mq-authorization: MQv2-HMAC-SHA1 Credential=<accessKey>, SignedContent=<base64>, Signature=<base64>
```

校验流程（`crates/mq-broker/src/grpc_auth.rs`）：

1. 必须存在 header 且以 `MQv2-HMAC-SHA1 ` 开头；
2. 解析三要素，缺一即 `UNAUTHENTICATED`；
3. `AclPolicy::secret(accessKey)` 查密钥，未知 access key → `UNAUTHENTICATED`；
4. `SignedContent` base64 解码；`HMAC-SHA1(secret, content)` 的 base64 与 `Signature` **常量时间比较**；
5. 通过则放行。

## 3. 接线

- `MQ_GRPC_ACL_FILE` 指向 ACL JSON（与 Remoting 同一份）；未设置/空账户 → 认证关闭（保持旧行为并打 info 日志）；
- `GrpcAuth::from_env()` 在 `main.rs` 启动 gRPC server 前加载；
- `grpc::serve(..., auth)` 增加参数，对 **全部 gRPC 服务**（内部 admin、MessagingService、上游 Admin）统一套 `AuthLayer`（tower `Layer`/`Service`）；
- 认证失败时返回 gRPC 响应头 `grpc-status: 16`（`UNAUTHENTICATED`）与 `grpc-message`，客户端得到 `tonic::Code::Unauthenticated`；
- `auth = None` 时层直通（测试/开发默认）。

## 4. 测试（+3）

### 4.1 单元测试（`grpc_auth.rs`）

- `accepts_a_correct_signature`：正确签名返回 access key；
- `rejects_bad_signatures_and_unknown_keys`：错误密钥签名、未知 access key、缺 header、错误算法均失败。

### 4.2 端到端（`grpc_authentication_required`，真实 broker + ACL 文件）

1. 无 header 的 `SendMessage` → `Unauthenticated`；
2. 正确签名 → `OK`；
3. 错误 secret 签名 → `Unauthenticated`；
4. 未知 access key → `Unauthenticated`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 205 passed / 0 failed
```

## 5. 未覆盖

| 项 | 说明 |
|---|---|
| 细粒度授权 | 只校验签名；gRPC 路径未按 topic/group 检查 ACL `permissions`（Remoting 路径已检查） |
| 防重放 | 上游 header 无时间戳/nonce，本轮未额外加 |
| 密钥轮换 | ACL 文件变更需重启 |
| TLS 配合 | 认证可与 TLS 同时启用，但未强制“认证必须 TLS” |
| 5.x SDK 联调 | 未用真实 Java SDK 验证 header 生成 |

## 6. 下一步

- R612：gRPC 细粒度授权（解析请求 topic/group 后调用 `AclPolicy::allows`）+ ACL 文件热加载；或转 4.9.8 G6 `suggestWhichBrokerId` 读扩散。

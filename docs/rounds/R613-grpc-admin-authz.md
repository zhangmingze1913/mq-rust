# R613 · 5.x gRPC：Admin 授权与 group 维度校验

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：R612 只覆盖数据面 topic 权限，管理类 RPC 仍对任何已认证密钥开放，消费也未校验 group。本轮补上 **Admin 授权** 与 **group READ 校验**。测试 206 → 207。

---

## 1. 实现

### 1.1 Admin 身份判定（`grpc_auth.rs`）

```rust
/// 管理密钥 = 在 `*` 上拥有 ANY/ALL 权限的账户
pub fn is_admin(&self, access_key: &str) -> bool {
    self.policy.allows(access_key, "*", "ANY", "")
}
```

### 1.2 管理类 RPC（`crates/mq-broker/src/grpc.rs`）

- `MessagingAdminSvc` 新增 `auth: Option<Arc<GrpcAuth>>` 与 `authorize_admin(&request)`：
  - 未启用 ACL → 放行；
  - 缺少 `AccessKey` 扩展 → `UNAUTHENTICATED`；
  - 非管理密钥 → `PERMISSION_DENIED("access key is not allowed to perform administrative operations")`。
- 已接入：`ChangeLogLevel`、`DeleteSubscription`、`ResetGroupOffset`。

### 1.3 group 维度（数据面）

- 新增 `MessagingSvc::authorize_group`（调用 `AclPolicy::allows_group`，动作 `READ`）；
- `ReceiveMessage` 在 topic READ 之后追加：`(topic, group)` 必须通过 group 权限检查，否则 `PERMISSION_DENIED("access key is not allowed to read group <g> on topic <t>")`。

## 2. 测试（+1）

`grpc_admin_and_group_authorization`（真实 broker + ACL 文件，三个账户）：
- `admin`：`*` + `ANY`；`writer`：`write-topic` + `WRITE`；`grouped`：`write-topic` + group `allowed-group` + `READ`；
1. writer 发送 1 条消息 → `OK`；
2. writer 调用 `ChangeLogLevel` → `PermissionDenied`；admin 调用 → `OK` 且 remark 含 `debug`；
3. writer 调用 `DeleteSubscription` → `PermissionDenied`；admin 调用 → `OK`；
4. `grouped` 用 `denied-group` 消费 → `PermissionDenied`；
5. `grouped` 用 `allowed-group` 消费 → 成功收到 1 条。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 207 passed / 0 failed
```

## 3. 未覆盖

| 项 | 说明 |
|---|---|
| 其余 Admin RPC | `QueryMessage`/`VerifyMessage`/`ListSubscription` 等仍只要求有效签名（读操作，风险较低但未细分） |
| `AckMessage` group | 仍只校验请求级 topic；未按每条 receipt 的 group 检查 |
| `UpdateOffset` | 未要求 group WRITE 权限 |
| ACL 热加载/防重放 | 未实现 |
| 5.x SDK 联调 | 未验证真实客户端 ACL 行为 |

## 4. 下一步

- R614：ACL 文件热加载（SIGHUP/定时 mtime 检查）或补齐 `AckMessage`/`UpdateOffset` 的 group 权限；也可转 4.9.8 的 G6 `suggestWhichBrokerId` 读扩散。

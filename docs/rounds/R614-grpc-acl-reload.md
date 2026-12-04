# R614 · ACL 热加载 + Ack/UpdateOffset 的 group 授权

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：ACL 文件修改后无需重启即可生效；`AckMessage` 按 receipt handle 中的 group 逐条校验，`UpdateOffset` 要求 group WRITE 权限。测试 207 → 208。

---

## 1. ACL 热加载（`crates/mq-broker/src/grpc_auth.rs`）

- `GrpcAuth` 由单一 `policy: AclPolicy` 改为：
  ```rust
  struct AclState { policy: AclPolicy, mtime: Option<SystemTime>, checked: Instant }
  pub struct GrpcAuth { path: Option<PathBuf>, state: RwLock<AclState> }
  ```
- `refresh()`：最多每 **500ms** 检查一次文件 mtime；变化时重新 `AclPolicy::load`：
  - 成功 → 替换策略并记录 `gRPC ACL reloaded`；
  - 失败 → 保留旧策略并 `warn`（不会因一次坏文件导致全部拒绝）；
- `verify`/`allows`/`allows_group`/`is_admin` 入口均先 `refresh()` 再读取 `RwLock`；
- `GrpcAuth::new(policy)`（单测用）无文件路径，永不重载。

## 2. group 维度补齐

| RPC | 行为 |
|---|---|
| `AckMessage` | 先校验请求级 topic READ；再对每个 receipt handle 解码出的 `(group, topic)` 做 group **READ** 校验，任一条不通过即整请求 `PERMISSION_DENIED` |
| `UpdateOffset` | 要求 `(group, topic)` 的 group **WRITE** 权限（提交位点属于写操作） |

`authorize_group` 增加 `action` 参数，`ReceiveMessage` 继续使用 READ。

## 3. 测试（+1）

`grpc_acl_hot_reload_and_ack_group_authz`（真实 broker + ACL 文件）：
1. ACL 中 `hot` 对 `hot-topic` 有 WRITE → 首次发送 `OK`；
2. **重写 ACL** 把 `hot` 改为 READ（secret 不变），等待 1.2s →
3. 再次发送 → `PERMISSION_DENIED`（说明热加载生效，且签名仍被认可）；
4. `grouped`（仅 allowed-group READ）对 `denied-group` 的 receipt handle 执行 Ack → `PERMISSION_DENIED`；
5. `committer`（allowed-group WRITE）`UpdateOffset(allowed-group)` → `OK`；
6. `committer` `UpdateOffset(denied-group)` → `PERMISSION_DENIED`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 208 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 重载触发 | 仅在请求路径上按 mtime 轮询；无请求时不会重载（无后台任务） |
| 重载测试时序 | 测试依赖 500ms 节流 + 1.2s 等待，属于时间敏感用例 |
| Ack 部分失败 | 任一条无权限则整请求失败，未逐条返回状态 |
| `UpdateOffset` | 仅 group WRITE，不校验 topic WRITE |
| 防重放/TLS 强制 | 仍未实现 |

## 5. 下一步

- R615：回到 4.9.8 的 G6 `suggestWhichBrokerId` 读扩散，或 M7 性能项（发送/拉取基线）；也可补 ACL 后台重载任务与 TLS 强制。

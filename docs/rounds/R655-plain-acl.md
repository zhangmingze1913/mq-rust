# R655 · 4.9.8 `plain_acl.yml` 兼容

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G15（ACL 文件格式）
> 结果：`--acl-file` 现在同时接受 4.9.8 `plain_acl.yml`（全局白名单、admin、defaultTopicPerm/defaultGroupPerm、topicPerms/groupPerms）与旧 JSON 格式。测试 247 → 249。

---

## 1. 4.9.8 格式

```yaml
globalWhiteRemoteAddresses:
  - 10.10.10.*
accounts:
  - accessKey: rocketmq2
    secretKey: 12345678
    admin: false
    defaultTopicPerm: DENY
    defaultGroupPerm: SUB
    topicPerms:
      - topicA=WRITE
    groupPerms:
      - groupA=SUB
```

## 2. 实现（`crates/mq-broker/src/acl.rs`）

- `AclPolicy::load` 自动识别：以 `{` 开头走原 JSON 解析，否则按 YAML `plain_acl.yml` 解析（新增 `serde_yaml` 依赖）；
- `AclAccount` 增加 `admin`、`defaultTopicPerm`、`defaultGroupPerm` 字段（JSON 通过 serde default 保持兼容）；
- `topicPerms`/`groupPerms` 的 `name=PERM` 条目转换为内部权限规则；
- 权限判定顺序：
  1. `globalWhiteRemoteAddresses` 命中 → 直接放行；
  2. `admin: true` → 直接放行；
  3. 账号 `whiteRemoteAddress` 不匹配 → 拒绝；
  4. 显式规则：`DENY` 立即拒绝，`ANY/ALL/<action>` 放行；
  5. 无匹配时使用 `defaultTopicPerm` / `defaultGroupPerm`。

## 3. 测试（+2）

- `loads_plain_acl_yaml`：secret、`topicA=WRITE` 放行、同 topic READ 拒绝、未匹配 topic 因 `defaultTopicPerm: DENY` 拒绝、全局白名单 IP 放行、admin 账号放行任意、`groupA=SUB` 放行（及默认组权限）；
- `still_loads_the_legacy_json_acl`：旧 JSON 文件行为不变。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 249 passed / 0 failed
```

## 4. 仍存差异

| 项 | 4.9.8 | mq-rust R655 |
|---|---|---|
| 文件格式 | `plain_acl.yml` | ✅ 兼容（含全局白名单/admin/默认权限） |
| 逐命令管理面授权 | `admin` 权限控制管理命令 | 部分：请求路径鉴权已有，管理命令级 ACL 未细分 |
| 热加载 | 支持 | 现有 `--acl-file` 热加载保持（请求路径生效） |
| 优先级 | 全局白名单 > admin > 账号白名单 > 规则 > 默认 | 一致 |

## 5. 下一步

- R656：管理命令级授权细分，或 G16 剩余码（317/328/329）。

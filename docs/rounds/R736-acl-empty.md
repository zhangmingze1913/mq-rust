# R736 · 无 ACL 时 52 的响应

> 日期：2026-12-06
> 计划来源：[R728](../rounds/R728-acl-codes.md) 的边界（未配置 ACL 时的 ACL 查询）
> 结果：无 `--acl-file` 时 52 返回 `SUCCESS` + `{accounts: []}`（admin 门禁仅在存在 ACL 策略时生效）。测试 298 → 299。

---

## 1. 行为说明

`server` 的 ACL 校验块只在 `config.acl_policy` 存在时执行：

- 无 ACL 文件 → 不做签名/管理员校验，52 走 handler 的 fallback `{ "accounts": [] }`；
- 有 ACL 文件 → 先验签，再按 admin 门禁校验 52。

## 2. 测试（+1）

`admin_topics.rs::acl_info_without_acl_returns_empty`：
1. 不带 `--acl-file` 启动 broker；
2. 直接请求 52 → `SUCCESS` 且 `accounts` 为空数组。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 299 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 无 ACL | 与 4.9.8 未启用 ACL 时的"开放"语义一致 |
| 有 ACL | 必须签名 + admin 才能访问 52 |

## 4. 下一步

- R737：终审刷新到 299 项，或继续剩余边界项。

# R734 · 46 CHECK_CLIENT_CONFIG 响应体 + 321 边界

> 日期：2026-12-06
> 计划来源：管理码边界审计
> 结果：`CHECK_CLIENT_CONFIG(46)` 按 4.9.8 约定返回 body `true`；新增测试同时覆盖 321 `QUERY_CONSUME_QUEUE` 的越界 queueId 拒绝。测试 297 → 298。

---

## 1. 变更

| 项 | 旧 | 新 |
|---|---|---|
| 46 | `SUCCESS` + version 409，无 body | `SUCCESS` + version 409 + body `true`（4.9.8 约定：客户端配置已是最新） |

321 已有实现（读 CQ 条目），本轮补边界测试：`queueId=-1` → `SYSTEM_ERROR`。

## 2. 测试（+1）

`admin_topics.rs::check_client_config_and_query_bounds`：
1. 46 → `SUCCESS` 且 body 为 `true`；
2. 321 `topic/queueId=-1/index=0/count=10` → `SYSTEM_ERROR`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 298 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 46 | 总是回答"配置最新"；不实现真实配置比对 |
| 321 | 越界/空 topic 拒绝；正常范围按 CQ 读取 |

## 4. 下一步

- R735：终审刷新到 298 项，或做 `acceptance.sh quick` 回归。

# R665 · Abort / checkpoint 接入管理面

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G4 收尾（R664 遗留）
> 结果：admin HTTP 增加 `/abort`（查询/触发）、`/abort/clear`、`/checkpoint`，运维无需重启即可 fail-stop、恢复与落 checkpoint。测试 260 → 261。

---

## 1. 接口

| 方法 | 路径 | 行为 |
|---|---|---|
| GET | `/abort` | `{"aborted": bool, "reason": string?}` |
| POST | `/abort` | body `{"reason":"..."}` → `store.abort(reason)`（缺省 "manual abort"） |
| POST | `/abort/clear` | `store.clear_abort()` → `{"aborted":false}` |
| POST | `/checkpoint` | `store.checkpoint()` → `{"checkpointed":true}`；失败 500 |

沿用现有 admin 鉴权：配置 `--admin-token` 时，除 `/fence`、`/health` 外都要求 token。

## 2. 测试（+1）

`controller_admin::abort_and_checkpoint_endpoints`：
1. `GET /abort` → `aborted=false`；
2. `POST /abort`（reason="disk failure"）→ `aborted=true`，store 同步为 aborted；
3. `POST /abort/clear` → `aborted=false`，store 解除；
4. `POST /checkpoint` → 200 且 `<root>/checkpoint.json` 存在。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 261 passed / 0 failed
```

## 3. 仍存差距

| 项 | 说明 |
|---|---|
| 快速启动 | checkpoint 仍只是元数据；启动回放未优化 |
| 自动 abort | 写失败未自动触发 abort（仅管理面/代码显式调用） |
| 鉴权 | `/abort` 依赖 admin token，未区分只读/管理员角色 |

## 4. 下一步

- R666：基于持久化队列索引的快速启动（G4 最后一块），或 G19 多节点部署验证。

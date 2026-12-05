# R658 · 就绪探针接入 Raft 领导权

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G19（部署清单接线）
> 结果：`/ready` 除 fencing 外，现在也反映 Raft 领导权——follower 返回 503，避免 Service 把流量发给非 leader。测试 251 → 252。

---

## 1. 现状盘点

- `deploy/k8s/mq-rust.yaml` 的 namesrv / broker / tc 三个 Deployment **已有** `readinessProbe`(`/ready`) 与 `livenessProbe`(`/health`) 以及资源限制；
- broker 的 `/ready` 原本只检查 fenced（read-only），Raft follower 也会返回 200，导致 Service 把写流量路由到非 leader。

## 2. 实现（`crates/mq-broker/src/admin.rs`）

抽出纯函数：

```rust
fn readiness(fenced: bool, leader: Option<bool>) -> (&'static str, String)
```

- `fenced = true` → `503 {"ready":false,"reason":"fenced"}`
- `leader = Some(false)` → `503 {"ready":false,"reason":"not leader","leader":false}`
- `leader = Some(true)` → `200 {"ready":true,"fenced":false,"leader":true}`
- 未启用 Raft（`None`）→ `200 {"ready":true,"fenced":false}`（单机 broker 行为不变）

`/ready` 处理器读取 `raft.get().map(|raft| raft.is_leader())` 后调用该函数。

## 3. 测试（+1）

`admin::tests::readiness_reflects_fencing_and_raft_leadership`：覆盖 fenced、follower、leader、未启用 Raft 四种组合的状态码与 JSON 字段。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 252 passed / 0 failed
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 多节点部署验证 | 单节点 k3s 已验证（R646）；3 节点 Raft + Service 路由未验证 |
| leader 选举窗口 | 启动初期 `is_leader()` 为 false，探针会短暂 503（符合预期） |
| tc/namesrv 探针 | 已存在，未改语义 |

## 5. 下一步

- R659：G19 收尾（多节点 Raft 部署验证材料），或 G16 剩余码（307/317/329）。

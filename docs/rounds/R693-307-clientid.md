# R693 · 307 按 clientId 精确路由

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P3（307 clientId 路由）
> 结果：`GET_CONSUMER_RUNNING_INFO` 优先投递到请求中 `clientId` 对应的连接；该 clientId 无连接时才回退到组内任一连接。测试 277 → 278。

---

## 1. 实现

- `connections.rs`：新增 `ConsumerConnections::send_to(group, client_id, cmd)`，按 `(group, clientId)` 精确取 sender；
- `server.rs` 307 处理：
  ```text
  clientId 为空        → send(group)（任一连接）
  clientId 有对应连接  → send_to(group, clientId)
  clientId 无对应连接  → 回退 send(group)
  都失败               → CONSUMER_NOT_ONLINE
  ```
- 响应仍按 opaque 关联、5s 超时（R692 机制不变）。

## 2. 测试（+1）

`consumer_running_proxy.rs::consumer_running_info_prefers_the_requested_client`：
1. 两个连接分别以 `cid-1`、`cid-2` 心跳注册同一 group；
2. 请求 307 且 `clientId=cid-2`；
3. `cid-2` 收到并回复 `cid-2-info`，请求方收到；
4. 断言 `cid-1` 从未收到 307（可能收到 `NOTIFY_CONSUMER_IDS_CHANGED(40)` 广播，允许）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 278 passed / 0 failed
```

## 3. 边界

| 场景 | 行为 |
|---|---|
| clientId 匹配 | 精确投递 |
| clientId 未知（客户端未上报） | 回退组内任一连接（4.9.8 会返回 NOT_ONLINE） |
| 5s 无响应 | `SYSTEM_ERROR` + 明确 remark |

## 4. 下一步

- R694：120+ 轮阶段小结（G 清单/证据复核、1.0 差距收敛），或 K8s 多节点再尝试。

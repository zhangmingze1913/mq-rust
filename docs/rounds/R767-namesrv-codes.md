# R767 · namesrv 管理码：224 按集群查主题、322 数据版本

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（namesrv 侧 224/322 未实现）
> 结果：224 返回指定集群的已知主题（仅本集群），322 返回单调 epoch 组成的 DataVersion。测试 311 → 313。

---

## 1. 实现

`mq-namesrv/src/server.rs`：

- **224 GET_TOPICS_BY_CLUSTER**：
  - 缺 `cluster` → `SYSTEM_ERROR`；
  - cluster 等于本 namesrv 集群 → 返回 `topicList`（当前已知主题）；
  - 其它集群 → 空列表（mq-rust namesrv 单集群，不做跨集群聚合）。
- **322 QUERY_DATA_VERSION**：
  - body `{"counter": broker_epoch, "timestamp": now_ms}`；
  - ext `changed=true`；
  - `broker_epoch` 在每次 broker 注册时递增，作为主题配置版本号。

`protocol`：新增 `QUERY_DATA_VERSION = 322`（`GET_TOPICS_BY_CLUSTER = 224` 已存在）。

## 2. 测试（+2）

- `topics_by_cluster_filters_by_cluster`：本集群返回 `orders`，其它集群空列表；
- `query_data_version_reports_epoch`：epoch=7 时 body counter=7、timestamp>0、`changed=true`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 313 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 多集群 | namesrv 只维护本集群主题，跨集群返回空 |
| 数据版本 | 与 broker 注册 epoch 绑定，非主题配置哈希 |
| changed | 恒为 true（客户端会刷新路由） |

## 4. 下一步

- R768：终审归档到 313 项；或继续 namesrv/管理码边界。

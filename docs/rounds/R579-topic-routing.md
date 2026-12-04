# R579 · M2.3：按 topic 过滤路由 + broker 向多个 namesrv 注册

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M2 第 2/4 项（G1）
> 结果：broker 注册时上报 topic 列表（`topicConfigTable` 形态），namesrv 按 topic 过滤路由；未知 topic 回退全量（近似 `TBW102` 自动创建）；`--namesrv` 支持逗号分隔多地址，broker 逐个注册；端到端测试覆盖过滤 + 持久化。测试 162 → 164。

---

## 1. 实现

### 1.1 注册表记录 topic（`mq-namesrv/src/lib.rs`）

- `BrokerRoute` 新增 `topics: Vec<String>`。
- `set_topics(...)`：每次注册更新 topic 列表并刷新心跳。
- `brokers_for_topic(topic)` / `has_topic_reports()`：供路由过滤。

### 1.2 注册报文解析（`mq-namesrv/src/server.rs`）

- `REGISTER_BROKER` 读取 body：
  - 4.9.8 `RegisterBrokerBody` 形态：`{"topicConfigTable": {...}, "filterServerList": [...]}`，取 `topicConfigTable` 的 key；
  - 也接受字符串数组（测试/简写）。
- `route_for(state, topic)`：
  - 无注册 → 静态单 broker；
  - 有 topic 上报且该 topic 有 owner → **只返回 owner**；
  - topic 无 owner（客户端即将自动创建）→ 返回全量注册表，与 4.9.x `TBW102` 行为一致。
- 持久化新增 `topics` 字段，重启恢复。

### 1.3 Broker 侧（`crates/mq-broker/src/main.rs`）

- `--namesrv` 支持 `host:port,host:port`：拆分为列表，每个周期对**每个** namesrv 发送注册。
- 注册 body 携带当前 topic 列表（`store.topic_names()`，每轮刷新），形态 `{"topicConfigTable": {topic: {"topicName": topic}}, "filterServerList": []}`。

### 1.4 端到端测试（`crates/mq-namesrv/tests/cluster_route.rs`）

- broker-a 注册 `orders`、broker-b 注册 `payments`；
- `GET_ROUTEINFO_BY_TOPIC("orders")` 只返回 broker-a，`payments` 只返回 broker-b，未知 topic 返回两个；
- SIGKILL 重启后过滤结果不变（topic 列表随路由持久化）；
- 注销 broker-b 后 `orders` 仍只有 broker-a，未知 topic 只剩 broker-a。

---

## 2. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 164 passed / 0 failed
```

新增：`topic_ownership_filters_brokers`（路由表）、`route_filters_by_reported_topics`（服务端）；`cluster_route` 端到端用例扩展。

---

## 3. G1 剩余

| 项 | 说明 | 计划 |
|---|---|---|
| 路由版本/变更通知 | 客户端仍靠 30s 轮询刷新路由，无版本号/推拉通知 | M2.4 |
| topic 配置同步 | broker 只上报 topic 名，队列数/权限仍取 namesrv 全局 `--queues` | M2.4 |
| 与 RocketMQ namesrv 互通 | 未用官方 namesrv 验证注册报文兼容性（无 JDK/容器） | 待环境 |
| 多 namesrv 一致性 | broker 逐点注册，但无“全部成功才认为注册成功”的 quorum 语义 | M2.4 |

---

## 4. 下一步

- R580：M2.4——路由变更通知（`NOTIFY_CONSUMER_IDS_CHANGED` 之外的路由版本字段）+ broker 向多 namesrv 注册的失败统计；或转 M3 存储格式对齐（G2，CommitLog 4.9.8 布局）。

# R577 · M2.1：NameServer 动态注册与多 broker 路由

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M2 第 1 项（G1）
> 结果：NameServer 从“静态单 broker”改为**真实注册表**（cluster/brokerName/brokerId + 心跳 + 过期），`REGISTER_BROKER`/`UNREGISTER_BROKER`/`HEART_BEAT` 真正生效，`GET_ROUTEINFO_BY_TOPIC` 返回多 broker；Broker 启动后每 30s 主动注册。测试 153 → 161。

---

## 1. 问题（复评证据）

- 之前 `REGISTER_BROKER/UNREGISTER_BROKER/HEART_BEAT` 只打日志（`server.rs` 原 R1 注释：*accept heartbeats without mutating*），任何 topic 都返回同一个静态 `--broker-addr`。
- 多 broker / 主从 / 扩缩容在协议层不成立：客户端无论连哪个 broker，路由都指向同一地址。
- Broker 的 `--namesrv` 参数只用于日志，没有注册循环。

## 2. 实现

### 2.1 注册表（`crates/mq-namesrv/src/lib.rs`）

`RouteTable` 扩为：key = `cluster/brokerName/brokerId`，value 带 `last_seen_ms`；提供
`register`（校验地址/名称）、`unregister`、`heartbeat`（刷新时间）、`prune_stale(ttl)`、`list/len/is_empty`、`groups() -> BTreeMap<(cluster,brokerName), BTreeMap<brokerId,addr>>`。

### 2.2 协议处理（`crates/mq-namesrv/src/server.rs`）

| 请求码 | 行为 |
|---|---|
| `REGISTER_BROKER(103)` | 解析 `clusterName/brokerName/brokerId/brokerAddr`，写注册表；同一请求即心跳。缺 `brokerAddr` 返回 `SYSTEM_ERROR` |
| `UNREGISTER_BROKER(104)` | 按 `(cluster,brokerName,brokerId)` 删除 |
| `HEART_BEAT(34)` | 带 broker 身份时刷新 `last_seen_ms`；客户端心跳仅确认 |
| `GET_ROUTEINFO_BY_TOPIC(105)` | 从注册表构建 `TopicRouteData`：同一 brokerName 的 0/1 合并为一个 `BrokerData.brokerAddrs{"0":master,"1":slave}`；注册表为空时回退静态单 broker（保持 native/demo 可用） |
| `GET_BROKER_CLUSTER_INFO(106)` | 从注册表构建 `brokerAddrTable`/`clusterAddrTable`，空表回退静态 |

静态 `broker_addr` 只允许**首个注册的 master**（或本 namesrv 配置的 broker）接管，避免第二个 master 抢占 admin/fence 端点地址。

### 2.3 Broker 主动注册（`crates/mq-broker/src/main.rs`）

- 新增 `--broker-number`（默认 0，0=master）与 `--register-interval-ms`（默认 30000，0 关闭）。
- 启动后 `tokio::spawn` 循环：连 `--namesrv`，发 `REGISTER_BROKER`（`clusterName/brokerName/brokerId/brokerAddr`），读响应码；失败只告警不阻塞 broker。
- `brokerName` 沿用现有 `--broker-id` 参数（历史命名，实际是 name），`brokerAddr` 取 `--advertise` 或 `--advertise-addr`。

---

## 3. 测试（+8）

`mq-namesrv/src/lib.rs`：
- `master_and_slave_share_one_group`：0/1 合并到同一 group、两个 broker 两组。
- `heartbeat_and_stale_pruning`：心跳命中/未命中，ttl=0 不清理。
- `empty_address_is_rejected`：空地址拒绝。
- （原有 `register_and_remove` 保留）

`mq-namesrv/src/server.rs`：
- `register_broker_builds_multi_broker_route`：注册 3 条（a:0/a:1/b:0）→ 路由 2 组、a 有 2 个地址、静态地址为 a:0。
- `unregister_broker_removes_it_from_route`：注销从节点后只剩 1 个地址。
- `register_without_address_is_rejected`：`SYSTEM_ERROR` 且表为空。
- `empty_registry_falls_back_to_static_route`：无注册时回退静态。
- `heartbeat_refreshes_registered_broker`：心跳不新增条目。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 161 passed / 0 failed
```

---

## 4. 尚未完成（G1 内）

| 项 | 说明 | 计划 |
|---|---|---|
| topic → broker 过滤 | 现在返回**所有**已注册 broker，不按 topic 归属过滤（简化） | M2.2（需要 broker 上报 topic 配置） |
| 注册表持久化 | 重启后注册表清空，等待 broker 下个心跳周期恢复 | M2.2（写入 `route_file`） |
| 过期清理任务 | `prune_stale` 已实现但未接入定时任务 | M2.2（每 10s 扫描） |
| 主从 brokerId | brokerId 由 `--broker-number` 手工指定，未接 controller 分配 | M4（controller 语义） |
| Java SDK 验证 | 无 JDK，未复跑 4.9.8 客户端路由刷新 | 待环境 |
| Namesrv 集群一致性 | 单实例；RocketMQ namesrv 本身不互通，但多实例需各自收到注册 | M2 后续（broker 向全部 namesrv 注册） |

---

## 5. 下一步

- R578：注册表持久化 + 过期清理任务 + “namesrv + 2 broker” 端到端集成测试（同一个 namesrv 上看两条路由，kill 一个 broker 后路由消失）。

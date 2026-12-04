# R578 · M2.2：注册表持久化、过期清理与端到端路由验证

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M2 第 3–4 项（G1）
> 结果：`--route-file` 持久化 broker 注册表（原子写、重启恢复）；每 10s 清理超过 `--broker-ttl-ms`（默认 120s）未注册的 broker；新增端到端测试：真实 namesrv 进程 + 2 个 broker 注册 + SIGKILL 重启后路由仍在 + 注销后路由收缩。测试 161 → 162。

---

## 1. 实现

### 1.1 持久化（`mq-namesrv/src/server.rs`、`src/main.rs`）

- `persist_routes(state)`：把注册表写入 `--route-file` 的 `brokers` 数组（`cluster/brokerName/brokerId/addr/lastSeenMs`），同时保留 `broker_addr`、`epoch` 旧字段（native 管理工具仍在读）。
- 写入方式：写 `<file>.tmp` 后 `rename`，避免半写文件。
- 触发点：`REGISTER_BROKER`、`UNREGISTER_BROKER`、清理任务删除 broker 后。
- 启动时 `main.rs` 读取 `brokers` 并 `RouteTable::register` 恢复；`lastSeenMs` 一并恢复，因此重启后过期判断仍然有效。

### 1.2 过期清理（`src/server.rs::run`）

后台任务每 **10s** 调 `prune_stale(--broker-ttl-ms)`；默认 120000ms，对应 RocketMQ `brokerExpiredTime = 2 * 60 * 1000`。删除后写日志并持久化。

### 1.3 端到端测试（`crates/mq-namesrv/tests/cluster_route.rs`）

1. 启动真实 `mq-namesrv` 二进制（随机端口、`--route-file` 临时文件）。
2. 作为两个 broker 发送 `REGISTER_BROKER`（`broker-a` / `broker-b`）。
3. `GET_ROUTEINFO_BY_TOPIC` 断言返回 2 个 `brokerDatas`。
4. **SIGKILL** namesrv，用同一 `--route-file` 重启（新端口）。
5. 断言路由仍为 2 个（持久化生效）。
6. `UNREGISTER_BROKER broker-b` 后断言只剩 `broker-a`。

---

## 2. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 162 passed / 0 failed
```

`cluster_route::registered_brokers_survive_restart_and_unregister ... ok`

---

## 3. G1 剩余

| 项 | 说明 | 计划 |
|---|---|---|
| topic → broker 归属 | `GET_ROUTEINFO_BY_TOPIC` 仍返回全部已注册 broker（简化） | M2.4：broker 上报 topic 配置（`topicConfigTable`） |
| 路由版本/变更通知 | 客户端依靠轮询 30s 刷新，无版本号 | M2.4 |
| 多 namesrv 实例 | broker 只向单个 `--namesrv` 注册 | M2.4（`--namesrv` 支持逗号分隔） |
| brokerId 分配 | `--broker-number` 手工指定 | M4（controller） |

---

## 4. 下一步

- R579：M2.3——`--namesrv` 支持多地址（broker 向所有 namesrv 注册）+ 路由表按 topic 过滤（broker 注册时携带 topic 列表）。

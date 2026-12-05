# R643 · FIFO 消费组接入 CLI / 配置文件

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18/G20 收尾（R642 遗留）
> 结果：FIFO 消费组不再只靠环境变量，支持 `--fifo-groups` 与 `fifoGroups` 配置项（CLI > 配置文件 > `MQ_GRPC_FIFO_GROUPS` 兜底）；SDK 冒烟改用 CLI 验证全链路。测试 236 → 237。

---

## 1. 配置方式

| 来源 | 写法 | 优先级 |
|---|---|---|
| CLI | `--fifo-groups group-a,group-b` | 最高 |
| 配置文件 | `fifoGroups=group-a,group-b`（也接受 `fifoConsumerGroups`） | 次之 |
| 环境变量 | `MQ_GRPC_FIFO_GROUPS=group-a,group-b` | 兜底（测试/兼容） |

- `BrokerProperties` 新增 `fifo_groups: Option<String>`，`apply_config_file` 只在 CLI 未提供时填充；
- 运行时解析为 `Arc<Vec<String>>` 传入 `grpc::serve` → `MessagingSvc.fifo_groups`；
- `server_settings` 优先使用该列表，列表为空时才回退到环境变量。

## 2. 测试

- 新增单测 `fifo_groups_load_from_config_file`：配置文件解析 + CLI 覆盖；
- 既有 telemetry 测试继续覆盖 FIFO/普通组的 `fifo` 与批量设置；
- `tools/sdk-smoke/run-smoke.sh` 的 broker 改用 `--fifo-groups dlq-smoke-group`（不再用环境变量）。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 237 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → Simple 3/3 + Push 3/3 + PushRetry 3×2 + PushDlq（DLQ 读回），SMOKE_EXIT=0
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 严格串行可见性 | 目前依赖“批量 1 + offset 顺序”，未实现同 message group 的跨 offset 阻塞/跳过 |
| 配置粒度 | FIFO 组是 broker 级列表，未按订阅组写入 store 配置 |
| 计数持久化 | `delivery_attempts` 仍为内存 |

## 5. 下一步

- R644：实现同 message group 的严格串行（in-flight 组表 + 跳过其它组消息），或把 FIFO 组写入订阅组配置并暴露到管理面。

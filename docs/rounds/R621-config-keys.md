# R621 · 配置子集扩展：listenPort / storePathRootDir / namesrvAddr / defaultTopicQueueNums

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) 配置对齐
> 结果：`--config-file` 现可提供监听端口、存储根目录、NameServer 地址与默认队列数；优先级仍为 **CLI > 文件 > 默认**。测试 218 → 220。

---

## 1. 新增 properties 键

| 键 | 对应 CLI | 默认 |
|---|---|---|
| `listenPort` | `--listen`（拼成 `127.0.0.1:<port>`） | 10921 |
| `storePathRootDir` | `--store-root` | ./data/broker |
| `namesrvAddr` | `--namesrv` | 127.0.0.1:9877 |
| `defaultTopicQueueNums` | `--queues` | 8 |

实现：

- 上述 4 个 CLI 字段改为 `Option<T>`，解析后统一计算生效值（`listen_str` / `store_root` / `namesrv` / `queues`），替换原先直接读 `args.*` 的 10 处调用点；
- `BrokerProperties` 增加 `listen_port: Option<u16>`、`store_root`、`namesrv`、`queues`，类型错误（如 `listenPort=abc`）启动即报错；
- `apply_config_file` 仅填充 `None` 的字段，保持 CLI 优先。

## 2. 测试（+2）

单元测试（`main.rs::config_tests`）：
1. `properties_file_supplies_listen_store_namesrv_and_queues`：文件给出四项，`apply_config_file` 后 `args.listen == Some("127.0.0.1:12345")`、`store_root`、`namesrv`、`queues == Some(2)` 全部生效。

端到端（`tests/config_file.rs`）：
2. `config_file_listen_port_is_used_without_cli_flag`：配置文件写 `listenPort=<自由端口>` + `defaultTopicQueueNums=2`，**不传 `--listen`**，broker 在该端口监听并完成 SEND/PULL（master 语义：SEND 0、PULL 0）。

测试辅助 `start()` 增加 `port`/`pass_listen` 参数，既支持“端口来自 CLI”也支持“端口来自文件”。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 220 passed / 0 failed
```

## 3. 未覆盖

| 项 | 说明 |
|---|---|
| `brokerName`/`brokerId` | 未映射（仓库里 `--broker-id` 是名字，`--broker-number` 才是数字 id，命名与 RocketMQ 不同） |
| `brokerIP1`/`advertiseAddr` | 未从文件读取 |
| properties 语法 | 续行、转义、`:` 分隔符未支持 |
| 热加载 | 文件变更需重启 |

## 4. 下一步

- R622：`brokerIP1`/`brokerName` 映射 + `broker.properties` 冒烟（用文件启动完整 broker）；或复核 4.9.8 对标清单，确定下一批高价值缺口。

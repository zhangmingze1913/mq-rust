# R622 · 配置身份：brokerName / brokerClusterName / brokerIP1

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) 配置对齐
> 结果：`--config-file` 可提供 broker 身份三件套；`brokerIP1` 与生效的 `listenPort` 组合成对外 advertise 地址。测试 220 → 222。

---

## 1. 新增 properties 键

| 键 | 对应 CLI | 说明 |
|---|---|---|
| `brokerName` | `--broker-id`（仓库里该参数即 broker 名） | 默认 broker-a |
| `brokerClusterName` | `--cluster` | 默认 DefaultCluster |
| `brokerIP1` | `--advertise-addr` 的主机部分 | RocketMQ 里 IP 与端口分开；mq-rust 的 advertise 是 `host:port`，因此用**生效的 listenPort** 拼接 |

实现：

- `Args` 的 `broker_id`/`cluster`/`advertise_addr` 改为 `Option`，启动早期计算 `broker_name`/`cluster`/`advertise_addr` 三个生效值并替换 10 处调用点；
- `apply_config_file` 中：`brokerIP1` 只填 `advertise_addr` 为空的情况，端口取合并后的 `listenPort`（缺省 10921）；
- 优先级仍为 CLI > 文件 > 默认。

## 2. 测试（+2）

单元测试（`main.rs::config_tests`）：
1. `properties_file_supplies_broker_identity`：文件给出 `listenPort=12345`/`brokerName=cfg-broker`/`brokerClusterName=cfg-cluster`/`brokerIP1=10.0.0.9`，断言 `args.broker_id`、`args.cluster`、`args.advertise_addr == Some("10.0.0.9:12345")`。

端到端（`tests/config_file.rs`）：
2. `config_file_provides_broker_identity`：仅用配置文件（含 `listenPort`/`brokerName`/`brokerClusterName`/`brokerIP1`，**不传 `--listen`/`--broker-id`/`--cluster`/`--advertise-addr`**）启动 broker，通过 Remoting `GET_BROKER_CONFIG` 断言返回体包含 `brokerName=cfg-broker`、`clusterName=cfg-cluster`、`brokerIP1=127.0.0.1`、`listenPort=<端口>`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 222 passed / 0 failed
```

## 3. 未覆盖

| 项 | 说明 |
|---|---|
| `brokerId`（数字） | 未映射；仓库用 `--broker-number`/`--raft-id` 表达数字 id，语义与 RocketMQ 不完全一致 |
| `brokerIP2` | 未支持 |
| 端口分离 | RocketMQ 的 `listenPort` 与 `haListenPort` 分开；mq-rust 仍以单一 listen 端口推导 advertise |
| properties 语法 | 续行/转义仍未支持 |

## 4. 下一步

- R623：对 4.9.8 对标清单做一次系统复核（G 列表状态、测试矩阵、下一批高价值缺口），并更新计划文档；或补 `brokerIP2`/数字 brokerId 的配置映射。

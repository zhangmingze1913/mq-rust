# R620 · `--config-file`：RocketMQ properties 子集

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) 配置对齐
> 结果：broker 支持 `--config-file <broker.properties>`，读取 `brokerRole` / `slaveReadEnable` / `whichBrokerWhenConsumeSlowly` / `flushDiskType`；**优先级 CLI > 配置文件 > 内置默认**。测试 213 → 218。

---

## 1. 支持范围

| 配置键 | 对应 CLI | 默认 |
|---|---|---|
| `brokerRole` | `--broker-role` | async-master |
| `slaveReadEnable` | `--slave-read-enable` | false |
| `whichBrokerWhenConsumeSlowly` | `--which-broker-when-consume-slowly` | 1 |
| `flushDiskType` | `--flush-disk-type` | async |

解析规则（`read_properties`）：

- 按行读取，`#` / `!` 开头为注释，空行跳过；
- `key=value` 以首个 `=` 分割，两侧 trim；
- 未知键**保留但不生效**（与 RocketMQ properties 的宽松解析一致，便于共享配置文件）；
- 类型解析失败（如 `whichBrokerWhenConsumeSlowly=abc`）启动报错，不静默忽略；
- 布尔值接受 `true/false/1/0`（大小写不敏感）。

## 2. 实现

- `Args` 中相关字段改为 `Option<T>`，以便区分「显式传参」与「未设置」；
- `apply_config_file(&mut args)`：仅填充 `None` 的字段，实现 CLI > 文件 > 默认；
- 生效值在启动早期计算（`broker_role` / `flush_disk_type` / `slave_read_enable` / `which_broker_when_consume_slowly`），错误信息同时给出 properties 键名与 CLI 名（如 `brokerRole/--broker-role ...`）；
- `--slave-read-enable` 使用 `num_args = 0..=1, default_missing_value = "true"`，既支持裸开关也支持显式 `--slave-read-enable false`。

## 3. 测试（+5）

单元测试（`main.rs::config_tests`）：
1. `properties_parser_skips_comments_and_unknown_keys`：注释/空行/未知键处理，4 条有效键，未知键保留在原始条目中；
2. `cli_flags_override_the_config_file`：配置文件 `brokerRole=slave`，CLI 传 `--broker-role async-master` 与裸 `--slave-read-enable`，断言 CLI 胜出、`flushDiskType` 回退到文件值。

端到端（`tests/config_file.rs`，真实 broker + 原始 Remoting）：
3. `brokerRole=slave` → SEND 11 / PULL 20；
4. `brokerRole=slave` + `slaveReadEnable=true` → SEND 11 / PULL 19（读放行）；
5. 配置文件 `brokerRole=slave` + CLI `--broker-role async-master` → SEND 0 / PULL 0（主节点）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 218 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 其他键 | `listenPort`/`storePathRootDir`/`brokerId`/`namesrvAddr`/队列数等仍未从文件读取 |
| 转义/续行 | properties 的 `\` 续行与 unicode 转义未实现 |
| 热加载 | 配置文件修改需重启 |
| 优先级粒度 | 仅对上述 4 键实现；其他参数只有 CLI/默认 |

## 5. 下一步

- R621：把 `listenPort`/`storePathRootDir`/`namesrvAddr`/`defaultTopicQueueNums` 加入配置子集；或对 4.9.8 对标清单做一次系统复核并更新 G 列表与测试矩阵。

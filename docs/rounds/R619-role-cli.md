# R619 · 角色/读扩散配置进 CLI（替代环境变量）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G6 / M4 收尾
> 结果：`--broker-role`、`--slave-read-enable`、`--which-broker-when-consume-slowly` 成为正式 CLI 配置（带校验），移除 R615/R618 的三个环境变量。测试数不变（213），测试改为 CLI 驱动。

---

## 1. 变更

| 之前（环境变量） | 现在（CLI） | 说明 |
|---|---|---|
| `MQ_BROKER_ROLE=slave` | `--broker-role slave` | 取值 `async-master`（默认）/`sync-master`/`slave`，大小写不敏感；非法值启动失败并给出明确错误 |
| `MQ_SLAVE_READ_ENABLE` | `--slave-read-enable` | 4.9.8 `slaveReadEnable`，默认 false |
| `MQ_WHICH_BROKER_WHEN_CONSUME_SLOWLY` | `--which-broker-when-consume-slowly N` | 默认 1（对齐 `SubscriptionGroupConfig` 默认值） |

实现要点：

- `server::BrokerConfig` 新增 `broker_is_slave` / `slave_read_enable` / `which_broker_when_consume_slowly` 三个字段，`main.rs` 从 CLI 解析后填入；
- `pull_suggest_broker_id(next_begin, max_offset, slave_read_enable, which_broker_when_consume_slowly)` 改为纯函数（无全局状态/环境读取）；
- SLAVE 写闸门与拉取闸门改读 `config` 字段；
- `validate()`（启动前）校验 `--broker-role` 取值。

**兼容性说明**：R615/R618 引入的 `MQ_*` 环境变量不再读取；如有脚本使用需改成 CLI 参数（本轮文档已更新）。

## 2. 测试调整（无新增用例，仍 213）

- `tests/slave_role.rs`：`start(dir, extra_args)` 改为传 CLI 参数；
  - `--broker-role slave` → SEND 11 / PULL 20 / suggest 0；
  - `--broker-role slave --slave-read-enable` → SEND 11 / PULL 19 / suggest 0；
  - 默认（主节点）→ SEND 0 / PULL 0（刚写入的消息可见）/ suggest 0。
- `tests/suggest_broker.rs`：`run_scenario(&["--slave-read-enable"], 1)` 与 `run_scenario(&[], 0)`，积压/追平断言保持不变。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 213 passed / 0 failed（测试迁移，无新增）
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `broker.conf` 文件 | 仍是 CLI 参数，未实现 RocketMQ 的 properties 配置文件加载 |
| sync-master 语义 | `--broker-role sync-master` 只影响角色判定（非 slave），主从同步刷盘策略仍由 `--flush-disk-type` 控制 |
| 动态修改 | 角色需重启生效（与 4.9.8 一致） |
| gRPC | 5.x 接口未套用 SLAVE 闸门 |

## 5. 下一步

- R620：实现 `--config-file`（RocketMQ properties 子集：brokerRole/slaveReadEnable/brokerId…）覆盖常用配置项；或对 4.9.8 对标清单做一次系统复核。

# R749 · 25/26 配置更新与读取联动

> 日期：2026-12-06
> 计划来源：管理码保真（R726 官方 MQAdmin 能改配置但 26 读不到）
> 结果：`UPDATE_BROKER_CONFIG(25)` 解析 body 中的 `key=value` 行并存入运行时覆盖表，`GET_BROKER_CONFIG(26)` 合并输出。测试 303 → 304。

---

## 1. 变更

- 新增 `BROKER_CONFIG_OVERRIDES: BTreeMap<String, String>`；
- 25：逐行解析 `key=value`（忽略空行/`#` 注释），写入覆盖表，remark `accepted and applied N runtime config value(s); on-disk config is unchanged`；
- 26：以 brokerName/brokerId/clusterName/brokerIP1/listenPort 为底，合并覆盖表后按 key 排序输出。

## 2. 测试（+1）

`admin_topics.rs::broker_config_update_is_visible_in_get`：
1. 25 发送 `enableDetailStat=true`、`flushDiskType=SYNC_FLUSH`（含注释行）→ SUCCESS 且 remark 含 `applied 2 runtime config`；
2. 26 → body 含两项与 `brokerName=broker-a`。

既有 `management_codes_added_by_r706_respond` 期望 remark 含 "accepted" —— 新 remark 保留该词。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 304 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 生效范围 | 仅 26 的返回视图；不改变 broker 实际运行参数 |
| 持久化 | 仅内存，重启丢失 |
| 注释/空行 | 忽略 |

## 4. 下一步

- R750：终审归档到 304 项，或把覆盖表接入 `/config` 管理端点。

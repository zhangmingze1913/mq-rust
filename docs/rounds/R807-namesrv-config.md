# R807 · NameServer 配置 `GET(318)` / `UPDATE(319)`

> 日期：2026-12-06
> 计划来源：namesrv 请求码覆盖复核（318/319 未实现）
> 结果：318 返回 namesrv 配置与运行时覆盖项，319 合并覆盖项。测试 326 → 327。

---

## 1. 实现

- `protocol`：`GET_NAMESRV_CONFIG = 318`、`UPDATE_NAMESRV_CONFIG = 319`；
- `NameServerConfig` 新增 `overrides: Arc<RwLock<BTreeMap<String,String>>>`（main 与测试构造同步）；
- `318`：返回 `{"config": {listenAddr, clusterName, brokerName, queues, brokerTtlMs, brokerEpoch, ...overrides}}`；
- `319`：解析 `{"config":{...}}`（或扁平对象），字符串原样、其它值转 JSON 文本，写入覆盖表；remark 报告条目数。

## 2. 测试（+1）

`cluster_route.rs::namesrv_config_get_and_update_round_trip`：
1. 319 写入 `traceOn=true`、`timerPrecisionMs=1000`；
2. 318 → `config.traceOn == "true"`、`config.timerPrecisionMs == "1000"`，且 `listenAddr` 存在。

修复过程中：318/319 分支原先返回 `Ok(Some(...))`，与 `handle_command` 的 `resp = ...` 约定不符，已改为赋值；两处 `NameServerConfig` 构造补 `overrides`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 327 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 覆盖项生命周期 | 进程内，不落盘 |
| 生效范围 | 当前仅回显；不改变监听/路由行为 |
| 数值 | 统一按字符串保存 |

## 4. 下一步

- R808：终审归档到 327 项；或继续收尾。

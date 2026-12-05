# R752 · Broker KV 持久化（重启保留）

> 日期：2026-12-06
> 计划来源：[R724](../rounds/R724-broker-kv.md) 的边界（KV 仅内存，重启丢失）
> 结果：`PUT_KV_CONFIG`/`DELETE_KV_CONFIG` 变更写入 `<store root>/broker-kv.json`，启动时恢复。测试 304 → 305。

---

## 1. 变更

- `server.rs`：
  - `pub fn load_broker_kv(root)`：读取 `broker-kv.json`（`[(namespace, key, value)]`）填充表，解析失败仅告警；
  - `save_broker_kv(root)`：PUT/DELETE 后写回；
- `main.rs`：启动时 `load_broker_kv(config.store.root())`。

## 2. 测试（+1）

`kv_persist.rs::kv_config_survives_restart`：
1. 启动 broker，PUT `persist-ns/persist-key=persist-value`；
2. 停止 broker，断言 `broker-kv.json` 存在；
3. 用同一 store 重启；
4. GET 返回 `persist-value`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 305 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 文件位置 | `<store root>/broker-kv.json` |
| 写时机 | 每次 PUT/DELETE 全量写 |
| 损坏 | 解析失败保留空表并告警 |

## 4. 下一步

- R753：终审归档到 305 项；或继续管理码保真（28 线程池指标）。

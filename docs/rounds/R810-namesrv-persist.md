# R810 · namesrv 配置覆盖持久化

> 日期：2026-12-06
> 计划来源：R807 的"覆盖项仅进程内"边界
> 结果：318/319 的覆盖项写入 `namesrv-overrides.json` 并在启动时恢复。测试 327 → 328。

---

## 1. 实现

- `overrides_path()`：优先 `route_file` 所在目录，其次 `controller_file` 所在目录，文件名 `namesrv-overrides.json`；
- `run()` 启动时读取该文件并合并到 `overrides`；
- `319 UPDATE_NAMESRV_CONFIG` 写入覆盖表后同步落盘（JSON `BTreeMap<String,String>`）。

## 2. 测试（+1）

`cluster_route.rs::namesrv_config_overrides_survive_restart`：
1. 首次启动，319 写入 `persistedFlag=kept`，停止；
2. 同目录重启；
3. 318 → `config.persistedFlag == "kept"`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 328 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 落盘位置 | route_file/controller_file 同目录 |
| 损坏文件 | 忽略，保持空覆盖 |
| 生效范围 | 仍仅回显（不改变监听/路由行为） |

## 4. 下一步

- R811：终审归档到 328 项；或收尾。

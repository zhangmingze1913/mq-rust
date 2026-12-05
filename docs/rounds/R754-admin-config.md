# R754 · 运维端点 `/config`（运行时覆盖可见）

> 日期：2026-12-06
> 计划来源：[R749](../rounds/R749-config-overrides.md)（覆盖表只经 26 可见，运维侧缺少查询入口）
> 结果：admin HTTP 新增 `/config`，返回 store 根路径与 25 接受的运行时覆盖。测试 305 → 306。

---

## 1. 实现

- `server.rs`：`pub fn broker_config_overrides_snapshot() -> BTreeMap<String,String>`；
- `admin.rs`：`GET /config` → `{"storeRoot": "...", "overrides": {...}}`（复用现有 JSON 响应通道）。

## 2. 测试（+1）

`admin_config_endpoint.rs::admin_config_exposes_runtime_overrides`：
1. 启动 broker（remoting + admin 端口）；
2. 经 25 发送 `enableDetailStat=true`；
3. HTTP `GET /config` → 200，JSON 中 `overrides.enableDetailStat == "true"`，`storeRoot` 非空。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 306 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 只读 | `/config` 不提供写入，写入仍走 25 |
| 内容 | 仅运行时覆盖 + store 根路径，不含全部启动参数 |
| 鉴权 | 与其它 admin 端点一致（未额外加 ACL） |

## 4. 下一步

- R755：终审归档到 306 项；或补充 28 的线程池指标。

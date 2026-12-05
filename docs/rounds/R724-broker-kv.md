# R724 · Broker KV 配置：100/101/102/219 真实实现

> 日期：2026-12-06
> 计划来源：管理码覆盖审计（100 段配置命令）
> 结果：`PUT_KV_CONFIG(100)`/`GET_KV_CONFIG(101)`/`DELETE_KV_CONFIG(102)` 与 `GET_KVLIST_BY_NAMESPACE(219)` 从占位空表变为真实的内存 KV（按 namespace 隔离）。测试 292 → 293。

---

## 1. 实现

- 全局 `BROKER_KV: HashMap<(namespace, key), value>`；
- 100 PUT：`namespace/key/value` → 写入，缺参 `SYSTEM_ERROR`；加入 admin 门禁（数组 16）；
- 101 GET：返回 `{namespace, key, value}`；不存在 → `SYSTEM_ERROR`；
- 102 DELETE：删除，不存在 → `SYSTEM_ERROR`；加入 admin 门禁；
- 219 LIST：返回该 namespace 的 `{key: value}`。

## 2. 测试（+1）

`admin_topics.rs::broker_kv_roundtrip`：
1. PUT `kv-ns/kv-key=kv-value` → SUCCESS；
2. GET → value 一致；
3. 219 → 列表包含 `kv-key`；
4. DELETE → SUCCESS；
5. 再次 GET → `SYSTEM_ERROR`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 293 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 持久化 | 仅内存，重启丢失（与 broker 运行期 KV 一致） |
| 权限 | PUT/DELETE 需 admin 账号 |
| 命名空间 | 按 namespace 隔离 |

## 4. 下一步

- R725：更新终审与发行说明到 293 项，或继续 100 段其余配置命令。

# R739 · lazy `/index/query` 端到端验证（R717 脚本升级）

> 日期：2026-12-06
> 计划来源：[R738](../rounds/R738-lazy-index-scan.md)（按需扫描的端到端确认）
> 结果：`scripts/sdk-smoke-lazy.sh` 的 phase 3 从"记录可能为空的索引查询"改为**断言非空**；实测 lazy 重启后 `/index/query` 返回 6 条（重启前 3 + 重启后 3）。Rust 测试保持 300。

---

## 1. 脚本变更

phase 3 现在：

1. 请求 `/health`；
2. 请求 `/index/query?topic=${TOPIC}&limit=10`；
3. 断言响应含 `"count":[1-9]`，否则 `LAZY_SDK_INDEX_EMPTY` 并退出 1；
4. 输出 `LAZY_SDK_SMOKE_OK`。

## 2. 实测（退出码 0）

```text
== phase 1: normal broker
SDK4_SMOKE_OK
== phase 2: lazy restart
SDK4_SMOKE_OK
== phase 3: broker health and lazy index query
{"count":6,...6 messages across queue 0 and 1...}
LAZY_SDK_SMOKE_OK
```

返回的 6 条来自 queue 0（4 条）与 queue 1（2 条），包含重启前写入的 3 条与重启后写入的 3 条，证明 lazy 按需扫描同时覆盖旧数据与新数据。

## 3. 意义

- R717 记录"lazy 下 `/index/query` 为空"的限制已被 R738 修复，并由本脚本持续回归；
- lazy 启动不再需要为管理查询付出全量索引加载成本。

## 4. 下一步

- R740：终审归档到 300 项并更新 R717/R738 交叉引用，或继续剩余差距项。

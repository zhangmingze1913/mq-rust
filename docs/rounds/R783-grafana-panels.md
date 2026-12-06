# R783 · Grafana 面板补齐（KV/ACL 指标）

> 日期：2026-12-06
> 计划来源：[R781/R782](../rounds/R782-acl-denied-metric.md) 新增指标但仪表盘未展示
> 结果：`deploy/grafana/dashboards/mq-rust.json` 从 5 个面板增至 8 个：KV Entries、ACL Accounts、ACL Denied/s。测试保持 317。

---

## 1. 变更

| 面板 | 表达式 |
|---|---|
| KV Entries | `mq_broker_kv_entries` |
| ACL Accounts | `mq_broker_acl_accounts` |
| ACL Denied / s | `rate(mq_broker_acl_denied_total[1m])` |

- 使用既有面板模板（timeseries / prometheus / refId A），id 6–8，纵向排列；
- JSON 通过 `json.load`/`json.dumps` 读写，保证合法。

## 2. 验证

```text
JSON 解析 → 8 个面板（1–8），标题无重复
docs consistency → OK (tests=317, round=R783)
cargo test --workspace → 317 passed / 0 failed（未变）
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 数据源 | 依赖 `prometheus` uid（与原面板一致） |
| 刷新 | 指标按 5s 统计循环刷新 |

## 4. 下一步

- R784：终审归档到 317 项；或继续可观测性/边界。

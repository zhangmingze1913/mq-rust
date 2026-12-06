# R782 · 指标补充：ACL 拒绝计数

> 日期：2026-12-06
> 计划来源：[R781](../rounds/R781-metrics-gauges.md) 后的可观测性延伸
> 结果：`/metrics` 新增 `mq_broker_acl_denied_total`，在签名失败、admin 不足、topic/group 权限拒绝处累加。测试 316 → 317。

---

## 1. 实现

- `metrics.rs`：`acl_denied_total: AtomicU64`，渲染为 counter；
- `server.rs`：在 6 处 ACL 拒绝分支累加：
  - 无效 AccessKey/Signature（两处策略校验）；
  - admin 权限不足；
  - topic 权限拒绝；
  - group 权限拒绝；
  - access key 缺失/不允许。
  （路由只读拒绝不计入 ACL 指标。）

## 2. 测试（+1）

`acl_denied_metric.rs::acl_denied_requests_are_counted`：
1. 以 `plain_acl.yml` 启动 broker；
2. 发送未签名 46 → `NO_PERMISSION`；
3. 抓取 `/metrics` → `mq_broker_acl_denied_total 1`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 317 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 计数范围 | 仅 ACL 拒绝（不含只读路由拒绝） |
| 类型 | counter，进程生命周期 |

## 4. 下一步

- R783：终审归档到 317 项；或继续可观测性/边界。

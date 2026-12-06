# R785 · 220 按时间戳重置 + 测试启动竞态根因修复

> 日期：2026-12-06
> 计划来源：4.9.8 `resetOffsetByTime` 语义；以及 R773/R774 未消除的测试偶发
> 结果：220 支持 `timestamp`；定位并修复测试辅助的**根因**（失败重试时 `Drop` 删除了目录）。测试 317 → 318。

---

## 1. 功能：220 支持时间戳

- 参数优先级：`resetOffset`/`commitOffset`（显式位点）→ `timestamp`（按时间解析）→ 0；
- `timestamp` 使用 `store.offset_by_timestamp(topic, queue, ts)`，逐队列解析；
- remark 区分三种来源。

测试（+1）：`admin_topics.rs::reset_offset_by_timestamp`：2 条消息后用 `timestamp=i64::MAX` 重置 → `GET_ALL_CONSUMER_OFFSET(43)` 为 2。

## 2. 根因修复：Broker::drop 删除目录

R773/R774 的"存活窗口 + 探测"只是缓解；本轮抓到 broker 日志：

```text
Error: Custom { kind: InvalidInput, error: "No such file or directory (os error 2)" }
```

原因：`acl_admin` 等测试的 `start()` 在失败后重试同一目录，但失败的 `Broker` 被 `Drop` 时**删除了整个目录**，下一次重试时 `plain_acl.yml` 已不存在，broker 启动即退出。

修复：

1. `acl_admin`：`Drop` 只 kill/wait，不删目录（测试末尾显式清理）；移除不再使用的 `dir` 字段；
2. `admin_topics`：加入 Remoting 探测（broker 必须应答才返回），保留存活检查；
3. `consumer_running_proxy`：补上重试循环 + `create_dir_all`，`Drop` 同样不再删目录。

验证：

```text
cargo test -p mq-broker --tests 连续 15 轮（acl_admin 修复后）→ 全部通过
admin_topics 探测后连续 8 轮 → 全部通过
cargo test --workspace → 318 passed / 0 failed
cargo fmt --check → 通过；clippy -D warnings → 0 警告
```

## 3. 说明

- R773/R774 的窗口/探测保留为额外保险；
- 其余测试辅助若仍以 `Drop` 删目录，重试路径同样脆弱；后续可统一为"测试末尾显式清理"。

## 4. 下一步

- R786：统一其余辅助的清理方式，或终审归档到 318 项。

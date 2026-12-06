# R774 · 启动探测：broker 必须真实应答才交给测试

> 日期：2026-12-06
> 计划来源：[R773](../rounds/R773-acl-flake.md) 遗留（存活窗口不足以消除 acl_admin 偶发）
> 结果：`acl_admin::start` 在 connect 后追加一次 Remoting 探测（46，任意响应都算通过），确认 broker 真实应答才返回；`cargo test -p mq-broker --tests` 连续 10 轮全绿。测试保持 315。

---

## 1. 定位补充

R773 的 50ms 存活窗口仍偶发：带日志捕获循环 9 轮后复现一次，失败点从 `write_all` 变为随后的 `connect: Connection refused`——broker 已退出。日志止于启动信息 + `namesrv registration failed`（本为 warn，不会退出）。说明存在更深层的启动期竞态（端口/进程生命周期），而非 52 处理逻辑。

## 2. 缓解（本轮）

**a) 存活窗口推广**：把 R773 的 50ms + 存活检查复制到 12 个使用重试循环的测试辅助（admin_topics、config_file、controller_admin、grpc_messaging、invalid_queue、lazy_broker、notify_consumer_ids、rebalance_lock、retry_backoff、slave_role、trace_admin、trace_topic）。

**b) acl_admin 增加真实探测**：

`acl_admin::start`：

1. connect 成功后等待 50ms；
2. 子进程仍存活；
3. **新增** `probe(port)`：发起 46 请求并读取任意响应（ACL 下未签名会被拒绝，但"有响应"即证明 broker 在工作）；
4. 三项都满足才返回，否则 kill 并换端口重试。

## 3. 验证

```text
cargo test -q -p mq-broker --tests 连续 10 轮：全部通过（之前约 1/9 失败）
cargo test --workspace → 315 passed / 0 failed
cargo fmt --check → 通过；clippy -D warnings → 0 警告
```

## 4. 边界

| 项 | 说明 |
|---|---|
| 覆盖范围 | 仅 acl_admin（目前唯一复现点） |
| 探测语义 | 任意响应即通过，不校验业务码 |
| 其他测试 | 仍依赖 connect + 存活窗口 |

## 5. 下一步

- R775：把探测推广到其余 spawn broker 的测试辅助；或继续管理码。

# R922 · SEND 响应后处理提取（docs/44 第二步）

> 日期：2026-12-08
> 目标项：1）继续执行建议、6）结构重组
> 结果：把 SEND 的指标/trace/audit 与响应构造提取为 `finish_send`，单条路径行为不变；批量合并分支只剩"收集帧 + append_batch + 逐条 finish_send"。

---

## 1. 改动（`server.rs`）

```text
before: handler 内联 指标/trace/audit/tc/慢日志/响应（约 120 行）
after : async fn finish_send(
            config, saved, opaque, body_len, is_transaction,
            append_elapsed_ms, send_started, parse_us, append_us,
        ) -> Result<RemotingCommand>
```

- 提取范围：`post_started` 之后的全部后处理，直到响应 `SendMessageResponse` 构造与 `observe_send_latency`；
- handler 保留 `append_us`/`append_elapsed_ms` 计算与 `observe_send_phase("append")`；
- 语义不变：同样的指标、trace、DLQ 记录、事务审计、flush 超时响应码。

## 2. 目的

批量分支可对每条 `saved` 复用 `finish_send`，避免复制 120 行后处理逻辑（当前最大风险点）。

## 3. 过程问题

提取脚本经历三次迭代：

1. 首次把 `append_us` 计算也带走，导致 `append_started` 未定义；
2. 第二次替换占位符后残留一行 `Ok(Some(resp))`；
3. `Result` 被解析为 `std::result::Result`（需要 `mq_common::Result`），且 `resp` 需要包装为 `Ok(resp)`；最后一次替换误伤另一处 `resp`（`pull_response`），已逐一修正。

最终：fmt/clippy/339 项测试全部通过。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0（修复 needless_borrow）
cargo test --workspace → 339 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS，QUICK_EXIT=0 / TOTAL=339
```

## 5. 下一步

- R923：实现 `MQ_SEND_COALESCE` 开关下的连接级批量分支：
  1. 循环内最多收集 32 个已缓冲 SEND（非 oneway、无事务/延时、ACL 未启用）；
  2. `parse_send_message` × N → `store.append_batch`；
  3. 逐条 `finish_send` 回包；
  4. release A/B；收益 <5% 则回退并记录。

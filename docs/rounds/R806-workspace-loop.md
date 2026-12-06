# R806 · 全工作区测试稳定性：连续 3 轮 326 项全绿

> 日期：2026-12-06
> 计划来源：R805 后的稳定性验证（跨 crate 而不只是 broker）
> 结果：`cargo test --workspace` 连续 3 轮全部通过，每轮 326 项。

---

## 1. 结果

```text
WS_LOOP 1 ok passed=326
WS_LOOP 2 ok passed=326
WS_LOOP 3 ok passed=326
WS_LOOP_FAILS=0
```

## 2. 覆盖

- 全部 workspace crate（mq-broker / mq-client / mq-common / mq-namesrv /
  mq-observability / mq-protocol / mq-raft / mq-store / mq-tc / mq-txn）；
- R791–R805 的请求码与代理改动（13/201/211/212/213/316/327、perm 持久化）。

## 3. 结论

- per-topic perm 校验与 `topic_perms.json` 恢复在重复运行下稳定；
- 211/213 的 consumer 代理链路在重复运行下稳定；
- 无新增偶发。

## 4. 下一步

- R807：终审归档到 326 项，或 318/319 namesrv 配置评估。

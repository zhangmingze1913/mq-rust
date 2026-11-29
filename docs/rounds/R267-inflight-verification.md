# R267 · In-flight 上限压测验证

> 日期：2026-11-29  
> 结果：默认不限制 112,640/512；`MQ_MAX_INFLIGHT_SENDS=4` 时 133,120/2,560、p99 1.04s，过载快速失败、无长尾挂起。

---

## 1. 默认（未设置）

```text
smoke: RESULT received=15 asyncOk=5 send=true
2P/4C 60s: sent=112,640 failed=512 p50=241ms p99=1.18s
```

## 2. 限制 4（4P/4C 60s）

```text
sent=133,120 failed=2,560 p50=355ms p99=1.04s
```

- 超过并发的请求收到 SYSTEM_BUSY；
- 失败为快速失败，无 3s 超时/挂起；
- p99 保持约 1s。

## 3. 结论

- 开关默认关闭，不改变现有行为；
- 开启后可把过载从"长尾超时"转为"快速 busy"；
- 客户端需对 SYSTEM_BUSY 重试；
- 需要独占环境进一步确定合适上限。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```

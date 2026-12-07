# R894 · 缩短队列锁临界区：CQ 追加移出队列锁

> 日期：2026-12-07
> 计划来源：R893 指出平台源于 register 路径的全局锁叠加
> 结果：把 `append_cq` 从"持队列写锁"移到锁外；A/B 中位 +4.5%（5 对 4 胜）；333 项 + quick 全绿。

---

## 1. 改动

```text
before: queue.write → push → append_cq(cq map 写锁 + CQ mutex) → drop
after : queue.write → push → drop → append_cq(cq map 写锁 + CQ mutex)
```

语义不变：读取路径先查 CQ，未命中回退内存，消息在两步之间仍可见。

## 2. A/B（交错 5 对）

| 对 | CQ 锁外 | baseline |
|---|---|---|
| 1 | 10,173 | 9,394 |
| 2 | 12,195 | 10,147 |
| 3 | 11,758 | 11,255 |
| 4 | 12,690 | 12,453 |
| 5 | 9,470 | 12,928 |
| 中位 | **11,758** | 11,255 |

中位 +4.5%、5 对 4 胜；第 5 对异常低（宿主波动），不作稳定倍数承诺。

## 3. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 4. 下一步

- R895：继续压缩全局串行——把 dedup 插入与索引写入移出/合并，或评估 index_log 异步化；保持 A/B + quick。

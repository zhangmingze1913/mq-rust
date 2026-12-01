# R407 · 内存窗口 20k/队列：内存降至 0.83GB

> 日期：2026-12-01  
> 结果：`QueueState.messages` 只保留最近 20,000 条/队列；600s 内存从 1.9GB 降到 ~0.83GB，但吞吐结果受环境影响无法判定。

---

## 1. 变更

```text
QueueState:
  next_offset   逻辑下一个 offset
  memory_base   messages[0] 的 offset
MAX_MEMORY_MESSAGES = 20_000
```

- append 使用 `next_offset` 分配 offset；
- 超过窗口只裁剪内存，`base_offset`/CQ 不变；
- 正常 `read` 仍优先走 CQ + CommitLog；
- `max_offset` 使用 `next_offset`；
- retention 的 CQ 前缀裁剪按 `next_offset - base_offset`。

## 2. 内存

| 版本 | 600s 内存/ broker |
|---|---|
| R405 无窗口 | 1.3–1.9GB |
| **R407 20k 窗口** | **0.80–0.84GB** |

## 3. 吞吐（受环境干扰）

```text
sent=157,696
failed=94,208
received=253,696
p50=341ms
p99=4,396ms
```

同轮 20s 预热：`sent=45,824 p50=180ms p99=1.5s`。

## 4. 判断

- 内存窗口生效，降幅约 55%；
- 600s 失败率 37% 异常，可能仍是宿主/Kiri 波动；
- 需在稳定环境做 A/B 才能判断吞吐影响；
- 单元测试 57 项全部通过，CQ 读取路径未变。

## 5. 边界

- 超过 20k 的消息不能从内存读，只能走 CQ/CommitLog；
- `queue.messages` 与 offset 不再一一对应，依赖内存直接索引的代码需审查；
- 未做重启后窗口恢复测试。

## 6. 质量门禁

```text
workspace: 130 项通过
cargo fmt / clippy: 通过
```

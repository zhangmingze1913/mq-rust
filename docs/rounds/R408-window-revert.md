# R408 · 内存窗口 A/B：发送失败 9.4 万，已回退

> 日期：2026-12-01  
> 结果：20k 内存窗口在稳定环境下 600s 仍只有 173,568 成功、94,464 失败（37%），已回退 R407。

---

## 1. 结果

两次稳定复测：

```text
sent=157,696 failed=94,208 p50=341ms p99=4,396ms
sent=173,568 failed=94,464 p50=113ms p99=3,033ms
```

失败数稳定在 ~92–93 个 batch（×1024），远端 send 超时。

## 2. 对照

| 版本 | 600s sent | failed | p50 |
|---|---|---|---|
| R401 无窗口 | 1,140,224 | 35,328 | 100ms |
| R407 20k 窗口 | 157–173k | 94k | 113–341ms |

## 3. 判断

- 内存确实从 1.9GB 降到 0.83GB；
- 但发送路径出现稳定 37% 失败，CQ/最大 offset 与内存窗口的耦合未被完全处理；
- 批量裁剪（2k）也没有消除；
- 继续调试风险高于收益，回退到无窗口版本。

## 4. 回退

```text
QueueState 删除 next_offset/memory_base
append 恢复 base_offset + messages.len
max_offset / read / retention 恢复原逻辑
```

## 5. 验证

```text
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 6. 后续

- 若再做，应改为 VecDeque + 独立 offset 计数，并同步改造所有依赖 messages 的路径；
- 优先保证发送正确性，再谈内存。

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

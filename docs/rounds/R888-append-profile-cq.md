# R888 · 性能分析 + CQ 热路径重构（append 分项剖析）

> 日期：2026-12-07
> 计划来源：新目标"结合测试与对标结果做代码优化、性能分析、二次重构"
> 结果：临时埋点拆出 append 五段耗时；`append_cq` 去掉每条消息的重复克隆与缓存命中时的路径构造；交错 A/B 中位 **+11.7%**（5 对 4 胜，波动大）。

---

## 1. 分项剖析（临时埋点，25,000 条异步）

| 子阶段 | 每条 µs |
|---|---|
| register（topic 查找 + 队列锁 + push） | 5.7 |
| CQ append（map 锁 + 键克隆 + 路径 + 段写） | 17.2 |
| dedup + msg/physical 索引 | 17.5 |
| index 文件 + index log | 10.8 |
| 合计（不含 commitlog 编码/写） | 51.2 |

## 2. 重构

- `append_cq`：每条只构造一次 `(topic, queue)` 键；CQ 句柄已缓存时不再计算路径；
- `cq_path`：无特殊字符的 topic 使用 `Cow::Borrowed`，省一次 String 分配；
- 语义不变；临时埋点已移除。

## 3. A/B（交错 5 对）

| 对 | optimized | original |
|---|---|---|
| 1 | 12,107 | 11,635 |
| 2 | 11,507 | 10,747 |
| 3 | 11,813 | 9,443 |
| 4 | 10,438 | 8,795 |
| 5 | 9,681 | 10,299 |
| 中位 | **11,507** | 10,299 |

中位 +11.7%，5 对 4 胜；宿主下行漂移明显，**不宣称稳定倍数**。

## 4. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
```

## 5. 回归验证（quick）\n\n```text\nQUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333\nACCEPTANCE gate=PASS / sdk4=PASS / sdk5=PASS / sdk_lazy=PASS / admin_smoke=PASS\n```\n\n## 6. 下一步

- R889：继续按剖析数据优化 dedup/索引热路径（17.5µs/条）或 index log（10.8µs/条），每步保持 A/B + 回归。

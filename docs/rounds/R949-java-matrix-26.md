# R949 · Java 矩阵扩展：SQL92、广播、DLQ、位点恢复全部通过

> 日期：2026-12-09
> 目标：用官方 Java 客户端继续扩展功能覆盖
> 结果：新增 4 个语义场景，矩阵 **26/26 全绿**，未发现新的 mq-rust 缺陷。

---

## 1. 新增场景

| 场景 | 实现 | 结果 |
|---|---|---|
| sql92_filter | `MessageSelector.bySql("region = 'east'")`；发送 east/west 各 1 条 | PASS（只收到 east） |
| broadcast_consume | 两个 BROADCASTING 消费者（不同 instanceName）同组 | PASS（两者都收到） |
| dlq_after_max_reconsume | `setMaxReconsumeTimes(0)` + `RECONSUME_LATER`，读取 `%DLQ%matrix-dlq-group` | PASS（DLQ 有 1 条） |
| offset_resume | 消费者消费 3 条后停止，同组新消费者不应回放 | PASS（未重复消费） |

## 2. 说明

- 本轮未改动 Rust 代码：4 个场景直接通过，说明现有实现（SQL92 过滤、广播模型、
  重试/DLQ、offset 持久化）与官方客户端行为一致；
- DLQ 场景耗时约 9s（默认重试延迟），矩阵总时长仍可控；
- 测试工具保持 `MATRIX ... PASS/FAIL` 输出，便于后续 CI 化。

## 3. 验证

```text
java-matrix → MATRIX_SUMMARY passed=26 failed=0
docs consistency → OK (tests=345, round=R949)
代码未改动（R948 全绿：fmt/clippy/345 tests/quick）
```

## 4. 后续（docs/51 §7）

R950 request-reply（324/325/326）与 5.x gRPC 场景；R951 release 性能复核；R952 文档收尾。

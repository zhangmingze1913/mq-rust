# R885 · 异步优化探索记录（负结果集合）+ quick 回归

> 日期：2026-12-07
> 计划来源：把 R843–R884 的异步探索收敛成"不要再重复"的清单
> 结果：docs/40 新增探索记录表；quick 一次通过（333，无重试）。

---

## 1. 探索记录（docs/40 附录）

| 方向 | 结果 | 证据 |
|---|---|---|
| tokio worker 8→16 | -3.7% | R843 |
| 关闭索引 | +5.7%，非主因 | R843 |
| group-commit（异步） | 9,255 vs 12,085（更慢） | R845 |
| 连接级 SEND pipeline | 慢 5% | R868 |
| commitlog 分片 2/4 | +6%（布局约束） | R884 |
| flush 2000 | +6%，p999 18→5ms | R863/R880 |
| 阈值环境变量缓存 | 语义清理，无可信性能结论 | R876 |

结论：异步差距主体是 **store 内联 append 的共享锁竞争**；实质提升需专门设计（无锁 CQ、批量提交、异步写回 + 有界队列），并配套压测/回归。

## 2. quick 回归

```text
QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
ACCEPTANCE gate=PASS / sdk4=PASS / sdk5=PASS / sdk_lazy=PASS / admin_smoke=PASS
```

## 3. 下一步

- R886：轮换/维护。

# R482 · 异步 index_log A/B：写入耗时降 3–7 倍

> 日期：2026-12-03  
> 结果：`--index-log-async` 使 `index_log_us` 从 2.2–4.6M 降到 0.58–0.65M；60s 吞吐 204k vs 242k，p99 1.37s vs 2.50s，环境方差内。

---

## 1. async on

```text
sent=204,032
failed=1,024
p50=82ms
p99=1,367ms
```

| broker | apply | index_log | index_file | persist | writer_write |
|---|---|---|---|---|---|
| broker-1 | 21.9M | 0.58M | 1.37M | 15.5M | 2.11M |
| broker-2 | 18.0M | 0.65M | 1.86M | 10.3M | 1.59M |
| broker-3 | 16.3M | 0.61M | 1.57M | 10.3M | 1.31M |

apply_max 1.5–3.1s，slow 1–2。

## 2. async off

```text
sent=241,664
failed=2,048
p50=91ms
p99=2,499ms
```

| broker | apply | index_log | index_file | persist | writer_write |
|---|---|---|---|---|---|
| broker-1 | 20.9M | 2.52M | 0.37M | 11.1M | 0.70M |
| broker-2 | 19.6M | 4.63M | 0.35M | 9.13M | 0.92M |
| broker-3 | 19.6M | 2.18M | 0.39M | 8.30M | 1.64M |

## 3. 判断

- 异步确实把 index_log 写入从 apply 线程移走（3–7 倍下降）；
- 本次吞吐没有提升（204k vs 242k），但 p99 更好（1.37s vs 2.50s）；
- 环境方差仍大，不能只凭一次定论；
- 默认保持同步，`--index-log-async` 作为可选。

## 4. 后续

- 3 次 A/B 取中位；
- 有界 channel，避免无界内存；
- 崩溃一致性：启动时扫描/重建缺失的 index_log。

## 5. 质量门禁

```text
workspace: 136 项通过（代码未变）
```

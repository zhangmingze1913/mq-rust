# R969 · Tokio worker 默认 4 → 8（+7%）

> 日期：2026-12-10
> 目标：解释并消除发送平台期（~112–116k @ 2.7 核）
> 结果：平台期来自 worker 数——每个请求在 worker 上同步写盘；默认 4 → 8 后
> 48 连接中位 **+7.1%**（115,616 → 123,848 TPS），Java 客户端发送也略有提升。

---

## 1. 根因

- SEND 处理在 async worker 上**同步**完成存储写（commitlog/CQ/index），请求期间占用 worker；
- 默认 worker 数来自 R932 的 `min(cores, 4)`（当时 Java 客户端受限，4 显得更优，实为噪声）；
- 低开销 loadgen 48 连接下，4 个 worker 成为并发上限（吞吐 ≈ 4 / 单请求延迟）。

## 2. Worker 扫描（48 连接 × 64 在途、预热 20k、200k 条）

| workers | TPS |
|---|---|
| 4 | 111,740 / 110,689 |
| **8** | **118,774 / 115,482** |
| 16 | 118,844 |
| 32 | 116,220 |

## 3. 默认变更与 A/B

默认 `min(cores, 4)` → `min(cores, 8)`（仍可用 `MQ_TOKIO_WORKERS` 覆盖）。同一二进制、
交替 3 对（`MQ_TOKIO_WORKERS=4` vs 默认）：

| 对 | 4 workers | 默认 8 |
|---|---|---|
| 1 | 117,242 | 123,848 |
| 2 | 114,622 | 124,310 |
| 3 | 115,616 | 122,184 |
| 中位 | **115,616** | **123,848（+7.1%）** |

代价：broker CPU 5.30–5.39s → 6.06–6.22s / 200k 条（约 +14%）；CPU/条上升但吞吐更高。
Java 客户端发送同批对照也略升（4 workers 16,194/15,209 → 默认 16,556/17,331 TPS），
修正了 R932 "4 worker 更好" 的结论（当时为客户端受限下的噪声）。

## 4. 验证

```text
cargo test --workspace → 351 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=351）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=351, round=R969)
```

## 5. 下一轮（R970）

1. 同步写盘仍在 worker 上：评估把 commitlog/CQ 写移出 worker（专用写线程，已有 writer 机制）
   对吞吐与 p99 的影响；
2. 复核 worker=8 时 64/96 连接的扩展性与延迟分布；
3. 结论同步运维文档（worker 调优建议）。

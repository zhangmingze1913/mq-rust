# R960 · append 相位拆解与吞吐上限定位

> 日期：2026-12-09
> 目标：定位 append 47–106µs 的构成，寻找可落地优化
> 结果：新增 writer/append 相位计数（`/raft/state` 可见）；确认单机 writer 线程未启用、register≈27µs、
> 吞吐上限约 17k 更像客户端在途窗口限制；SEND 合并试验因分片分组问题回退。

---

## 1. 新增观测

`/raft/state` 新增字段（本轮提交）：

```text
writer_batch_calls / writer_batch_jobs   提交写线程的批次/合并 job 数
append_writer_us                         单条 SEND 等待 writer 的时间
append_register_us                       单条 SEND 的 register（CQ/index/去重）时间
```

## 2. 关键发现

| 观测 | 数值 | 含义 |
|---|---|---|
| `writer_batch_calls/jobs` | 0 / 0 | 单机默认 `writer=None`，SEND 直接写 commitlog（此前"direct-write"候选是空操作，A/B 差异是噪声） |
| `append_writer_us` | 0 | 同上 |
| `append_register_us` | 27.1µs/条（624,269µs / 23,000） | register 占 append 相位一半以上 |
| `--no-index-file --no-index-log` 时 register | 7.8µs/条 | index log + index file 约 19µs/条 |
| 同期 TPS | 17,212（默认） vs 16,556（无 index） | 去掉 index 工作吞吐不变 → 客户端在途窗口是上限，不是服务端 CPU |
| 同步 p99 A/B（`--index-log-async`） | 1,092µs → 1,186µs（中位） | 异步 index log 反而更差，不启用 |

## 3. SEND 合并试验（未提交）

在 store 上方加 `MQ_SEND_BATCH_WINDOW_US` 合并窗口，把并发 SEND 聚成 `append_batch`。
第一版失败：批次跨 commitlog 分片时 `append_batch` 只写首个分片，导致 30–65% 发送失败；
按分片分组后修正方案可行，但窗口（200µs）在低并发下显著增加延迟，收益依赖客户端在途深度。
本轮不提交该改动，保留在 R961 评估（先量化在途深度再决定窗口与分片分组）。

## 4. 下一轮（R961）

1. 在 `tools/mq-bench` 暴露每连接在途深度 / 完成速率，确认 17k 是否为客户端瓶颈；
2. 若在途深度足够，落地"按分片分组的 SEND 合并"并 A/B（目标 >10%、p99 不退化）；
3. 否则转向降低 register 延迟（index log 批量、index file put_many 合并）并测 p99；
4. 结论同步 docs/42 与版本说明。

## 5. 验证

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
docs consistency → OK (tests=350, round=R960)
```

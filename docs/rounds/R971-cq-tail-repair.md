# R971 · CQ 修复改为尾部追加（启动再降 22%）

> 日期：2026-12-10
> 目标：继续启动/恢复专项（R970 后 `cq-repaired` 仍是最大相位）
> 结果：不干净关闭后 CQ 只缺尾部少量条目，修复由"整队列 truncate+重编码"改为
> **只追加缺失尾部**：CQ 相位 −40%，总启动 1.50s → **1.17s（−22%）**，累计较串行基线 −31%。

---

## 1. 根因

- 压测/异常关闭（SIGTERM/SIGKILL）后，每个队列的 CQ 比内存队列少 15–20 条（日志可见
  `repair consume queue cq_entries=52480 messages=52500`）；
- 旧逻辑一旦发现长度不等就 `truncate()` 并**重写整个队列**，且每条消息都要
  `msg.encode()` 计算长度 → 210k 条 × 4 队列的重复编码，约 670ms；
- CQ 是 append-only 且与队列同序，因此较短时缺失的一定是**尾部**。

## 2. 实现

`repair_cq`：

- `cq_entries < queue_len`：只对 `messages[cq_entries..]` 追加 CQ 记录（日志标 `repair consume queue tail`）；
- `cq_entries > queue_len`：保守路径，truncate + 全量重写（保留原语义）；
- 长度相等：直接跳过（并去掉为比较长度而做的整队列 clone）。

## 3. 同批 A/B（200k 条 + 10k 预热、8 分片、`MQ_PROFILE_OPEN=1`）

| 指标 | 串行分片 + 旧修复（base） | 尾追加修复（cand） |
|---|---|---|
| ready | 1,528 / 1,470 ms | **1,153 / 1,186 ms（−22%）** |
| `cq-repaired` 相位 | 671 / 669 ms | **403 / 422 ms（−40%）** |
| 恢复后 RSS | 389 MB | **373–377 MB** |

累计对比：R970 前（串行恢复 + 旧修复）1,695ms → 现在 ~1.17s，**−31%**。

## 4. 正确性

```text
cargo test --workspace → 351 passed（store 45 项，含恢复/CQ 路径）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=351）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=351, round=R971)
```

## 5. 下一轮（R972）

1. 启动剩余热点：`append_restored`（约 250ms，210k 条）与 `compact_metadata`
   （每次启动重写 index_log、仍用 serde_json）→ 并行/二进制编码/按需跳过；
2. 宿主稳定时复测 group-commit / spawn_blocking 写盘 offload 与 p99；
3. 之后进入第二步：业务场景全覆盖测试与全链路复核。

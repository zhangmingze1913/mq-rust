# R972 · 启动跳过冗余 index-log 重写（启动累计 −38%）

> 日期：2026-12-10
> 目标：继续启动专项——`store-constructed`/`replay` 前的 metadata 重写
> 结果：干净启动不再重写 index log（并改用二进制编码）；200k 条重启中位
> **1,270ms → 1,045ms（−17.7%）**，较最初串行基线累计 **−38%**。

---

## 1. 根因

每次启动 `compact_metadata()` 都会 `truncate()` 并重写整个 index log（200k+ 条，
且使用 `serde_json` 编码），即使刚扫描出的记录与重建的 `by_id` 完全一致——纯冗余工作。
offset log 的压缩仍有意义（同一 key 多次提交需要收敛），因此只跳过 index 部分。

## 2. 实现

- 启动扫描时统计 `index_records_total` 与解码失败数；若**全部解码成功且无重复 id**
  （`by_id.len() == total`），判定 index log 干净，跳过其重写；
- 拆分 `compact_metadata_opts(compact_index, compact_offsets)`：启动传
  `(!clean, true)`，周期压缩（`--metadata-compact-ms`）仍全量执行；
- index log 压缩编码由 `serde_json` 改为 `encode_index_record`（与写路径一致的二进制格式）。

## 3. 同批 A/B（200k 条 + 10k 预热、8 分片，2+2 对）

| 对 | base（HEAD）ready | cand（跳过+二进制） |
|---|---|---|
| 1 | 1,500 ms | **1,047 ms** |
| 2 | 1,333 ms | 1,276 ms |
| 3 | 1,163 ms | **1,043 ms** |
| 4 | 1,206 ms | **990 ms** |
| 中位 | 1,270 ms | **1,045 ms（−17.7%）** |

累计：R970 前（串行分片恢复 + 全量 CQ 重写 + 全量 index log 重写）1,695 ms
→ 现在 ~1.05 s，**−38%**。

## 4. 正确性

```text
cargo test --workspace → 351 passed（store 45 项）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=351）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=351, round=R972)
```

## 5. 下一轮（R973）

1. `append_restored`（21 万条约 250ms）按队列并行恢复；
2. 宿主稳定时复测写盘 offload（group-commit/spawn_blocking）与 64/96 连接、p99；
3. 开始第二步：业务场景全覆盖测试（4.9.8/5.x 矩阵扩展、故障/重启场景）与全链路复核。

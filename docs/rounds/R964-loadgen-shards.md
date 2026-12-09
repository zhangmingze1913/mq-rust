# R964 · Rust 负载发生器与 commitlog 分片默认值优化

> 日期：2026-12-09
> 目标：用低开销负载发生器测出 broker 真实上限，再优化真正的串行点
> 结果：新增 `tools/mq-loadgen`；broker 上限 69.5k → **97.3k TPS（+40%）**；
> commitlog 分片默认值 1 → 4；350 项测试、27/27、7/7 全绿。

---

## 1. 新增：`tools/mq-loadgen`

Rust + tokio，**持久 TCP 连接 + 多条 `SEND_MESSAGE_V2` 在途**，无 Java 客户端开销：

```bash
target/release/mq-loadgen --broker 127.0.0.1:10911 --topic LoadGen \
    --count 200000 --connections 16 --pipeline 64 --size 1024 --queues 4
# LOADGEN connections=16 pipeline=64 count=200000 ok=200000 failed=0 elapsed_ms=2055 tps=97323
```

队列按 `--queues` 轮转，覆盖各 commitlog 分片。

## 2. 测出的 broker 上限

| 连接 × 在途 | TPS |
|---|---|
| 8 × 64 | 67,773 |
| 16 × 64 | 76,452 |
| 32 × 32 | 76,423 |
| 64 × 128 | 75,131 |

- 在 8 连接后进入平台期（~76k），broker CPU 约 **2.4 核**（8 vCPU 未满）；
- Java 客户端在同样 broker 上只有 14–17k → 之前观察到的"上限"是客户端，不是 broker。

## 3. 分片扫描与优化

16 连接 × 64 在途，200k 条，逐档 `--commitlog-shards`：

| shards | TPS | broker CPU |
|---|---|---|
| 1（原默认） | 69,516 | 7.04s / 2.89s ≈ 2.44 核 |
| 2 | 96,525 | 5.84s / 2.08s ≈ 2.81 核 |
| 4 | 94,966 | 5.88s / 2.11s ≈ 2.79 核 |
| 8 | 99,255 | 5.45s / 2.02s ≈ 2.70 核 |
| 16 | 93,109 | 5.85s / 2.15s ≈ 2.72 核 |

- 单分片时所有 SEND 在**同一把 commitlog 锁**上串行，是多核下的真实瓶颈；
- ≥2 分片即消除该串行点（约 +37–43%），4/8 差异在噪声内；
- 默认改为 **4**（与库层 `open_sharded(..., 4)` 的默认一致，文件数为 8 的一半）。

```text
优化后默认：LOADGEN 16×64 → 97,323 TPS（此前 69,565）
```

## 4. 正确性验证（默认 shards=4）

```text
cargo test --workspace → 350 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
java-matrix（4.9.8）→ MATRIX_SUMMARY passed=27 failed=0
java-matrix5（5.2.2）→ MATRIX_SUMMARY passed=7 failed=0
```

多分片影响磁盘布局：同一 store 目录必须保持相同 `--commitlog-shards`（已有运维文档提示）。

## 5. 说明

- 历史 R884 用 Java 客户端测得 +6%（±噪声），无法反映该串行点；本轮低开销负载证实其真实收益；
- 仍然的平台期（~97k、2.7 核）提示还有新的串行点（索引/ CQ 全局锁），列为 R965 候选；
- 文档：[docs/54](../54-性能瓶颈复核.md)、[docs/53](../53-性能基准与优化.md)。

## 6. 下一轮（R965）

1. 在 97k 平台上逐项关闭 index file / index log / CQ 写入，定位新的串行点；
2. 若为全局锁：评估 index 分片或每队列锁分离；
3. 每次保持 loadgen 同批对照 + 功能矩阵全绿。

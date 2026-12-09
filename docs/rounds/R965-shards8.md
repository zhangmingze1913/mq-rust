# R965 · commitlog 分片默认 4 → 8（+10%）与组件隔离

> 日期：2026-12-10
> 目标：在 R964 的 ~97k 平台上继续定位串行点
> 结果：分片 8 较 4 中位 **+10.1%**、CPU 略降；默认改为 8，默认配置 loadgen 达 **108,459 TPS**。

---

## 1. 组件隔离（16 连接 × 64 在途，200k 条，同批）

| 配置 | TPS |
|---|---|
| 默认（shards=4） | 69,541 / 69,954 |
| `--no-index-log` | 68,143 |
| `--no-index-file` | **76,540**（+9%） |
| `--no-index-file --no-index-log` | 71,761 |
| `--index-log-async` | 68,846 |

- index file 的全局 `Mutex<IndexFile>` 是剩余组件中最明显的（+9%），但去掉会失去索引查询能力；
- index log 与 async 变体在同批内无收益。

## 2. 分片 4 vs 8：交替 3 对

| 对 | shards=4 | shards=8 |
|---|---|---|
| 1 | 92,721 | 102,092 |
| 2 | 100,603 | 96,200 |
| 3 | 91,324 | 104,004 |
| 中位 | **92,721** | **102,092（+10.1%）** |

- shards=8 的 broker CPU 也略低（5.47–5.69s vs 5.52–6.06s / 200k 条）；
- 8 分片在 4 队列负载下仍能均匀分散 commitlog 写锁，且没有 16 分片的额外文件开销。

## 3. 默认值更改与验证

`--commitlog-shards` 默认 4 → **8**：

```text
默认配置 loadgen 16×64：108,459 TPS，broker CPU 4.88s / 1.85s ≈ 2.63 核
```

正确性：

```text
cargo test --workspace → 350 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
```

## 4. 磁盘布局说明

分片数决定 commitlog 目录（`commitlog-0..N`）；同一 store 必须保持相同分片数，
新建 store 默认使用 8 分片。运维文档与 docs/54 已同步。

## 5. 下一轮（R966）

1. 针对 index file 的 +9%：评估按主题/哈希分片 IndexFile，或把索引写入移出请求路径；
2. 评估 CQ 写入批量化（当前每消息一次队列文件写）；
3. 保持 loadgen 同批对照 + 全量功能矩阵。

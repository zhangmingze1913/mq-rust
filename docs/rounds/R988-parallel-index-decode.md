# R988 · 启动并行化：index-log 解码与物理映射（−3.6%）

> 日期：2026-12-11
> 目标：继续压缩 200k 条 store 的启动耗时。
> 结果：index-log 解码与 physical 映射并行化，重启 ready 880/892ms → **852/857ms
> （−3.6%）**，`store-constructed → replay` 相位 −7%。

---

## 1. 改动

`store/mod.rs` 打开路径中两部分此前是单线程：

1. **index-log 解码**：20 万条 `decode_index_record` 逐条执行 → 按线程数分块
   （`available_parallelism` 上限 8），每块线程内解码 + 统计坏记录，再按块顺序合并
   （重复 id 仍保持"后写覆盖"语义）；
2. **physical 映射**：遍历所有 topic/queue 插入 `by_physical` → 每个 topic 一个线程构建
   局部 Vec（physical_offset 全局唯一、各队列不相交），合并后写入。

小 store（≤4096 条 / 单 topic）保留原串行路径，避免线程开销。

## 2. 同批 A/B（200k 条 + 10k 预热、8 分片）

| 指标 | base（HEAD） | cand（并行） |
|---|---|---|
| ready | 880 / 892 ms | **852 / 857 ms** |
| store-constructed | 481 / 483 ms | 478 / 470 ms |
| replay 相位 | 540 / 538 ms | 504 / 499 ms（−7%） |

## 3. 验证

```text
cargo test --workspace → 361 passed（store 47 项）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R988)
```

## 4. 下一轮（R989）

1. 继续对照 RocketMQ 其余处理器（AdminBrokerProcessor 未覆盖分支）；
2. 业务边界场景扩展（消费限流、事务回查次数）；
3. 性能复核与文档同步。

# R967 · 去重表嵌套化与两组中性结论

> 日期：2026-12-10
> 目标：继续降低 48 连接平台期（112–116k）的每消息开销
> 结果：dedup 表改为 topic→msg_id 嵌套（查询不再分配两个 String），CPU 约 −1%、TPS 中性；
> parking_lot 替换全局互斥锁同样中性。

---

## 1. 中性/负结果

| 候选 | 结果 |
|---|---|
| IndexFile 锁换 `parking_lot::Mutex` | 115,349（std）vs 114,951（parking_lot）中位，**中性**，回退 |
| dedup 表嵌套化 | 112,368（base）vs 111,865（嵌套）中位，TPS 中性；broker CPU 5.43–6.08s → 5.37–5.38s（约 −1%） |

## 2. 保留的改动：dedup 表嵌套

- 旧：`HashMap<(String, String), (i32, i64)>`，每次查询 `get(&(topic.clone(), msg_id.clone()))` **分配两个 String**；
- 新：`HashMap<String, HashMap<String, (i32, i64)>>`，查询用 `&str`（`get(topic.as_str()).and_then(|ids| ids.get(id.as_str()))`）零分配；
- 插入按 topic 复用内层 map；批量路径同步调整；管理端按主题清理改为 `retain(|topic, _| ...)`；
- 行为不变（dedup 单测、全量 351 项、27/27、7/7 全绿）；CPU 有小幅下降，TPS 在噪声内，作为分配削减保留。

## 3. 平台期现状

- 48 连接 × 64 在途、预热 20k、200k 条：**112–116k TPS**，broker CPU ≈ 2.6–2.8 核（8 vCPU）；
- 已排除：commitlog 分片（已默认 8）、commitlog 格式、group-commit、队列数、index-log 异步、
  index 写回线程（负）、parking_lot、64 连接；
- 剩余热点集中在每消息的编码/注册/索引 mmap 写与服务端事件循环调度。

## 4. 验证

```text
cargo test --workspace → 351 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=351）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=351, round=R967)
```

## 5. 下一轮（R968）

1. 用两个 loadgen 进程（各 24 连接）验证平台期是否客户端/单进程限制；
2. 若仍为 broker 侧：评估消息编码复用、注册路径锁分片；
3. 扩展 loadgen 到 PULL 路径，测 broker 消费侧真实上限（当前消费数据全部来自 Java 客户端）。

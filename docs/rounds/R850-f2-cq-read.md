# R850 · F2 第一步：懒启动直读 4.9.8 `consumequeue/`

> 日期：2026-12-06
> 计划来源：R849 定位的 3 项差异
> 结果：目录回退、有效长度扫描、读取截断已实现（测试 331→332）；真实样本可完成 topic/queue 播种，但 pull 仍取不到消息（下一步：commitlog 分片映射）。

---

## 1. 实现

| 位置 | 改动 |
|---|---|
| `store.rs::load_lazy_queues` | CQ 根目录优先 `cq/`，不存在则回退 `consumequeue/` |
| `store.rs::cq_valid_entries` | 逐段扫描 20 字节条目，遇 `offset==0 && size==0` 停止；跨段继续 |
| `store.rs::cq_path` | 读取路径同样回退 `consumequeue/`（写入仍优先 `cq/`） |
| `store.rs::read_from_cq` | 用懒启动播种的 `len` 截断条目，并剔除零填充条目 |
| 测试 | `lazy_rocketmq_cq_tests::lazy_seeds_preallocated_rocketmq_consumequeue`：预分配 6 MB、2 条有效条目 → `topics=1`、`max_offset=2` |

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 332 passed / 0 failed
```

## 2. 真实 4.9.8 样本验证

样本：`/tmp/rmq4-real/store`（真实 4.9.8 写入 3 条，CQ 分别在 queue 0/1/3）。
以 `--commitlog-format rocketmq --lazy-startup` 启动：

```text
日志：lazy startup: queues seeded from CQ topics=1
mq_broker_store_topics 1
mq_broker_store_queues 4       # 与真实 4 队列一致
```

消费验证：`Bench consume --topic RealStoreTopic` 30s 仍收到 **0 条**（`ok=0`）。

## 3. 剩余问题（R851）

- `read_from_cq` 通过 `logs[queue_id % shards]` 读 commitlog；真实 4.9.8 的 commitlog 目录布局与 mq-rust 分片名不同，`read_at` 失败后静默回退到内存（空）→ pull 返回空；
- 需要：为 rocketmq 格式开放"目录内全部 segment"读取（或按物理偏移定位 segment），并加真实样本的 pull 集成测试；
- 索引文件（`index/`）仍不复用。

## 4. 状态

- 代码改动为向后兼容的读取回退；测试 332；
- F2 仍有 1 轮工作量（commitlog 直读 + 真实样本 pull 回归）。

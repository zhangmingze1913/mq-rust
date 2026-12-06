# R849 · F2 可行性：真实 4.9.8 CQ 与 mq-rust 懒启动的直接差异

> 日期：2026-12-06
> 计划来源：docs/40 F2（CQ/索引二进制迁移）
> 结果：用真实 4.9.8 存储验证出 3 个具体差异，F2 从"未知工作量"变为"有明确改点的 1–2 轮任务"。

---

## 1. 生成真实样本

`scripts/validate-4x-store.sh`：启动真实 4.9.8 broker，SDK4 写入 3 条，产物在 `/tmp/rmq4-real/store`：

```text
commitlog/00000000000000000000
consumequeue/RealStoreTopic/0..3/00000000000000000000
index/20261207032726913
config/ checkpoint/ lock/
```

CQ 文件结构（od 首 20 字节）：

```text
00 00 00 00 00 00 01 88   commitlog offset = 392
00 00 00 c4               size = 196
00 00 00 00 00 00 00 00   tag hash = 0
```

与 4.9.8 文档一致：20 字节 = i64 offset + i32 size + i64 tag hash。

## 2. 直接打开实验

把样本复制到 `/tmp/cq-copy`，以
`--commitlog-format rocketmq --lazy-startup` 启动 mq-rust：

```text
mq_broker_store_topics 0
mq_broker_store_queues 0
mq_broker_store_messages 0
（日志无 "lazy startup: queues seeded from CQ"）
```

## 3. 定位到的差异（代码级）

| # | 差异 | 位置 | 影响 |
|---|---|---|---|
| 1 | 懒启动读取 `<root>/cq/`，4.9.8 用 `<root>/consumequeue/` | `store.rs load_lazy_queues` 的 `root.join("cq")` | 目录不匹配 → 直接按空库启动 |
| 2 | 用"文件大小 / 20"推消息数，4.9.8 的 CQ 文件预分配 6,000,000 字节（300,000 条） | 同上 `len += meta.len()/20` | 会把 3 条算成 30 万条 |
| 3 | 真实 CQ 目录以 `topic/queueId/seg`，与 mq-rust 现代布局相同，但段名/预分配语义不同 | `ConsumeQueue::open_with_segment_naming(byte_offset_names)` 已支持 RocketMQ 命名 | 读段可用，但"有效长度"必须扫描到第一个零条目 |

另：`commitlog-format rocketmq` 的 commitlog 读取已实现（R666+），所以消息体本身可解码；缺的是 CQ 目录映射与有效长度计算。

## 4. 结论与计划

F2 可拆为 1–2 轮：

1. **R850**：懒启动支持 `consumequeue/` 目录（优先 `cq/`，回退 `consumequeue/`）；有效长度改为"扫描段文件直到零条目"，并加预分配 CQ 的集成测试；
2. **R851**：用真实 4.9.8 样本回归（启动后 topic/queue 计数 = 3，pull 能取到消息），并把 docs/36 的"未实现"改为"已支持直读"。

风险：CQ 预分配扫描在超大文件上需要分块读取（每段最多 6MB，可接受）；索引文件（`index/`）暂不复用（消息按 CQ 物理偏移可直接读 commitlog，索引仅影响按 msgId/key 查询性能）。

## 5. 状态

- 本轮为可行性验证 + 真实样本取证，未改产品代码；测试保持 331。

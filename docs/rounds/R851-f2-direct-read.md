# R851 · F2 完成：直接消费 4.9.8 存储（真实样本 3/3）

> 日期：2026-12-06
> 计划来源：R850 的剩余项（commitlog 目录映射）
> 结果：真实 4.9.8 store（commitlog + consumequeue）可被 mq-rust 懒启动直接读取并消费，Bench 收到 **3/3** 条；测试 332 → 334。

---

## 1. 实现

| 位置 | 改动 |
|---|---|
| `mq-broker/src/store.rs::commitlog_dir` | `commitlog-format rocketmq` 且单分片时优先 `<root>/commitlog/`（4.9.8 布局），否则沿用 `commitlog-<i>` |
| `mq-store/src/lib.rs` 段发现 | RocketMQ 预分配段记录真实文件长度（不再固定为 0） |
| `mq-store/src/lib.rs::read_at_rocketmq` | 去掉基于 `self.len` 的上界检查（预分配文件 len 不代表有效数据），改由段范围 + `TOTALSIZE` 校验 |
| 测试 | `reads_preallocated_rocketmq_segments`：4096 字节预分配段、两条 64 字节记录 → `read_at(0)`/`read_at(64)` 成功、尾部报错 |

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 334 passed / 0 failed
```

## 2. 真实 4.9.8 端到端验证

```text
样本：/tmp/rmq4-real/store（真实 4.9.8 写入 3 条，CQ 位于 queue 0/1/3）
启动：mq-broker --store-root <copy> --commitlog-format rocketmq --lazy-startup

日志：lazy startup: queues seeded from CQ topics=1
metrics：store_topics 1 / store_queues 4

Bench consume --topic RealStoreTopic --threads 1（30 s）：
{"mode":"consume","count":3,"ok":3,"failed":0,...}
```

结论：**无需 `migrate-4x` 重放**，mq-rust 可直接以 4.9.8 原生存储启动并对外提供消费；`index/`（按 msgId/key 查询）尚未复用，属可选优化。

## 3. 边界

- 支持：单 commitlog 目录、4 队列、预分配 CQ 段（300k 条/6 MB）、RocketMQ 记录编码；
- 不支持：`index/` 直接加载；多 commitlog 目录/多分片混合布局；CQ 段名非 20 位数字的变体；
- 启动路径为 lazy（不重放 commitlog），`max_offset` 由 CQ 播种 + 扫描得到。

## 4. 文档

- docs/36 迁移范围行、docs/40 F2 行、docs/35 G2 行已更新为"已支持直读"；
- 测试数 334；check-docs 已同步。

## 5. 下一步

- R852：回归确认（quick 或 full），验证新增读取路径不影响既有迁移与常规启动；
- 可选：`index/` 复用或 F4 的替代优化。

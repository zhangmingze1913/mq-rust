# R667 · 4.9.8 迁移闭环：导入 → mq-rust → 4.9.8 客户端消费

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G2（4.9.8 存储互操作收尾）
> 结果：用真实 4.9.8 broker 产出的 commitlog 导入 mq-rust，启动 mq-rust broker，再由 **官方 4.9.8 remoting 客户端直接拉取** 到 3 条消息（`RAW_PULL_SMOKE_OK`）。过程中定位并修复 shard 配置不一致、测试 harness 泄漏两个问题。测试 261 → 262。

---

## 1. 闭环流程

`scripts/validate-4x-store.sh` 完整链路：

1. 启动真实 4.9.8 namesrv(9876)+broker(10911)，4.9.8 SDK 发 3 收 3（`SDK4_SMOKE_OK`）；
2. 停止 broker，`migrate-4x --commitlog <store>/commitlog --dry-run` 解析 3 条（1 条 CRC 警告）；
3. `migrate-4x --store-root <mqrust-store> --queue-nums 4` 导入；
4. 启动 mq-rust broker（10961）读取该 store；
5. `RawPullSmoke`（官方 4.9.8 `NettyRemotingClient` 直接 PULL_MESSAGE，无 namesrv）逐队列拉取。

```text
PULLED sdk4-body-1
PULLED sdk4-body-2
PULL_CODE queue=2 code=19 remark=null
PULLED sdk4-body-0
RAW_PULL_SMOKE_OK bodies=[sdk4-body-0, sdk4-body-1, sdk4-body-2]
REAL_4X_STORE_OK
IMPORT_CLOSED_LOOP_OK
REAL4X_EXIT=0
```

（某队列为 PULL_NOT_FOUND 属正常：真实 broker 把 3 条消息分配到了非连续的队列。）

## 2. 关键修复：commitlog shard 数必须一致

首次闭环失败：导入 3 条后 mq-rust broker 拉不到消息。原因：

- `migrate-4x` 使用 `BrokerStore::open`（固定 **4 shards**），3 条消息落到 `commitlog-2/3/0`；
- `mq-broker` 默认 `--commitlog-shards 1`，只读 `commitlog-0`（恰好为空）→ 0 条消息。

修复：

- `migrate-4x` 新增 `--shards`（默认 **1**，与 broker 默认一致），导入/导出都用 `open_sharded(root, queue_nums, shards)`；
- 文档明确：导入的 shard 数必须与目标 broker 的 `--commitlog-shards` 一致。

## 3. 测试与 harness 修复

- 新增 `admin_topics.rs::pull_message_respects_the_requested_queue`（+1）：仅 queue 1 有消息时，pull queue 0 → `PULL_NOT_FOUND`，pull queue 1 → `SUCCESS`（锁定队列路由）；
- `slave_role.rs` 的 spawn 重试会在失败后 `Drop` 删除 store 目录，下一轮 `File::create` 报 NotFound（本次全量偶发失败的真因）——改为每轮 `create_dir_all`、`try_wait` 提前判定子进程退出；
- 验证脚本增加 EXIT trap 与端口泄漏清理，避免旧 broker 占端口导致后续拉取命中已删除的 store。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 262 passed / 0 failed
```

## 4. G2 状态

4.9.8 存储互操作闭环完成：真实 broker 数据 → 解析 → 导入 → mq-rust broker → 官方 4.9.8 客户端读取。剩余仅：百万级数据导入耗时、consumequeue/index 迁移（当前由 mq-rust 重建）。

## 5. 下一步

- R668：G4 快速启动（持久化索引），或 G19 多节点部署验证。

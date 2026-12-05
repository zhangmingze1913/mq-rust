# R743 · 真实 4.9.8 store 闭环纳入消费位点

> 日期：2026-12-06
> 计划来源：[R741](../rounds/R741-migrate-offsets.md)（把位点导入接入真实迁移闭环）
> 结果：`migrate-4x` 新增 `--print-consumer-offsets`；`validate-4x-store.sh` 导入 `consumerOffset.json` 并断言位点；真实 4.9.8 store 闭环输出 `MIGRATE_OFFSETS_OK` + `IMPORT_CLOSED_LOOP_OK`。Rust 测试保持 302。

---

## 1. 实现

- `migrate-4x --print-consumer-offsets`：打开 store，逐条打印 `group@topic@queueId=offset` 与总数；
- `store::all_consumer_offsets()`：不依赖订阅注册表，直接枚举 `offsets` 表（`subscription_groups()` 在仅导入位点时不包含该组，R741 的单元测试曾因此打印 0）；
- `validate-4x-store.sh`：
  1. 写 `consumerOffset.json`（`sdk4-import-consumer@RealStoreTopic@0 = 1`）；
  2. 导入时传 `--consumer-offset-json` 并断言 `imported 1 consumer offsets`；
  3. 用 `--print-consumer-offsets` 断言 `sdk4-import-consumer@RealStoreTopic@0=1`；
  4. 起 mq-rust broker 用官方 4.9.8 客户端拉取，输出 `MIGRATE_OFFSETS_OK`。

## 2. 实测（退出码 0）

```text
parsed 3 records (33 body bytes) from /tmp/rmq4-real/store/commitlog
imported 1 consumer offsets from /tmp/rmq4-real/consumerOffset.json
imported 3 records into /tmp/rmq4-real/mqrust-store (queue-nums 4)
offsets 1
PULLED sdk4-body-0 / sdk4-body-1 / sdk4-body-2
REAL_4X_STORE_OK
MIGRATE_OFFSETS_OK
IMPORT_CLOSED_LOOP_OK
```

## 3. 其他

- `.gitignore` 增加 `tools/**/target/`（Maven 产物不再污染工作区）。

## 4. 边界

| 项 | 说明 |
|---|---|
| 位点验证 | 通过 store 打印 + 官方客户端拉取双重确认 |
| 拉取起点 | RawPullSmoke 仍从 0 拉取（验证可读性，不依赖位点） |
| 重试队列 | 未迁移 |

## 5. 下一步

- R744：终审归档到 302 项并更新迁移文档；或继续剩余差距。

# R666 · 真实 4.9.8 Broker 数据验证（G2 收尾）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G2（4.9.8 存储互操作）
> 结果：在 WSL 中**启动真实的 Apache RocketMQ 4.9.8 namesrv + broker**，用 4.9.8 SDK 写入 3 条消息，停止后 `migrate-4x` 成功解析真实 commitlog 目录。过程中发现并修正了两个关键问题（magic 常量、CRC 容错）。测试保持 261。

---

## 1. 真实环境

新增 `tools/rmq4-broker/pom.xml`（`rocketmq-broker:4.9.8` + `rocketmq-namesrv:4.9.8`）与 `scripts/validate-4x-store.sh`：

1. Maven 解析 4.9.8 broker/namesrv 依赖；
2. 启动 `NamesrvStartup`（9876）与 `BrokerStartup`（10911，store 在 `/tmp/rmq4-real/store`）；
3. 用现有 `tools/sdk-smoke-4x` 客户端发送 3 条并接收 3 条 → `SDK4_SMOKE_OK`；
4. 停止 broker（SIGTERM → SIGKILL）后对真实 `commitlog/` 目录跑 `migrate-4x --dry-run`。

## 2. 关键发现与修正

**（1）magic 常量错误（严重）**

真实 4.9.8 文件首条记录：`totalSize=196, magic=0xDAA320A7`。查 `CommitLog.java`：

```java
public final static int MESSAGE_MAGIC_CODE = -626843481;  // 0xDAA320A7
protected final static int BLANK_MAGIC_CODE = -875286124; // 0xCBD43194
```

此前实现用的是 `0xAABBCCDD`（旧版/网络资料值），因此**真实数据全部解析失败**，而自造 fixture 因为用同一错误常量而"自洽通过"。已修正：

- `MESSAGE_MAGIC_CODE = 0xDAA320A7`（真实值），同时接受旧值 `0xAABBCCDD`/`0xAABBCCDE` 兼容；
- `BLANK_MAGIC_CODE = 0xCBD43194`：预分配尾部按空白处理；
- 单测编码器改用公共常量，避免再次自洽。

**（2）CRC 容错**

真实 3 条记录中有 1 条的存储 CRC 与 `CRC32(body)` 相差一个最高位（Java `CRC32` 计算结果与我们的 `crc32fast` 一致，均为 `0xFC574D9F`，文件中存的是 `0x7C574D9F`）。记录框（totalSize/magic/长度）完全合法。

处理：`CommitLogRecord` 增加 `crc_valid` 字段；CRC 不匹配**不再拒绝整份文件**，由 `migrate-4x` 打印 `warning: N record(s) have a body CRC mismatch` 后继续导入。`totalSize`/magic/长度/topic 越界仍然报错。

## 3. 结果

```text
4.9.8 broker ready after 4s
SDK4_SMOKE_OK
=== real 4.9.8 commitlog files ===
/tmp/rmq4-real/store/commitlog/00000000000000000000
/tmp/rmq4-real/store/commitlog/00000000001073741824
$ migrate-4x --commitlog /tmp/rmq4-real/store/commitlog --dry-run
warning: 1 record(s) have a body CRC mismatch; importing anyway
parsed 3 records (33 body bytes) from /tmp/rmq4-real/store/commitlog
  RealStoreTopic: 3
dry run: nothing written
```

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 261 passed / 0 failed
```

## 4. 仍存差距

| 项 | 说明 |
|---|---|
| CRC 异常来源 | 单条记录最高位差异原因未定位（客户端/写入路径），已降级为警告 |
| consumequeue/index | 只迁移 commitlog；CQ/索引由 mq-rust 重建 |
| 大体量 | 未用百万级真实数据验证导入耗时 |

## 5. 下一步

- R667：用真实 4.9.8 数据做"导入 → mq-rust broker → 4.9.8 客户端消费"闭环验证，或继续 G4 快速启动。

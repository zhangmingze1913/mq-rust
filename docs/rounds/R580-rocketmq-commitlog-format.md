# R580 · M3.1：CommitLog 采用 RocketMQ 记录布局（去 `MQR1` 外层头）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M3 第 1 项（G2）
> 结果：`mq-store` 新增 `RecordFormat::RocketMq`——记录按 RocketMQ CommitLog 的方式**背靠背**写入（payload 以自身 4 字节 `TOTALSIZE` 开头，不再包 12 字节 `MQR1` 头）；`scan/read_at/recover` 按格式分支；旧格式仍为默认，已有数据零影响。测试 164 → 166。

---

## 1. 背景（复评证据）

审计结论：mq-rust 每条消息外层多 12B `MQR1`（magic+len+crc32c），而 RocketMQ CommitLog 记录以 `TOTALSIZE` 起始、无外层头 → **文件级不可互读**。同时确认 `StoredMessage` 的字段布局本身已与 RocketMQ `MessageDecoder` 一致（TOTALSIZE/MAGIC/BODYCRC/QUEUEID/FLAG/QUEUEOFFSET/PHYSICALOFFSET/SYSFLAG/BORN*/STORE*/RECONSUMETIMES/PreparedTransactionOffset/BODY/TOPIC/PROPERTIES），所以差异只在外层封帧。

## 2. 实现

`crates/mq-store/src/lib.rs`：

| 变更 | 说明 |
|---|---|
| `RecordFormat { MqRust, RocketMq }` | 新枚举；`CommitLog` 增加 `format` 字段 |
| `open_dir_with_format(dir, segment_bytes, format)` / `open_unrecovered_with_segment_format` | 显式选择格式；`open_dir` 等旧入口仍默认 `MqRust` |
| `framed_len` / `frame_record` | `RocketMq` 下记录长度 = payload 长度，写入前校验 `TOTALSIZE == payload.len()`（否则 `Store` 错误） |
| `append` / `append_batch` | 按格式封帧；offset 计算不变 |
| `read_at` | `RocketMq` 分支：读 4B `TOTALSIZE` → 校验 4..MAX → mmap/文件读取整条记录 |
| `scan` | `RocketMq` 分支：顺序按 `TOTALSIZE` 前进，非法值/越界即停止 |
| `recover` | `RocketMq` 分支：同样按 `TOTALSIZE` 前进，遇非法/截断则 `set_len` 回退并删除后续段文件 |

**默认仍为 `MqRust`**：本轮只提供能力与测试，切换默认/加 broker `--commitlog-format` 放在 M3.2，避免在未做迁移工具前改变既有部署行为。

## 3. 测试（+2）

- `rocketmq_format_writes_raw_back_to_back_records`：
  - 3 条 40B 记录 → offset 0/40/80，`wrote == 40`；
  - 磁盘字节**完全等于** payload 拼接（无 `MQR1`），首 4B 为 `TOTALSIZE=40`；
  - 重开 `scan()` 得到相同 payload；继续 append → offset 120；`read_at(0/120)` 正确。
- `rocketmq_format_rejects_payload_without_totalsize`：过短 payload 与 `TOTALSIZE` 不匹配均被拒绝，且不产生记录。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 166 passed / 0 failed
```

## 4. M3 剩余

| 项 | 状态 | 计划 |
|---|---|---|
| 记录布局（本项） | ✅ 本轮（可选格式） | M3.2 接 broker `--commitlog-format` 并评估切默认 |
| 1 GiB 预分配 + `BLANK_MAGIC` 尾部 | ❌ | M3.2（`recover` 需识别 0/`BLANK_MAGIC` 作为结尾，不再截断到文件尾） |
| CQ 段文件名按字节偏移（`0,6000000,...`） | ❌ | M3.2 |
| IndexFile header 语义（hashSlotCount/indexCount/timeDiff 秒） | ❌ | M3.2 |
| 旧格式 → 新格式迁移工具 | ❌ | M3.3（逐条重写 + 校验，含回滚） |
| 与 4.9.8 工具互读验证 | ❌ | M3.3（离线 dump 对比；当前无 JDK） |

## 5. 下一步

- R581：M3.2——`BLANK_MAGIC`/预分配（recover 识别尾部标记）+ broker `--commitlog-format rocketmq` 开关 + CQ 文件名按字节偏移。

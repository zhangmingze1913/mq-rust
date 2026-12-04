# R581 · M3.2：CommitLog 预分配 / `BLANK_MAGIC` / 段对齐轮转 + broker 开关

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M3 第 1 项（G2）
> 结果：`RecordFormat::RocketMq` 现在**预分配整段**（`set_len(segment_bytes)`）、在未写区起点写 `BLANK_MAGIC`、轮转按段边界对齐（文件名 = 段起始偏移）；`scan/recover` 把 0/`BLANK_MAGIC` 当作正常结尾而非损坏；broker 新增 `--commitlog-format mqrust|rocketmq`。测试 166 → 167。

---

## 1. 实现

### 1.1 预分配与空白标记（`crates/mq-store/src/lib.rs`）

- 新段创建（`open_layout` 与 `ensure_capacity`）：`file.set_len(segment_bytes)`，并在 offset 0 写 `BLANK_MAGIC (0xBBCCDDEE)`。
- `truncate()` 在 RocketMQ 模式下同样重新预分配 + 写空白标记。
- `scan_rocketmq`/`recover_rocketmq`：读到 `TOTALSIZE == 0` 或 `== BLANK_MAGIC` 视为**正常结尾**（预分配尾部），不再当成损坏，也不把文件截短。
- 只有记录声明长度超出段边界或文件尾时才判定损坏并 `set_len` 回退。

### 1.2 段对齐轮转

RocketMQ 的文件名就是段的起始偏移（`0, 1G, 2G, ...`），记录不跨界。实现：当最新段放不下下一条记录时，把 `self.len` 对齐到 `segment.base + segment_bytes` 再创建新段；剩余空间留空（扫描时以 0/空白标记结束）。

### 1.3 目录发现

RocketMQ 格式开启目录布局时改为**按目录内 20 位数字文件名排序**发现段，段 base 由文件名派生（`base = meta_base + (name - first_name)`），避免“预分配文件大小 = 段大小”和“部分写入”混淆。恢复后 `self.len = 最后一段.base + 已写长度`，不重新分配段 base。

### 1.4 broker 开关（`crates/mq-broker/src/main.rs`、`store.rs`）

- 新增 `--commitlog-format mqrust|rocketmq`（默认 `mqrust`，非法值启动失败）。
- `BrokerStore::open_sharded_with_group_segment_opts_format(..., commitlog_format)`：**仅消息 CommitLog 分片**使用该格式；`half/op_half/retry/delay/index/offsets` 等元数据日志仍是 `MQR1`（它们存 JSON/结构化记录，不是消息）。
- 旧入口保持 `MqRust`，测试与既有部署零改动。

---

## 2. 测试（+1，另修正 R580 用例）

- 新增 `rocketmq_format_preallocates_and_rotates_segments`：
  - 新段文件长度 = 4096（预分配），首 4B = `BLANK_MAGIC`；
  - 40 条 100B 记录（0..4000），第 41 条轮转到新段，offset = **4096**；
  - 新段文件名 `00000000000000004096`，同样预分配、首 4B 空白标记；
  - 重开后 `scan()` 41 条，继续 append offset = 4196。
- R580 用例更新：文件长度断言为 1 MiB（预分配），前 120 字节仍严格等于 payload 拼接。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 167 passed / 0 failed
```

---

## 3. M3 剩余

| 项 | 状态 |
|---|---|
| 记录布局 ✅ / 预分配+空白 ✅ / 段对齐 ✅ / broker 开关 ✅ | 本轮 |
| 写入后空白标记（RocketMQ 在已写区末尾写 `BLANK_MAGIC`） | 未做（当前仅段起点；扫描以 0 结束，行为等价，字节级细节留待 M3.3） |
| CQ 段文件名按字节偏移（`0, 6000000, ...`） | 待做 |
| IndexFile header 语义（hashSlotCount/indexCount/timeDiff 秒） | 待做 |
| 旧格式 → RocketMQ 格式迁移工具 | 待做（M3.3） |
| 与 4.9.8 工具互读（离线 dump 对比） | 待做（需 JDK/工具） |

## 4. 下一步

- R582：M3.3——CQ 段文件名按字节偏移 + IndexFile header 字段语义对齐；再补迁移工具与互读验证。

# R505 · 根因：内部 tag 枚举导致 bincode 无法反序列化

> 日期：2026-12-03  
> 结果：`DiskRecord` 使用 `#[serde(tag = "op")]`，bincode 不支持内部 tag 枚举的反序列化；所有二进制记录都读不回来，造成 R498/R504 的 skip、vote 回退与 openraft panic。已拆分 Legacy JSON 枚举并修复。

---

## 1. 根因

```rust
#[derive(Serialize, Deserialize)]
#[serde(tag = "op")]
enum DiskRecord { ... }
```

- JSON 需要 `"op"` 标签；
- bincode 是基于位置的格式，**不支持 internally tagged enum 的反序列化**；
- `write_record` 写的是 bincode，`open` 读时 `bincode::deserialize::<DiskRecord>` 失败；
- 于是每条二进制记录都被 `disk skip record` 跳过，vote/entries 丢失。

这解释了：

- R498 删除 broker-0 后 vote 回退 T1、只到 1000；
- R503 kind 重启后 target 不可达；
- R504 49 条 skip + `no data to send` panic。

## 2. 修复

- `DiskRecord` 改为普通（externally tagged）枚举，bincode 可正常往返；
- 新增 `LegacyDiskRecord`（`#[serde(tag="op")]`）只用于旧 JSONL；
- `legacy_record` 先解析 `LegacyDiskRecord` 再转 `DiskRecord`；
- 打开时遇到坏记录：

```text
记录起始偏移之前的有效前缀保留
文件 set_len(offset) 截断
```

不再跳过中间记录导致空洞。

## 3. 新测试

`corrupt_tail_is_truncated_on_open`：

```text
1 条合法 Truncate 记录 + 末尾垃圾
open 成功
文件被截断到 4+record_len
```

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 重建镜像 + 持久卷重启，确认不再 skip、vote 保持；
- kind 重启追平；
- 旧卷中已损坏的数据仍会被截断（可能丢尾部），需要快照/回放兜底。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

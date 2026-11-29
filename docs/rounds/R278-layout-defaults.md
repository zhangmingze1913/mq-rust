# R278 · RocketMQ 文件布局默认值对齐

> 日期：2026-11-29  
> 结果：CommitLog 默认段 1GB、CQ 默认 30 万条/段；IndexFile 已为 5,000,000/20,000,000。文件名仍为 `<base>.N`，不是 20 位偏移命名。

---

## 1. 默认值

| 文件 | RocketMQ | 本实现 |
|---|---|---|
| CommitLog 段 | 1GB | ✅ 1GB（`DEFAULT_COMMITLOG_SEGMENT_BYTES`） |
| CQ 段 | 30 万条 / ~5.72MB | ✅ 300,000 |
| IndexFile | 5,000,000 slots + 20,000,000 entries | ✅ 420,000,040B |
| CommitLog 文件名 | 20 位起始偏移 | ❌ `<base>` / `<base>.1` |
| CQ 文件名 | 20 位起始偏移 | ❌ `<queueId>.cq` / `.1` |

## 2. 变更

- `DEFAULT_COMMITLOG_SEGMENT_BYTES`：256MB → 1GB；
- `CQ_SEGMENT_ENTRIES`：100k → 300k；
- Broker 默认参数同步：
  - `--commitlog-segment-bytes` 默认 1GB；
  - `--cq-segment-entries` 默认 300,000；
- 新增 `rocketmq_default_layout_constants` 测试。

## 3. 边界

- 文件名/目录布局仍不是 RocketMQ 的 20 位偏移命名，不能与原版文件互操作；
- 改变默认段大小会影响既有数据目录的追加路径（同一文件可继续写，但滚动点变化），升级需评估；
- CommitLog/CQ mmap 仍未完成。

## 4. 质量门禁

```text
workspace: 99 项通过
cargo fmt / clippy: 通过
```

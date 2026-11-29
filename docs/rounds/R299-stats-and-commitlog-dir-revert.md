# R299 · `/stats` 事务指标 + CommitLog 目录布局回退

> 日期：2026-11-30  
> 结果：`/stats` 增加 `pending_half` / `op_records`；CommitLog 20 位目录布局尝试因测试挂起回退，未交付。

---

## 1. `/stats` 新增

```json
{
  "pending_half": 0,
  "op_records": 0
}
```

- `pending_half`：`store.pending_count()`，只统计未确定 Half；
- `op_records`：`store.op_count()`，Op WAL 记录数。

便于运维同时观察事务积压与 Op 持久化。

## 2. CommitLog 20 位目录布局（未交付）

尝试：

- `CommitLog::open_dir`：`<dir>/00000000000000000000` + 20 位轮转段；
- Broker 全部 CommitLog 改为目录布局；
- compaction 改为目录替换。

失败：

- 空日志打开时轮转路径与首段相同，出现过 100,000 次循环/测试挂起；
- 修复首段空文件 break 后，仍有测试进程卡住，疑似 mmap/truncate 与目录替换竞争。

处理：

```text
git checkout -- crates/mq-store/src/lib.rs crates/mq-broker/src/store.rs
```

回退到稳定布局；CommitLog 20 位仍需专门的目录/mmap 生命周期设计。

## 3. 验证

```text
workspace: 104 项通过（新 CARGO_TARGET_DIR）
cargo fmt / clippy: 通过
docs consistency: OK
```

## 4. 边界

- 统计字段为新增，不改协议；
- CommitLog 20 位未完成；
- 旧测试进程残留导致原 target 链接锁，使用独立 target 验证。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（104 项）
```

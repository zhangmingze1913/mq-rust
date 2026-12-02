# R510 · `/raft/state.total_messages`

> 日期：2026-12-03  
> 结果：`MessageSM` 维护累计消息计数，`MessageRaft::total_messages()` 暴露，`/raft/state` 新增 `total_messages`；重启后不再被快照尾部 1000 误读。

---

## 1. 实现

- `MessageSM` 新增 `total_hint: Arc<AtomicUsize>`：
  - 构造时若加载快照，初始化为 `total_messages`；
  - 批量/单条 apply 时累加消息数；
  - 安装快照时置为 `restored.len()`（近似，快照体不含 total）。
- `MessageRaft` 持有同一 `Arc`，新增 `total_messages()`；
- Admin 新增：

```json
{"total_messages":50000}
```

## 2. 效果

- broker-1 重启后：
  - `messages` 仍可能是 1000（快照尾部）；
  - `total_messages` 保持 50000，随新写入增加；
- `/raft/state` 可区分“内存尾部”和“累计消息”。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 安装快照时 total 用 restored.len()，可能低估；
- 计数器不持久化，重启从快照 total 恢复；
- 多个 MessageRaft 共存时各自独立。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

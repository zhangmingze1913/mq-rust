# R457 · writer 返回编码长度，消除二次 encode

> 日期：2026-12-02  
> 结果：`append_msgs_batch` 返回 `(msg, len)`，`append_batch` 直接复用 encoded_lens，不再对每条消息二次 `msg.encode()`。

---

## 1. 问题

writer 路径：

```text
writer.append_msgs_batch -> 每条 encode 一次
回到 append_batch -> encoded_lens=None -> 为 CQ 再 encode 一次取长度
```

每条消息编码两次。

## 2. 变更

- `WriteCmd::Batch` 回复类型改为 `Vec<Result<(StoredMessage, usize)>>`；
- `append_msgs_batch` 返回消息与编码长度；
- `CommitWriter::submit_batch` 返回 `(Vec<StoredMessage>, Vec<usize>)`；
- `append_batch` 的 writer 分支返回 `Some(lens)`；
- 合并批次仍按消息数拆分结果。

## 3. 影响

- 每条消息只 encode 一次；
- CQ 的 msg_size 直接使用持久化长度；
- 行为/顺序不变。

## 4. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 未做 60s/600s 对比；
- 编码只占 persist 的一部分，预期收益有限。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```

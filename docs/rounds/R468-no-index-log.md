# R468 · `--no-index-log` 开关

> 日期：2026-12-02  
> 结果：新增 `--no-index-log`，关闭 `index_log` 的批量/单条写入，用于验证 R467 的瓶颈判断。

---

## 1. 变更

- `BrokerStore` 新增 `index_log_enabled`；
- 构造器 `open_sharded_with_group_segment_opts(..., index_file, index_log)`；
- `append_batch` 与 `register_message` 的 `index_log` 写入均受开关控制；
- `mq-broker` 新增 `--no-index-log`。

## 2. 语义

- 关闭后 `message_by_id` 仍可查本进程内的 `msg_index`；
- 重启后不恢复历史 msg_id 索引（`index_log` 是恢复来源）；
- 仅用于吞吐测试/诊断，不改变默认。

## 3. 验证

```text
workspace: 135 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未实测；
- 关闭后历史消息 id 查询能力下降；
- 与 `--no-index-file` 可组合。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（135 项）
```

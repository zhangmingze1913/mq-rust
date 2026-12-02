# R509 · Raft 重启与快照语义说明

> 日期：2026-12-03  
> 目的：把 R505–R507 的结论固化成接手文档，避免把 `messages` 误读为总写入量或数据丢失。

---

## 1. 启动顺序

```text
main
  -> BrokerStore::open(root)
       -> commitlog / CQ / index
       -> 回放 commitlog 重建 topics/msg_index
  -> MessageRaft::start_persistent(raft.log, snapshot)
       -> DiskLogStore::open：读 raft.log 记录
       -> MessageSM::new：读 snapshot 文件 + applied 文件
       -> openraft::Raft::new
       -> 仅 node 1 initialize
```

## 2. raft.log 格式

```text
[u32 len][bincode DiskRecord]
DiskRecord: Vote | Append | Truncate | Purge
```

R505 之前 `DiskRecord` 带 `#[serde(tag="op")]`，bincode 无法反序列化，所有记录被跳过。现在：

- 二进制用普通 enum；
- 旧 JSONL 用 `LegacyDiskRecord` 解析；
- 坏记录从记录起始处截断，保留有效前缀。

## 3. 快照语义

```text
MessageSM.messages          当前内存中的消息（重启后可能是尾部）
SNAPSHOT_TAIL_MESSAGES=1000 非 full 快照只存最后 1000 条
snapshot.base_count         快照时刻的 total_messages
```

重启后：

- 从快照恢复时，`messages` 可能只有 1000 条；
- 从完整 raft.log 回放时，`messages` 可能是 50,000 条；
- 两者都继续 apply 新日志，写入不受影响；
- `/raft/state.messages` 是**内存消息数**，不是总写入量、不是 commitlog 数据量。

## 4. 已验证

```text
bincode 修复后：无 skip、无 panic
重启后继续写入：broker-1 messages 1000 -> 8680
broker-2/3 保持 50000
```

## 5. 仍需处理

- 副本间 `messages` 表示不一致；
- 快照安装后 follower 也只保留尾部；
- 应增加 `total_messages` 并在快照/回放中保持一致；
- kind 重启复验仍未完成。

## 6. 质量门禁

```text
workspace: 140 项通过（文档改动）
```

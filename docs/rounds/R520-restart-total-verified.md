# R520 · R518/R519 验证通过：重启 total 完全一致

> 日期：2026-12-03  
> 结果：新镜像 + 全新卷，重启前 total=75776；重启后三副本均为 75776；继续写入后均为 110592。

---

## 1. 重启前

```text
sent=75,776 failed=0
broker-1/2/3: messages=50000 total_messages=75776 last_applied=297
```

## 2. 重启后（等待 25s）

```text
broker-1: messages=256   total_messages=75776 apply_batches=1
broker-2: messages=50000 total_messages=75776
broker-3: messages=50000 total_messages=75776
```

三副本 total 完全一致；broker-1 只保留快照尾部和 1 个新批次，符合预期。

## 3. 继续写入

```text
sent=33,536 failed=1280 received=34,816
```

状态：

```text
broker-1: messages=35072  total_messages=110592 apply_batches=137
broker-2: messages=50000  total_messages=110592 apply_batches=432
broker-3: messages=50000  total_messages=110592 apply_batches=432
```

110592 = 75776 + 34816，三副本一致，说明：

- R518（applied 持久化 total）生效；
- R519（处理完成后再写 applied）修正了差一批；
- 重启后 continue 写入计数正确。

## 4. 结论

- 重启 total 不再缩水或差一批；
- `messages` 仍按快照尾部的语义（256/50000），属预期；
- Raft 状态机诊断值恢复一致。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 6. 后续

- kind 重启复验；
- 快照/日志安全 purge；
- 退出前强制 persist，覆盖 kill -9 场景；
- 多节点 kind/PVC。

# R369 · Controller 心跳写盘条件化；300s 仍显著退化

> 日期：2026-12-01  
> 结果：心跳仅在 master/epoch/SyncStateSet/leaders 变化时写 `controller.json`；60s 315k，300s 仍只有 163k（无 Controller 583k）。

---

## 1. 变更

NameServer `/controller/heartbeat`：

```text
old = {master, epoch, sync_state_set, leaders}
heartbeat + elect
if old != new: save()
```

纯心跳（时间戳变化）不再写盘。

## 2. 结果

60s：

```text
sent=314,624 failed=1,024 p50=81ms p99=1,946ms
```

300s（Controller）：

```text
sent=162,816 failed=22,272 p50=141ms p99=37,058ms
```

300s（无 Controller）：

```text
sent=583,168 failed=20,992 p50=52ms p99=33,048ms
```

## 3. 判断

- 条件写盘未解决 300s 退化；
- 剩余开销不在文件写，可能在心跳连接/线程/Namesrv admin 处理；
- 无 Controller 300s 明显更好。

## 4. 验证

```text
mq-namesrv: 5 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 5. 后续

- 检查 Namesrv admin 连接/任务是否有累积；
- 心跳改为长连接或移到独立线程；
- 或默认关闭 Controller 心跳，仅显式启用。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

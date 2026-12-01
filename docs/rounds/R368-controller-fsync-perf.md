# R368 · 去掉 NameServer Controller fsync 后 60s 恢复到 310k

> 日期：2026-12-01  
> 结果：NameServer `controller.json` 每次心跳 fsync 是主要退化源；去掉后 60s 从 129k 提升到 310k。

---

## 1. 对照

| 配置 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| R371 三次 60s 中位数（含 fsync） | 129,792 | 1,024 | 226ms | 8.5s |
| 无 Controller 60s | 457,216 | 1,792 | 45ms | 1.25s |
| 去掉 NameServer fsync 60s | 310,528 | 512 | 87ms | 1.11s |

## 2. 变更

NameServer `ControllerState::save` 回退为：

```text
write(temp) -> rename
```

不再 `sync_all`。Broker 本地 Controller 状态仍保留 fsync（管理操作低频）。

## 3. 判断

- NameServer 每 5s 收到 3 broker 心跳并 fsync，阻塞 admin/route 处理；
- 去掉后恢复约 70%；
- 剩余 Controller 开销约 30%（相对无 Controller），可能来自心跳写文件/线程。

## 4. 验证

```text
mq-namesrv: 5 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 5. 后续

- 心跳持久化改为定期/变更时写入；
- 或提供内存模式开关；
- 复测 300s。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

# R327 · Raft 周期快照改为可选

> 日期：2026-11-30  
> 结果：周期快照默认关闭，通过 `MQ_RAFT_SNAPSHOT_INTERVAL_SECS` 显式开启；默认启动行为与 R325 一致，避免快照 IO 峰值干扰选举。

---

## 1. 变更

```text
MQ_RAFT_SNAPSHOT_INTERVAL_SECS=0   # 默认，关闭
MQ_RAFT_SNAPSHOT_INTERVAL_SECS=30  # 每 30s leader 触发 snapshot
```

- 仅 leader 触发；
- 开启后用于清理 `raft.log`；
- 默认关闭，保持 R325 的稳定启动路径。

## 2. 背景

R326 默认每 30s 快照后，Kiri 重启出现：

```text
timeout while requesting vote: timeout after 1.5s
```

未能区分是环境抖动还是快照 IO；因此改为可选，避免默认路径回归。

## 3. 验证

```text
mq-raft: 8 项通过
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 默认不清理 `raft.log`，长跑仍可能增长；
- 开启后的 600s 效果未验证；
- 环境变量无 CLI 参数。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```

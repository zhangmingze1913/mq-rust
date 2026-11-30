# R333 · Raft 选举超时放宽（未复测）

> 日期：2026-11-30  
> 结果：心跳 500ms→1s、选举 1.5/3s→5/10s，目标是减少 600s 压测中的 leader 抖动；Kiri WSL 磁盘丢失，未能复测。

---

## 1. 变更

```text
heartbeat_interval: 500 -> 1000
election_timeout_min: 1500 -> 5000
election_timeout_max: 3000 -> 10000
```

依据：

- R332 600s p99 371s，namesrv 路由在 broker1/2 间切换；
- 1.5s 选举在容器 CPU 饱和时过紧；
- 放宽减少无谓选举，代价是故障切换变慢。

## 2. 验证

```text
mq-raft: 8 项通过
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 3. 环境阻塞

Kiri WSL 启动失败：

```text
WSL2 ... ERROR_PATH_NOT_FOUND
ext4.vhdx
```

无法重建镜像/复测，600s 基线未更新。

## 4. 边界

- 超时仍硬编码；
- 选举变慢影响恢复时间；
- 未验证是否消除 600s 抖动。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```

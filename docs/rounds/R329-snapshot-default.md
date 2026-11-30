# R329 · Raft 快照间隔 Broker 默认参数

> 日期：2026-11-30  
> 结果：新增 `--raft-snapshot-interval-secs`（默认 30），Broker 启动时写入 `MQ_RAFT_SNAPSHOT_INTERVAL_SECS`，不再依赖外部 `-e` 注入。

---

## 1. 变更

```text
mq-broker --raft-snapshot-interval-secs 30   # 默认
```

- main 在启动 Raft 前设置环境变量；
- `MQ_RAFT_SNAPSHOT_INTERVAL_SECS=0` 可关闭；
- 与 R328 验证的 600s 配置一致。

## 2. 依据

R328 600s：

```text
sent=884,224 failed=38,656 p50=77ms p99=7.80s
```

周期快照是 600s 退化的关键修复。

## 3. 验证

```text
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 默认 30s 快照有 IO 峰值；
- 未复测默认参数镜像；
- 环境变量仍可覆盖。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```

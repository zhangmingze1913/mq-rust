# R317 · Raft 心跳/选举超时放宽

> 日期：2026-11-30  
> 结果：`mq-raft` 心跳 200ms→500ms、选举 600/1200ms→1500/3000ms，降低 4C 高负载下的心跳超时/选举抖动；性能复测仍被 Kiri smoke 阻塞。

---

## 1. 变更

```text
heartbeat_interval: 200 -> 500
election_timeout_min: 600 -> 1500
election_timeout_max: 1200 -> 3000
```

依据：

- 4C10G 600s 日志持续出现 `HeartbeatWorker ... Elapsed`；
- 200ms 心跳在容器 CPU 饱和时过紧；
- 放宽后故障切换变慢，但减少无谓选举。

## 2. 验证

```text
mq-raft: 7 项通过
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 3. 性能复测

- 重建 `mq-rust:latest`（含新超时）；
- 重启 3 broker 后 smoke 仍挂起，需手动清理残留 smoke 容器；
- 本轮未取得 4C10G 300s/600s 新数据。

## 4. 边界

- 超时仍是硬编码，不能按环境配置；
- 选举变慢会影响故障恢复时间；
- 未证明能消除 600s 失败。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

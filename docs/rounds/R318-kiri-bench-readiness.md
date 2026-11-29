# R318 · Kiri 压测脚本就绪检查与诊断

> 日期：2026-11-30  
> 结果：压测脚本增加镜像预检/自动构建、smoke 失败诊断与残留容器清理；Kiri 3 broker 仍出现 Raft vote 超时，未取得新性能数据。

---

## 1. 脚本改进

`scripts/run-kiri-bench.ps1`：

1. 仅清理 `mq-rust-test` 容器；
2. 检查 `mq-rust-test:latest`，缺失时自动构建；
3. smoke 超时后输出：
   - `docker ps` 容器状态；
   - `mq-broker-1` 最近日志；
4. 清理残留 smoke 容器后再抛错。

## 2. 环境现状

重启后：

```text
timeout while requesting vote: timeout after 1.5s when Vote 1->3
HeartbeatWorker ... Elapsed
```

broker 2/3 端口 19301 已监听，TCP 连接建立，但 Raft RPC 仍超时；smoke 不 ready。

## 3. 验证

```text
Rust workspace: 114 项通过（未改 Rust）
docs consistency: OK
```

## 4. 边界

- 脚本不修复 Raft 网络/运行时阻塞；
- 自动构建仍依赖 Kiri 内 Docker；
- 未取得 4C10G 300s/600s 新基线。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项，沿用上轮）
```

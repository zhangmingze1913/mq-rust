# R298 · Kiri 压测运行脚本

> 日期：2026-11-29  
> 结果：新增可复现的 Kiri 全链路运行脚本，自动清理旧测试容器、重启 3 broker、等待 smoke ready，再执行 MqRustFullLink。

---

## 1. 背景

近期 4C10G 600s 复测出现：

```text
sent=284,672 failed=53,504 p50=39.7s p99=370s
```

Broker 日志反复：

```text
HeartbeatWorker failed to send heartbeat: Elapsed
timeout while requesting vote
```

同时 Kiri 内 `m7s-server` 等负载反复启动，测试容器残留占用 CPU；结果不可复现。

## 2. 脚本

`scripts/run-kiri-bench.ps1`：

1. 仅清理 `mq-rust-test:latest` 的残留容器（不碰其他业务容器）；
2. 调用 `start-kiri.sh` 重启 3 broker；
3. 循环执行 smoke，直到 `RESULT received=15`；
4. 执行 `MqRustFullLink`。

用法：

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run-kiri-bench.ps1 -Seconds 60
```

## 3. 边界

- 依赖 `H:\mq\start-kiri.sh` 与 Kiri 镜像；
- 不负责停止 `kiri-k8s` / 其他业务容器；
- 超时未 ready 会直接报错，不产生假性能数据。

## 4. 质量门禁

```text
脚本仅新增，Rust workspace 104 项通过（未改 Rust）
```

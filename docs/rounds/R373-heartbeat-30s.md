# R373 · 心跳 30s 后 300s 恢复到 607k

> 日期：2026-12-01  
> 结果：Broker 心跳从 5s 调到 30s，300s 从 163k 提升到 606,720；默认值改为 30s，NameServer TTL 改为 90s。

---

## 1. 对照

| 配置 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| Controller 心跳 5s，300s | 162,816 | 22,272 | 141ms | 37.1s |
| 无 Controller，300s | 583,168 | 20,992 | 52ms | 33.0s |
| **心跳 30s，300s** | **606,720** | 18,944 | **48ms** | 43.5s |

## 2. 变更

```text
Broker --controller-heartbeat-ms 默认 30000（原 5000）
NameServer --controller-ttl-ms 默认 90000（原 10000）
```

30s 心跳大于旧 10s TTL，必须同步放大 TTL，否则 broker 会被判失活。

## 3. 判断

- 5s 心跳对长跑影响巨大，30s 后与无 Controller 持平；
- 根因仍可能是 Namesrv admin/Controller 处理在 Kiri 文件系统上的抖动；
- 30s 是可用折中，故障切换延迟相应变大。

## 4. 验证

```text
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 切换检测最长约 90s；
- 未复测 600s；
- 没有长连接/批量心跳。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

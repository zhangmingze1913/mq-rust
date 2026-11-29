# R323 · `/raft/state` 诊断 + 重复压测退化

> 日期：2026-11-30  
> 结果：Admin 新增 `/raft/state` 查看 Raft 已应用消息数；重建镜像后重复压测仍快速退化，未取得 300s 有效数据。

---

## 1. `/raft/state`

```json
{
  "initialized": true,
  "messages": 12345
}
```

- `messages` = `MessageRaft.messages().await.len()`；
- 用于观察 Raft 内存消息是否随压测无限增长；
- Raft 未初始化时 `initialized=false`。

集成测试增加断言。

## 2. 重复压测

新镜像（含 R322 Forward 重试）：

```text
60s 首次：sent=0 failed=2816（集群尚未 ready）
20s 调试：sent=8960 failed=0 p50=844ms
60s 再次：sent=10496 failed=1536 p50=2004ms p99=24.8s
```

从 249k/60s（R321）退化到 10k/60s，说明存在随运行累积的问题。

## 3. 判断

- Forward 重试解决“leader 未知立即失败”，但不能解决长稳；
- 可能累积点：
  - Raft `MessageSM.messages` 无界增长；
  - Raft 日志/快照；
  - CommitLog/CQ 文件增长；
  - 消费者重试。

## 4. 验证

```text
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- `/raft/state` 只暴露消息数；
- 未做内存/日志增长曲线；
- 300s 有效基线仍缺。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

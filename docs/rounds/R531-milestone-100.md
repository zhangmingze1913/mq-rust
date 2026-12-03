# R531 · R100 里程碑：已验证能力与剩余缺口

> 日期：2026-12-03  
> 轮次：R100  
> 代码状态：140 项测试通过；`v0.9.0-rc.1`

---

## 1. 本阶段完成的硬修复

| 项 | 轮次 | 结果 |
|---|---|---|
| bincode 无法解码 Raft 记录 | R505 | 根因修复，不再 skip/panic |
| 重启 total 缩水 | R518/R519/R521 | 连续 3 次重启 total 稳定 |
| 快照 total 丢失 | R513/R514/R516 | 快照 body 携带 total、状态锁 |
| raft.log 并发写 | R499 | 同进程写锁 |
| 跨进程写同卷 | R501/R502 | fs2 文件锁 + 测试 |
| K8s 引导 peers | R500 | 3 副本 members 正确 |
| membership 阻塞 | R508 | 重试 10s |
| 组提交长尾 | R528/R529 | 600s p99 301s→19s |
| 选举超时不可调 | R525/R526 | 环境变量，15s 下 changes=1 |

## 2. 已有能力

- RocketMQ 4.9.8 Remoting / Java SDK 兼容；
- CommitLog/CQ/IndexFile/msg_index/事务/延迟/重试/DLQ；
- Raft 3 副本、动态 add/remove、快照、持久化；
- 轨迹时间分页、Raft RPC `MQB2` LZ4；
- K8s StatefulSet、kind 单节点扩缩容；
- 指标/管理端点/审计日志。

## 3. 仍缺

- 稳定 5 万 TPS：未达成，硬件/环境受限，不宣称；
- 长跑 600s 仍会出现 14k–26k 失败与 p99 秒级；
- 快照尾部 `messages` 与 `total_messages` 语义需文档化；
- kind 多节点/PVC 未复验；
- 安全 purge 策略未做；
- 1.0 未发布；
- `MQ_COMMIT_COALESCE_MAX` 1024/2048/4096 受控对比未完成（本轮冷启动客户端卡住）。

## 4. 质量

```text
workspace: 140 项通过
docs consistency: OK
```

## 5. 下一步优先级

1. 修复 600s 失败（超时/重试）；
2. 受控对比 `MQ_COMMIT_COALESCE_MAX`（1024/2048/4096）；
3. kind 重启复验；
4. 安全 purge；
5. 更新 1.0 差距清单。

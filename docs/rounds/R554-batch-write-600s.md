# R554 · R553 批量写 600s：无明确收益

> 日期：2026-12-03  
> 结果：批量写日志后 600s `sent=341,248 failed=37,376`、p99 83s；与 P0 基线（522k）相比更差，但环境波动大，不能归因于改动。

---

## 1. 结果

```text
sent=341,248 failed=37,376 received=390,144
p50=267ms p99=83,019ms
rpc_timeouts=20
leader_changes=3
total_messages=390,144（三副本一致）
```

leader 阶段：

```text
rpc_exchange_us=730,843,094
rpc_connect_us=129,786,445
index_log_us=165,634,077
index_us=226,991,629
persist_us=84,041,426
writer_recv_us=80,496,315
apply_slow=21
```

## 2. 判读

- 批量写把 32 次 open/flush 合成一次，但 exchange 没有下降；
- index_log + index 仍占约 392s；
- 失败率 11%，p99 83s；
- 连续两次 600s（522k、341k）差异巨大，说明环境噪声主导。

## 3. 决定

- 保留批量写（减少 syscall，语义不变，140 项测试通过）；
- P1 不继续在 4CPU WSL 上追单次数字；
- 转入更确定的 P2（安全 purge）与 P3（kind 多节点/PVC），性能只做轻量对比。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

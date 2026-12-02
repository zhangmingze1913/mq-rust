# R492 · writer 等待分段实测：recv 25.8M，write 仅 3.1M

> 日期：2026-12-03  
> 结果：60s 发送 297,216，p50 52ms；leader `writer_recv_us=25.8M`、`writer_write_us=3.1M`、`writer_send_us=0.13M`，等待主要在 writer 线程处理/调度，而非磁盘或编码。

---

## 1. 结果

```text
sent=291,072
failed=3,584
received=297,216
p50=52ms
p99=10,949ms
```

## 2. writer 分段（leader）

| 段 | µs |
|---|---|
| writer_send | 130,212 |
| writer_recv | 25,813,850 |
| writer_encode | 139,222 |
| writer_write | 3,139,922 |
| persist 总 | 25,971,077 |

- `recv - (encode+write) ≈ 22.5M`；
- 发送入队几乎为零；
- 编码可忽略；
- CommitLog 写 3.1M；
- 其余是 writer 线程处理/调度/回复。

## 3. 判断

- persist 的瓶颈不是磁盘写，也不是编码；
- writer 线程与 apply 线程的交接/调度占主导；
- 与 R491 的预期一致：`writer_recv_us` 高；
- 需要专用 CPU 或减少线程切换，才能验证真实写盘上限。

## 4. 后续

- 固定 CPU/绑核复测；
- 评估 writer 线程忙轮询或批量回复；
- 与无 group-commit 路径对比。

## 5. 质量门禁

```text
workspace: 138 项通过（代码未变）
```

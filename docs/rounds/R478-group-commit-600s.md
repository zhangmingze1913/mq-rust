# R478 · group-commit 600s：129k，p99 322s，index_log 180M+

> 日期：2026-12-02  
> 结果：开启 group-commit 后 600s 仅 129,536，p99 322s；长跑中 index_log 累计 180–196M，leader 切换并出现严重写停顿。

---

## 1. 结果

```text
sent=129,536
failed=25,088
received=143,616
p50=120ms
p99=322,445ms
seconds=600
```

## 2. 分段（累计）

| broker | apply | persist | encode | write | index_log | index_maps |
|---|---|---|---|---|---|---|
| broker-1 | 291.2M | 24.0M | 0.22M | 6.68M | 180.7M | 54.2M |
| broker-2 | 239.6M | 21.7M | 0.19M | 7.91M | 180.9M | 16.3M |
| broker-3 | 402.9M | 26.3M | 0.19M | 7.08M | 196.1M | 165.5M |

- leader 在 600s 内从 broker-1 切到 broker-3；
- `index_log` 约 490µs/条，`index_maps` 在 broker-3 达 447µs/条；
- `writer_write` 仅 6.7–7.9M，persist 主要仍不是写盘；
- `/data` 347M，raft.log 152M。

## 3. 判断

- 60s 的 221k / p99 940ms 不能外推到 600s；
- 长跑中 index_log / index_maps 的停顿主导 p99；
- 环境磁盘仍是最大不确定因素；
- group-commit 本身未见回归，但没有稳定收益证据。

## 4. 后续

- 在稳定磁盘上复测；
- index_log 异步化/关闭做长跑对比；
- 增加 leader 切换计数与停顿原因日志。

## 5. 质量门禁

```text
workspace: 136 项通过（代码未变）
```

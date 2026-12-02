# R475 · msg_index 查询仅 779 次/1.7ms，排除读锁竞争

> 日期：2026-12-02  
> 结果：60s 发送 199,424，leader `msg_index_queries=779`、总耗时 1,762µs；leader `index_maps` 与 follower 接近，此前的 maps 偏斜是环境抖动。

---

## 1. 结果

```text
sent=199,424
failed=0
received=199,424
p50=117ms
p99=1,835ms
```

## 2. 分段

| broker | apply | persist | register | maps | index_log | index_file |
|---|---|---|---|---|---|---|
| broker-1 | 15.9M | 8.24M | 1.77M | 1.13M | 1.62M | 0.99M |
| broker-2 | 16.4M | 10.4M | 1.18M | 1.50M | 0.77M | 0.87M |
| broker-3 | 18.1M | 10.6M | 1.80M | 1.19M | 0.86M | 1.04M |

`msg_index_queries`：

```text
broker-1: 779 次, 1,762µs
broker-2: 0
broker-3: 0
```

## 3. 判断

- 只有 leader 响应 message_by_id 查询，共 779 次；
- 总耗时 1.7ms，对 apply 影响可忽略；
- R462/R469 的 leader maps 7.3M 不是查询锁竞争，是环境抖动；
- 本轮的 maps 已与 follower 接近。

## 4. 结论

- 放弃 msg_index 读写锁拆分；
- 后续优化应集中 persist/index_log 的磁盘写，而非读锁。

## 5. 质量门禁

```text
workspace: 136 项通过（代码未变）
```

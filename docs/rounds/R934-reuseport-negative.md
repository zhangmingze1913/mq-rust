# R934 · SO_REUSEPORT 多 listener（负结果，已回退）

> 日期：2026-12-08
> 目标：tokio accept 并发调优
> 结果：`MQ_ACCEPT_SHARDS=4`（SO_REUSEPORT 多 listener + 每 listener 独立 accept 任务）相对单 listener **-1.5%（中位）**，已回退。

---

## 1. 实现（已回退）

- `build_listener` 支持 `SO_REUSEPORT`；`MQ_ACCEPT_SHARDS=N`（1–16）创建 N 个监听同一地址的 socket；
- 每个 listener 一个 `accept_loop` 任务，连接仍各自 `spawn` 处理。

## 2. A/B（release、3 对、异步 4 线程）

| 对 | shards=4 | shards=1 |
|---|---|---|
| 1 | 15,773 | 14,695 |
| 2 | 15,408 | 16,313 |
| 3 | 15,140 | 15,649 |
| 中位 | 15,408 | **15,649** |

-1.5%，方向不一致；本负载只有 4 条连接，内核分发几乎无收益，额外 listener 任务反而增加微小开销。

## 3. 结论

- 保留**单 listener**（backlog 4096 + REUSEADDR，R931）；
- 放弃 accept 分片；多连接/超高连接数场景可再评估，但当前证据不支持默认开启。

## 4. 验证

回退后 = R933 提交态（341 项测试；R933 的 quick 全绿）。本轮仅文档提交。

## 5. 下一步

- R935：`TCP_FASTOPEN` 服务端可行性（需 setsockopt，客户端 4.9.8 是否发 TFO cookie 未知）——先做客户端侧探测；
- 或评估 `SO_BUSY_POLL`（需要内核支持与权限）。

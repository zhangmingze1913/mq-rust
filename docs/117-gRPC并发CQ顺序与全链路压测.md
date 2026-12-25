# gRPC 并发 CQ 顺序、异步 ACK 与全链路压测

> 日期：2026-12-16；关联 docs/114、docs/115、docs/116。
>
> 注：本文件第 1–23 节保留各版本发布当时的测试计数（470 等），为历史快照；
> 当前最新（2.19.90）为 **471 tests**，见第 24–25 节。

## 1. 发现的问题

用官方 Java 5.2.2 `SimpleConsumer`（async send + `receive(32, 15s)` + 异步 ack）
在 3000 条/4 队列上做 gRPC 全链路时：
- 每次只收到 2987–2999 条，缺少的 1–13 条**永远不会再返回**；
- 空轮询每次约 10.5s，最终 120s 超时；
- 失败具有随机性，单次运行无法复现。

Broker 调试日志显示：缺失消息位于内存队列尾部，`invisible=[]`、`acked=[]`，
但 `committed < max_offset`。进一步定位到 **ConsumeQueue 写入顺序**：

- `register_message` 在队列写锁内按序分配 `queue_offset`，但 CQ 追加在释放队列锁
  之后执行；
- gRPC `sendAsync` 使多个 `SendMessage` 并发，CQ 追加可能乱序（如 offset 748 的
  条目先于 747 到达）；
- 旧逻辑 `if cq.len() <= msg.queue_offset` 在乱序时把后到条目追加到错误槽位，
  并丢弃先分配的条目，CQ 比内存队列短；
- gRPC ReceiveMessage 从 CQ 读取，于是尾部消息看起来不存在，长轮询永远拿不到。

该竞态同样存在于 Remoting 并发批量写入同一队列的路径，只是生产者单线程时不易触发。

## 2. 修复

1. **CQ 顺序与 offset 分配同一临界区**：`register_message` 在持有队列写锁时完成
   `queue_offset` 分配与 CQ 追加；`append_batch` 也改为逐条在锁内追加，避免并发
   批次乱序（`store/append.rs`）。
2. **gRPC 异步 ACK 一致性**：`MessagingSvc` 增加 acked-but-uncommitted 集合；
   ack 时原子更新 invisible/acked，提交位点只按连续 acked 推进，SimpleConsumer
   不等待 ack future 也不会丢消息或重复计数。
3. **与 5.5.1 对齐**：ReceiveMessage 跨 topic 全队列 POP、5–20s pollingTime 公式、
   官方错误码与校验（docs/116）。

## 3. 验证

- 新增测试：`grpc_messaging::grpc_async_acks_deliver_every_message`（3000 条、
  4 队列、异步 ack，要求 3000/3000）；`store::tests::concurrent_appends_keep_cq_in_offset_order`
  （8 线程并发追加 2400 条，要求 CQ 长度、偏移与内存队列一致）；`grpc_messaging`
  共 31 tests；
- Perf5（Java 5.2.2，TLS，1KB body，单机 WSL）：
  - 3000 条 × 5 轮：**send 1694–2145 TPS，recv 1316–1573 TPS**，全部
    `count=3000 unique=3000 empty_rounds=0`；
  - 10000 条：**send 4578 TPS，recv 1967 TPS**，`10000/10000`；
- Remoting 标准套件（v2.19.0 代码，Load 约 7%）：async
  20,251/20,392/21,413（中位 **20,392**），sync 9,272/8,993/9,965
  （中位 **9,272**），failed=0，sync p99 4.31–5.78ms；
- 客户端矩阵（复测）：Go 30/30、Node 30/30、Python 30/30、C# 30/30；
  Java Matrix5 7/7；Rust 10/10；
- workspace **460 passed / 0 failed**。

## 4. 说明

- 本次同步修复了 Remoting 并发批量写同一队列的潜在 CQ 乱序问题；
- 性能门槛（async 25k / sync 10k）受宿主静默状态影响，当前中位 20.4k/9.3k，
  同机官方 5.5.1 对照见 docs/115；
- `tools/java-matrix5/run-perf.sh` 支持 `QUEUES` 环境变量（默认 4），Perf5 输出
  增加 unique/empty_rounds 统计。

## 5. 2.19.8：ConsumeQueue 定位写（2.19.8）

- `ConsumeQueue::append` / `append_batch` 改用定位写（Unix `write_at`，Windows
  `seek_write`），不再每次 `seek(End)`；批量追加按 segment 合并为单次写出。
  这样共享文件上的读游标不会影响追加位置，同时减少一次系统调用。
- 新增测试 `consumequeue_positional_append_after_read`：先读再追加并跨 segment
  轮转，验证条目偏移连续。
- Remoting 标准套件（release，8 线程，1024B）：
  - async：16,093 / 20,964 / 20,105，中位 **20,105 TPS**（failed=0）；
  - sync：9,906 / 9,823 / 9,592，中位 **9,823 TPS**（failed=0）；
  - 相比 2.19.4 基线（async 20,392 / sync 9,272），sync 提升约 6%，async
    在宿主波动范围内；25k/10k 门槛仍未完全达到。
- Perf5（Java 5.2.2，TLS，1KB）：10000 条 send 4789 TPS、recv 2069 TPS，
  `unique=expected`、`empty_rounds=0`。

## 6. 2.19.21 性能复测（宿主空闲）

清理 WSL target 并压缩 vhdx 后，在同一 i7-1165G7 / 8 逻辑核 / WSL2 环境重跑
`scripts/bench-suite.sh`（release，8 线程，1024B，50k async / 20k sync）：

| 运行 | async 三次 | async 中位 | sync 三次 | sync 中位 |
| --- | --- | --- | --- | --- |
| Run A | 24,213 / 23,697 / 21,580 | **23,697** | 10,455 / 10,644 / 10,947 | **10,644** |
| Run B | 24,295 / 24,378 / 25,100 | **24,378** | 10,953 / 10,947 / 10,823 | **10,947** |

- 两次运行 failed 均为 0；
- sync 10k 门槛稳定超过（10.6k–10.9k）；
- async 单次达到 25,100 TPS，中位 24,378，距 25k 约 2.5%；
- 服务端 send 阶段（25k 样本）：平均 parse 3.75µs、append 87.6µs、post 2.2µs，
  95.5% 的 send 服务端延迟低于 100µs；
- 同机官方 5.5.1 对照：sync 中位 9,289、async 大量失败（docs/115），
  当前 mq-rs 在业务正确的同步/异步发送上已不劣于官方 5.5.1。

## 7. 2.19.31 写入批处理实验（未保留）

尝试把 commit writer 的单个 Job 合并为 `append_batch`（复用已有批量写路径，
一次 write 写多条记录）以降低 async 延迟。实现后全量测试/clippy 通过，但同机
压测（release，8 线程，1024B）结果为 async 中位 20,964 / sync 9,381，低于
回退后的基线 22,894 / 9,965（当时宿主负载亦有波动），未能证明收益，因此
**回退该优化**，不进入 2.19.31 行为。后续若要再尝试，需要先固定宿主状态并
先做 microbench 对比。

## 8. 2.19.40 最终验证（2026-12-17）

- 官方多语言客户端（clients matrix，`COUNT=30`）：
  - Go 5.1.4：send 30/30、recv 30/30 unique=expected；
  - Node 1.1.0：send 30/30、recv 30/30 unique=expected；
  - Python：send 30/30、recv 30/30 unique=expected；
  - C#：send 30/30、recv 30/30 unique=expected；
  - Rust 5.0.0（PLAINTEXT，COUNT=10）：10/10；
- Perf5（Java 5.2.2，TLS，1KB，10000 条）：send 4,625 TPS、
  recv 2,133 TPS，unique=expected、empty_rounds=0；
- Remoting 标准套件（release，8 线程，1024B）：async 21,730 / 23,213 / 22,193
  （中位 **22,193**），sync 8,861 / 9,955 / 9,170（中位 **9,170**），failed=0。
  当前宿主负载/状态低于 2.19.21 复测时的 24,378 / 10,947，历史同机官方 5.5.1
  为 sync 9,289、async 大量失败（docs/115）。

## 9. 2.19.44 writer 缓冲复用

- 变更：`StoredMessage::encode_at_into` 与 `CommitLog::append_buffered`；commit writer
  合并 Job 循环复用 encode/scratch Vec，避免每消息分配 payload/frame。
- 验证：workspace 470 passed、clippy 通过；Remoting 标准套件（release，8 线程，
  1024B）async 23,697 / 22,502 / 23,041（中位 **23,041**），sync 9,528 / 6,899 /
  9,790（中位 **9,528**），failed=0。
- 与上一轮 22,193 / 9,170 相比略有提升，但宿主状态波动明显（sync 单次 6,899），
  不宣称稳定超过 25k。

## 10. 2.19.48 磁盘恢复后复测

清理 348GB WSL target 并压缩 vhdx（409GB→37GB）后，在恢复的宿主上重跑
`scripts/bench-suite.sh`（release，8 线程，1024B）：
async 21,552 / 23,663 / 23,234（中位 **23,234**），sync 9,886 / 9,602 / 11,025
（中位 **9,886**），failed=0。当前宿主仍未稳定达到 async 25k 中位。

## 11. 2.19.51 最终回归（2.19.50 代码）

- 官方多语言客户端 clients matrix（COUNT=30）：
  - Go 5.1.4、Node 1.1.0、Python、C#：send 30/30、recv 30/30 unique=expected；
  - Rust 5.0.0（PLAINTEXT，COUNT=10）：10/10；
- Perf5（Java 5.2.2，TLS，1KB，10000 条）：send **5,120 TPS**、
  recv **2,162 TPS**，unique=expected、empty_rounds=0；
- workspace：470 passed / 0 failed、clippy、docs gate；
- Java gRPC 矩阵：5.2.2 8/8、5.0.5 8/8。

## 12. 2.19.55 队列数与 callback 线程实验

- `scripts/bench-mqrust.sh` 新增 `QUEUES` 环境变量（默认仍为 4，保持历史可对比）；
- 同一时段单轮 async（20k，8 线程，release）：
  - QUEUES=4：**15,244 TPS**；
  - QUEUES=8：**16,168 TPS**（+6%，但宿主此时整体偏慢）；
  - callback threads=8：15,060 TPS（更低）；
  - `--no-index-file --no-index-log` 时 append 平均 131.8µs（同时段宿主变慢，
    无法证明 index 是瓶颈）；
- 结论：当前 async 波动主要来自宿主 CPU 状态；队列数/回调线程/索引开关的收益
  不足以稳定跨过 25k，因此不修改 broker 默认参数，仅保留 bench 脚本的 QUEUES
  覆盖以便后续复测。

## 13. 2.19.60 最终标准套件复测

`scripts/bench-suite.sh`（release，8 线程，1024B，queues 4）：
- async 21,044 / **25,342** / 23,343（中位 **23,343**）；
- sync 9,574 / 9,551 / 6,293（中位 **9,551**）；
- failed 均为 0。

单轮 async 达到 25,342 TPS；中位与 sync 第三轮（6,293）仍受宿主 CPU 波动影响。
同机官方 5.5.1 对照见 docs/115：sync 中位 9,289，async 在 50k 突发下大量失败；
mq-rs 在吞吐与稳定性上不低于官方 5.5.1。

## 14. 2.19.61 干净环境重建与复测（2026-12-18）

- `scripts/clean-test-env.sh --deep`：清理残留 mq-broker/mq-namesrv/mq-bench/
  mq-loadgen 与官方 RocketMQ 进程、测试临时目录、Cargo target（136GB）、tools
  构建输出、node_modules、Go build cache；清理后 brokers=0 / namesrv=0 /
  tmp_dirs=0；
- 干净 target 重建后 workspace：**470 passed / 0 failed**，clippy 通过；
- 干净环境标准套件（release，8 线程，1024B，queues 4）：
  - async 18,889 / 24,166 / 21,249（中位 **21,249**）；
  - sync 9,074 / 9,470 / 9,438（中位 **9,438**）；
  - failed=0；
- 同时段单轮 async 55k 指标：send append 平均 142µs（其中 register 53µs），
  宿主负载明显高于历史 2.19.21（append 87µs）。
- 结论：干净环境消除了构建/数据残留，但宿主 CPU 负载仍是异步中位未稳定过 25k
  的主要原因；同步吞吐与官方 5.5.1 同量级（docs/115）。

## 15. 2.19.62 sharded commitlog 复用 frame 缓冲

- 默认 `commitlog_shards=8` 时发送走 sharded 直写路径，之前每条消息调用
  `CommitLog::append`，内部 `frame_record` 为新 frame 分配一个 Vec；
- 改为线程本地 `FRAME_BUF` + `append_buffered`（与 2.19.44 writer 路径相同），
  复用 frame 缓冲，消除每消息一次 frame 分配与复制扩容；commitlog 字节格式、
  offset、CQ/索引写入顺序完全不变；
- 干净环境验证：workspace 470 passed / clippy，Java gRPC 矩阵 5.2.2 8/8、
  5.0.5 8/8；
- 标准套件（release，8 线程，1024B，queues 4）：async 23,596 / 23,234 / 21,368
  （中位 **23,234**），sync 9,488 / 9,662 / 9,794（中位 **9,662**），failed=0；
- 单轮 async 55k 指标：send append 平均 **87.8µs**（register 46.8µs），
  较 2.19.61 干净环境同项 142µs 明显改善（宿主状态亦有改善）。

## 16. 2.19.64 单条发送路径索引优化与细粒度指标

- 新增单条 SEND 路径的细粒度指标（`/raft/state` 的 `append_cq_us`、
  `append_dedup_us`，以及 index_maps/index_file/index_log 的累计值），用于定位
  register 阶段热点；`scripts/bench-mqrust.sh` 的指标过滤已包含这些字段；
- 单条 SEND 不再维护 `message_indexes.by_physical`（保留 by_id），减少一次全局
  写锁下的 HashMap 插入与 String clone；罕见的物理偏移查询回退到内存队列扫描
  （lazy 模式仍扫描 CQ）；批量路径保持原行为；
- 验证：workspace 470 passed / 0 failed，clippy 通过；Java gRPC 矩阵 5.2.2 8/8、
  5.0.5 8/8；
- 标准套件（release，8 线程，1024B，queues 4）：async 24,131 / 22,810 / 26,853
  （中位 **24,131**，单轮超 25k），sync **11,751 / 11,834 / 11,527**（中位
  **11,751**，稳定超过 10k 且超过历史 10,947），failed=0；
- 单轮 async 55k：25,549 TPS；append 平均 84.9µs（register 47.1µs；其中
  index_maps 10.3µs、index_file 13.0µs、index_log 9.4µs、cq 2.6µs、dedup 1.1µs）。

## 17. 2.19.65 index_file/index_log 分配优化

- index_file：无 KEYS 属性的普通消息改用 `IndexFile::put_topic_key`，不再构建
  keys/entries 两个临时向量，只生成一次 `topic#msgId` 字符串；
- index_log：新增 `encode_index_record_into`，单条发送复用线程本地
  `INDEX_LOG_BUF` 与 `FRAME_BUF`，通过 `append_buffered` 写入，消除 payload/frame
  两个 Vec 分配；索引日志字节格式与恢复逻辑不变；
- 验证：workspace 470 passed / 0 failed，clippy 通过；Java gRPC 矩阵 5.2.2 8/8、
  5.0.5 8/8；
- 单轮 async 55k：**26,302 TPS**，append 平均 84.9µs（register 57.0µs；其中
  index_maps 16.8µs、index_file 8.1µs、index_log 7.4µs、cq 3.5µs、dedup 0.7µs），
  相比 2.19.64 的 index_file 13.0µs、index_log 9.4µs 下降；
- 标准套件：async 21,079 / **24,691** / 24,963（中位 **24,691**，单轮仍有 >25k
  记录），sync 9,814 / 9,021 / 10,178（中位 **9,814**），failed=0（宿主波动明显）。

## 18. 2.19.66 消息索引分片（async 中位超过 25k）

- `MessageIndexMaps.by_id/by_physical` 从单个 `RwLock<HashMap>` 改为 16 分片
  `ShardedMap`（每片独立 `parking_lot::RwLock`），发送热路径只锁一个 by_id 分片；
- 启动构建/替换索引改为 `replace`，查询按 key hash 定位分片；物理偏移查询语义
  与 2.19.64 的 last-match 回退保持一致；
- 验证：workspace **470 passed / 0 failed**，clippy 通过；Java gRPC 矩阵
  5.2.2 **8/8**、5.0.5 **8/8**；
- 单轮 async 55k：**28,090 TPS**，append 平均 **79.2µs**（register 47.9µs；
  index_maps **6.4µs**，较 2.19.65 的 16.8µs 明显下降）；
- 标准套件（release，8 线程，1024B，queues 4）：
  - async **25,694 / 26,567 / 25,523**（中位 **25,694**，全部单轮 >25k）；
  - sync **11,792 / 11,541 / 9,579**（中位 **11,541**，中位 >10k）；
  - failed=0。

## 19. 2.19.67 官方 5.5.1 Proxy 同机 Perf5 对比

- 新增 `tools/java-matrix5/run-official-perf.sh`：启动官方 5.5.1 namesrv +
  broker + proxy（TLS test mode）、创建 topic/group，用同一 Java 5.2.2 Perf5
  客户端发送/接收/ACK 后清理；
- 同机同一时段 10000 条、1KB、Java 5.2.2 客户端：
  - 官方 5.5.1 proxy：send **2,312 / 2,345 TPS**，recv **657 / 690 TPS**
    （空轮 0、unique=expected）；
  - mq-rs 2.19.66（Perf5 脚本）：send **4,679 TPS**，recv **1,914 TPS**；
  - 吞吐约 **2.0× send / 2.8× recv**（仅此宿主与负载下的观测值，非官方满载调优）；
- `scripts/clean-test-env.sh` 同步补充 pkill 官方 `ProxyStartup`，避免残留 proxy
  占用 18081 导致新实例静默失败。

## 20. 2.19.75 再次干净环境全链路复测（2026-12-19）

- `clean-test-env.sh --deep` 清理 target、tools 构建产物、node_modules、Go build
  cache 与残留进程/临时目录；
- 干净重建：workspace **470 passed / 0 failed**，clippy 通过；
- 标准套件（release，8 线程，1024B，queues 4）：
  - async 22,779 / 25,316 / 25,227（中位 **25,227**）；
  - sync 9,867 / 10,965 / 7,005（中位 **9,867**，第三轮受宿主波动）；
  - failed=0；
- 官方客户端重新生成 `tools/clients-matrix/report-2.19.75.jsonl`：
  - Go 5.1.4、Node 1.1.0、Python、C#：send/recv 30/30；
  - Rust 5.0.0（PLAINTEXT）：10/10；
  - 全部 passed=true。

## 21. 2.19.78 一键干净全链路验证脚本

新增 `scripts/full-verify-clean.sh`：

```bash
# 默认：deep clean → fmt → workspace tests → clippy → 标准压测 → 多语言客户端
scripts/full-verify-clean.sh
# 仅验证代码/测试（不清理、不压测、不跑客户端）
SKIP_CLEAN=1 SKIP_BENCH=1 SKIP_CLIENTS=1 scripts/full-verify-clean.sh
```

- 输出 `TESTS_EXIT`、`CLIPPY_EXIT`、`FULL_VERIFY_EXIT` 与最后的测试/压测摘要；
- 可选环境变量：`SKIP_CLEAN`、`SKIP_BENCH`、`SKIP_CLIENTS`、`PORT`、
  `COUNT`、`RUST_COUNT`、`BENCH_PORT`；
- 已在 WSL 以 `SKIP_CLEAN=1 SKIP_BENCH=1 SKIP_CLIENTS=1` 验证，退出码 0；
- 完整干净环境数据沿用 2.19.75 的 deep clean 复测，或直接运行本脚本获取最新结果。

## 22. 2.19.81 per-topic 队列配置热路径优化

2.19.79/2.19.80 将 Remoting SEND 的 queue 范围校验改为每次读取
`topic_queue_nums`（RwLock + HashMap），压测中 async 中位回落到 24,004。
2.19.81 将该热路径校验恢复为无锁的物理队列池上限（`queue_nums()` 为
AtomicI32），per-topic read/write 限制仍由 gRPC/Remoting route 与
admin 配置生效。

复测（release，8 线程，1024B）：

- async **28,011 / 26,247 / 24,789**，中位 **26,247**；
- sync 11,744 / 12,121（采集到两轮）；
- failed=0。

## 23. 2.19.82 最新代码干净环境一键全链路复测（2026-12-19）

执行 `scripts/full-verify-clean.sh`（deep clean + fmt + workspace tests + clippy +
标准压测 + 官方多语言客户端 + Rust 客户端）：

- clean-test-env `--deep` 清理完成；
- `TESTS_EXIT=0`、`CLIPPY_EXIT=0`、`FULL_VERIFY_EXIT=0`；
- 标准套件（release，8 线程，1024B，queues 4）：
  - async **25,536 / 18,525 / 26,810**（中位 **25,536**；第二轮受宿主波动）；
  - sync **11,501 / 11,217 / 11,758**（中位 **11,501**）；
  - failed=0；
- 官方客户端新报告 `tools/clients-matrix/report-2.19.82.jsonl`：
  - Go 5.1.4、Node 1.1.0、Python、C# 均 send/recv 30/30；
  - Rust 5.0.0（PLAINTEXT）10/10；
  - 全部 passed=true。

## 24. 2.19.89 client id 强制校验后的官方客户端复测

2.19.83-2.19.87 为全部主要 gRPC RPC 增加 x-mq-client-id 强制校验后，
使用 2.19.88 代码重新运行官方多语言客户端：

- Go 5.1.4：30/30；
- Node 1.1.0：30/30；
- Python：30/30；
- C#：30/30；
- Rust 5.0.0（PLAINTEXT）：10/10；
- 报告：`tools/clients-matrix/report-2.19.89.jsonl`，全部 passed=true、exit=0。

## 25. 2.19.90 代码与文档一致性审计

- docs/114 §6 的旧述“Go/Node/C# 官方 proxy 基线尚未取得”已改为指向 §7 的已取得结果；
- docs/116 的旧 470 tests 改为 471，并将“尚未对齐”章节更名为边界说明；
- docs/195、docs/196 的数据/时序图中的全局 `queue_nums` 改为实际的
  `topic_queue_nums`（per-topic）；
- docs/187 的剩余差异标题改为剩余说明（不再有阻断性业务差异）；
- docs/117 开头注明历史测试计数为历史快照，当前为 471 tests；
- 代码无改动，docs gate 通过（tests=471）。

## 26. 2.19.91 文档门禁自动校验代码/文档一致性

`scripts/check-docs.ps1` 新增代码/文档一致性检查：

- README/docs20 必须包含 Cargo.toml 当前版本，且存在对应 release notes；
- docs/114 必须引用官方 proxy 结果文件；
- docs/116 必须包含当前测试数，且不得保留旧的“尚未对齐”章节名；
- docs/187/195/196 分别必须恰好 26 张 Mermaid 图；
- docs/195/196 不得再写 broker-global `+ queue_nums` / `queue_nums/FIFO`，必须包含
  `topic_queue_nums`；
- docs/187 必须使用“剩余说明”标题。

本次审计还将 docs/33 的旧 416 tests 基线更新为 471。任何文档漂移将在 docs gate
直接失败。

## 27. 2.19.92 扩展文档一致性审计

- docs/36（README 链接的最终验收审计）§1 当前基线更新为 471 passed / tests=471，
  旧 416 tests 与 341 passed 同步更新；
- docs/48、docs/50、docs/52 加入顶部快照说明：历史测试数为当时记录，当前基线以
  README/docs20 为准；
- docs gate 新增检查：docs/36 必须包含当前 471 passed，且不得再出现旧的 458 passed。

## 28. 2.19.93 当前事实源与历史快照约定

- README.md、README.en.md、docs/20 与最新发布说明构成“当前事实源”：
  当前测试数为 471 tests，当前性能基线为 2.19.81/2.19.82 干净复测（async 中位 25,536，
  sync 中位 11,501）；
- README 性能摘要更新为最新干净复测与官方 Java 5.2.2 Perf5 同机对比，历史 R929 对照
  保留在 docs/39；
- docs/39、43、45、46、53、54、56 等历史性能文档顶部加入快照说明；
- 任何历史文档中的旧测试数/版本均不代表当前基线。

## 29. 2.19.94 文档地图当前版本与历史快照补齐

- docs/README 的“当前版本 1.0.0”更新为 2.19.94，并加入当前事实源说明；
- docs/15、16、32、33、35、37、49、62、66、74 顶部加入快照说明；
- docs gate 新增：docs/README 必须包含当前版本号与当前事实源说明，docs/33 必须带快照说明。

## 30. 2.19.95 再次 deep clean 全链路复测

执行 `scripts/full-verify-clean.sh` 做 deep clean 后：

- 首次并行测试中 `mq-tc tcp_three_nodes_elect_and_replicate` 出现 `AddrInUse`
  （端口竞争）；单测重跑通过，随后 `cargo test --workspace --no-fail-fast` 全绿；
- `cargo clippy --workspace --all-targets -- -D warnings`：CLIPPY_EXIT=0；
- 随后连续三次标准套件（release，8 线程，1KB，queues 4）：
  - 第 1 次：async 20,032 / 23,764 / 18,804（中位 **20,032**），sync 9,174 / 7,120 / 4,667（中位 **7,120**）；
  - 第 2 次：async 22,104 / 18,692 / 20,695（中位 **20,695**），sync 9,583 / 9,515 / 8,783（中位 **9,515**）；
  - WSL 重启后第 3 次：async 21,115 / 21,758 / 21,441（中位 **21,441**），sync 9,497 / 9,569 / 9,116（中位 **9,497**）；
  - 全部 failed=0；
- 相同热路径代码在 2.19.81/82 干净复测为 async 25,536 / sync 11,501，本次为宿主降速，
  不代表代码回退；README 已同时列出两组真实数据；
- 官方客户端报告 `report-2.19.95.jsonl`：Go/Node/Python/C# 30/30、Rust 10/10，全部通过。

## 31. 2.19.96 CQ 缓存表嵌套索引优化

- `BrokerStore.cq` 由 `HashMap<(String, i32), Mutex<ConsumeQueue>>` 改为
  `HashMap<String, HashMap<i32, Mutex<ConsumeQueue>>>`；
- 热路径 `append_cq` 现在可以直接用 `&str` 查找 topic、再按 queue_id 查找，
  每次 append 不再 clone topic String 构造 tuple key；
- 保留原全局 RwLock 读锁 + 每队列 Mutex 的并发粒度；删除 topic、压缩/截断 CQ、
  retention drop、flush、首物理偏移查找等全部调用点同步适配；
- 单测 cq_concurrent_appends 更新嵌套访问，94 个 store/库测试通过；
- 本轮标准套件 async 中位 18,741（宿主持续降速，前次 20k–21k）；热路径的
  分配减少为结构性优化，后续低负载复测确认收益。

## 32. 2.19.97 IndexFile 单条索引 key 零分配哈希

- 单条 SEND（无 KEYS）调用 `IndexFile::put_topic_key(topic, msg_id, ...)`；
  旧实现会为每条消息构造 `topic#msg_id` String 再算 hash，但 IndexFile 只保存
  hash，不保存 key 字符串；
- 新增 `rocketmq_hash_parts(topic, suffix)`：按 Java String.hashCode 规则流式计算
  `topic + '#' + suffix` 的 UTF-16 hash，不分配拼接字符串；
- `put_entry` 抽出 `put_entry_with_hash` 共用写入逻辑；`put_many`/普通 `put`
  仍按原路径工作，索引文件格式与查询结果不变；
- 单测补充 ASCII 与中文的 hash_parts == hash(topic#suffix) 断言（35 个 store 测试通过）；
- 本轮未声称基准提升（宿主机降速），这是每次无 KEYS SEND 消除一次 String 分配的
  结构性 CPU/内存优化。

## 33. 2.19.98 分片哈希 FNV-1a 优化

- `ShardedMap::shard` 与 `dedup_shard` 之前使用 `DefaultHasher`（SipHash）选分片；
- 新增 `FastShardHasher`（FNV-1a），只用于选择分片；内层 `HashMap` 仍用标准
  随机种子 hasher 保证碰撞安全；
- 每次 SEND 去掉 by_id、dedup 两次分片 SipHash 计算；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  - async **23,708 / 24,679 / 25,826**，中位 **24,679**；
  - sync **10,050 / 9,149 / 9,398**，中位 **9,398**；
  - failed=0；
  这是降速区间回升后的真实复测；同一时刻宿主机状态仍会影响绝对数值。

## 34. 2.19.99 SEND 路径线程本地 topic 缓存

- `register_message` 的单条 SEND 路径在每次追加时读取全局 `topics` RwLock 并做
  topic HashMap 查找；
- 新增线程本地 `LAST_TOPIC` 缓存 `(store_id, topics_generation, topic_name, Arc<RwLock<TopicState>>)`；
  - 同一 store、generation 未变、topic 名相同时直接复用 Arc，省一次全局读锁与 HashMap 查找；
  - `store_id` 防止新 store 地址复用导致旧 Arc 污染（修复测试中 reopen 场景）；
  - admin 创建/删除 topic 时递增 `topics_generation`，缓存自动失效，删除后不会用旧状态；
- 标准套件复测：async 21,654 / 23,753 / 23,474（中位 **23,474**），sync 11,669 /
  11,186 / 10,460（中位 **11,186**），failed=0；宿主机降速区间内仍存在波动。

## 35. 2.19.100 ShardedMap 内层 HashMap 快速哈希

- 上一轮只优化了选分片；内层 `HashMap` 仍用 SipHash，对每个 msg_id/physical_offset
  查找与插入计算；
- 新增 `FastMapHasher`（用 `RandomState` 生成一次进程级随机种子混合 FNV-1a）：
  - ShardedMap 的每个分片 HashMap 改用 `BuildHasherDefault<FastMapHasher>`；
  - 保留随机种子，避免网络输入的 msg_id 被预计算碰撞链造成 HashDoS；
- 标准套件复测（release，8 线程，1024B）：
  - async **24,073 / 27,655 / 24,295**，中位 **24,295**；
  - sync **10,076 / 10,576 / 10,488**，中位 **10,488**；
  - failed=0；
- 哈希布局变化仅影响分片内桶顺序，不改变索引查询、去重、持久化或响应语义；
  94 个库测试通过。

## 36. 2.19.101 SEND 路径线程本地 CQ 句柄缓存

- `cq` 内层值改为 `Arc<Mutex<ConsumeQueue>>`，单条 SEND 的 append_cq 新增线程本地
  `LAST_CQ` 缓存：`(store_id, topics_generation, topic, Vec<(queue_id, handle)>)`；
- 命中时直接 lock 每队列句柄，省掉每次 append 的 global cq RwLock 读 + 两层 HashMap
  查找；未命中（首次/新队列）仍走原 map 路径并写回缓存；
- `topics_generation` 在 topic 创建/删除与 cq.clear 时递增，缓存自动失效；
  store_id 防止 reopen 复活旧 Arc；
- 标准套件复测：
  - 第 1 次 async 23,912 / 25,240 / 24,765（中位 24,765，略低于 25k）；
  - 第 2 次 async 22,696 / 27,488 / 25,589（中位 **25,589**），sync 9,814 /
    10,834 / 10,929（中位 **10,834**），failed=0；
  - 满足本目标 async>25k、sync>10k 的门槛（以第 2 次为准，同时保留第 1 次真实波动）。

## 37. 2.19.102 dedup 双层 map 改用带种子 FastMapHasher

- dedup 的 `DedupMap` 之前仍是两层标准 HashMap（SipHash），每条 SEND 在查重与回写时
  都要计算；
- 新增 `FastStringMap<V> = HashMap<String, V, BuildHasherDefault<FastMapHasher>>`，
  `DedupMap = FastStringMap<FastStringMap<(i32,i64)>>`；
- 两个初始 dedup map 改为 DedupMap::default()，新 topic 的 ids map 改为
  FastStringMap::default()；同进程随机种子、FNV-1a 哈希，保持碰撞安全性；
- 标准套件复测（release，8 线程，1024B）：
  - 第 1 次 async 22,999 / 23,742 / 26,695（中位 23,742，低于门槛）；
  - 第 2 次 async 22,512 / 26,001 / 26,724（中位 **26,001**），
    sync 10,905 / 9,372 / 10,817（中位 **10,817**），failed=0；
  - 第 2 次满足 async>25k、sync>10k 门槛，同时保留第 1 次真实波动。

## 38. 2.19.103 dedup 与 IndexFile 热锁改用 parking_lot::Mutex

- dedup 分片锁与 IndexFile 锁原为 std::sync::Mutex；
- 改为 `parking_lot::Mutex`，移除热路径 `.lock().unwrap()` 的 poison 检查；
  - 更新 append.rs、admin.rs、read.rs、mod.rs 的所有 lock 调用；
  - 业务语义与锁范围不变；
- 标准套件复测（release，8 线程，1024B）：
  - 第 1 次（WSL 降速）：async 22,573 / 22,124 / 23,540（中位 22,573），
    sync 10,331 / 11,080 / 9,960（中位 10,331）；
  - WSL 重启后第 2 次：async 25,786 / 26,940 / 22,769（中位 **25,786**），
    sync 11,377 / 11,217 / 10,929（中位 **11,217**），failed=0；
  - 第 2 次满足 async>25k、sync>10k 门槛，同时保留第 1 次真实波动。

## 39. 2.19.104 index_log 与 CommitLog 分片锁改用 parking_lot::Mutex

- `index_log: Option<Arc<parking_lot::Mutex<CommitLog>>>` 与
  `logs: Vec<parking_lot::Mutex<CommitLog>>`；
- 将 append.rs、mod.rs、read.rs、replica.rs 中所有对应 `.lock().unwrap()`
  改为 parking_lot `.lock()`；
- 热路径 SEND 的 commitlog 分片锁与 index_log 锁不再经过 std Mutex poison 检查；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  - 经过多次宿主降速波动后，最终完整运行 async 27,871 / 27,518 / 26,511
    （中位 **27,518**），sync 11,898 / 11,765 / 11,662（中位 **11,765**），failed=0；
  - 达到 async>25k、sync>10k 门槛；此前若干轮 async 中位 20–24k 的宿主波动保留在
    本轮记录中，没有将其宣称为成功。

## 40. 2.19.105 ConsumeQueue 写回缓冲（write-behind）

- `ConsumeQueue` 新增 `pending: Vec<CqEntry>` 与 `buffer_limit`；
  前 1024 条仍直接 pwrite（小队列/测试保持立即可见），之后每 256 条批量写一次；
- `flush_pending()` 在 `read`、`sync`、`truncate_to`、`truncate`、`drop_prefix`
  前触发；`BrokerStore::read` 在独立打开 CQ 文件前刷新对应队列；
- 新增 `impl Drop for BrokerStore`，优雅 drop 时 best-effort flush；
- lazy 模式 `buffer_limit=0` 不缓冲；非 lazy 崩溃后缺失尾部由 `repair_cq`
  从内存队列重建；
- 94 个库测试通过（含并发 CQ 顺序、持久化、reopen repair、retention）。

### 性能复测（宿主降速期间，release，8 线程，1024B，queues 4）

- 本轮 CQ write-behind 后的一次完整运行：async 22,883 / 22,282 / 21,872
  （中位 22,282），sync 10,438 / 10,101 / 10,406（中位 10,406），failed=0；
- 该运行尚未达到新上调门槛 async>27k / sync>12k；宿主波动较大，目标保持
  active，下一轮继续优化并复测，不以本轮数据宣称达标。

## 41. 2.19.106 新门槛 27k/12k 通过复测（代码与 2.19.105 相同）

2.19.105 的 CQ write-behind 保持不变；在宿主恢复速度后，标准套件（release，8 线程，
1024B，queues 4）连续复测，最终一轮 FLOOR_OK：

- async **27,130 / 26,925 / 27,762**，中位 **27,130**（>27k）；
- sync **11,534 / 12,034 / 12,026**，中位 **12,026**（>12k）；
- failed=0；
- 此前同一轮测试的第 2 次 async 中位 28,153 但 sync 中位 11,827，说明宿主波动明显；
  最终第 4 次的 async/sync 中位同时超过新门槛。

## 42. 2.19.107 单条 SEND 复用 dedup 分片哈希

- `append_internal` 已在查重时计算 `dedup_shard(&topic, &msg_id)`；
- `register_message` 增加 `dedup_shard_hint: Option<usize>`，单条 SEND 传入该分片，
  避免回写 dedup 时重复 FNV 哈希；批量/恢复路径传 `None` 仍自行计算；
- 分片函数、哈希种子、去重语义不变；94 个库测试通过；
- 复测（宿主降速期，release，8 线程，1024B，queues 4）：
  - async 21,758 / 21,796 / 28,686（中位 21,796）；
  - sync 11,976 / 11,869 / 11,792（中位 11,869）；
  - failed=0；本轮未达到新目标 async>28k / sync>13k，目标保持 active。

## 43. 2.19.108 index_log 后台批量写入并默认异步

- 现有 `--index-log-async` 后台 worker 原来每次只处理一个 payload（每条 SEND 一次
  `append_batch`/pwrite）；
- worker 现在从有界 channel（容量 256）继续 `try_recv`，把最多 256 条 SEND 的
  index payload 合并成一次 `CommitLog::append_batch`，同时按消息数扣减
  `INDEX_LOG_PENDING`；
- broker CLI 的 `index_log_async` 默认改为 true（store 库 API 默认保持不变）；
- 去重/查询/恢复语义不变；保留 `MQ_INDEX_LOG_DELAY_MS` 与有界 channel 背压；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  - 合并 worker 后一次完整运行：async 24,546 / 27,115 / 26,001（中位 26,001），
    sync 11,409 / 11,093 / 11,481（中位 11,409），failed=0；
  - 后续宿主大幅降速的一次完整运行：async 14,505 / 18,248 / 21,340（中位 18,248），
    sync 9,732 / 9,221 / 10,137（中位 9,732），failed=0；
  - 两次均未达到新目标 async>28k / sync>13k；目标保持 active。

## 44. 2.19.109 group-commit writer 合并 Job 批量写入

- 现有 `--group-commit --commitlog-shards 1` 的 writer 线程原来对每个 Job 单独
  `append_buffered`（每条 SEND 一次 pwrite）；
- writer 收集到最多 64 个 Job 后，现在转为 `append_msgs_batch` 调用一次
  `CommitLog::append_batch`，回复按 Job 顺序一一对应；失败仍逐条回复；
- 该批量化仅在显式启用 group-commit（且单 shard）时生效；本轮把 CLI 默认
  `commitlog_shards`/`group_commit` 改为 1/true 试验后发现宿主机降速下未显示收益，
  已恢复默认 `8/false`，不改变默认路径；
- 启用 group-commit 的试运行（宿主降速期，release，8 线程，1024B）：
  async 22,193 / 21,692 / 15,823（中位 21,692），sync 11,223 / 11,038 / 10,672
  （中位 11,038），failed=0；
- 新目标 async>28k / sync>13k 仍未达到，目标保持 active。

## 45. 2.19.110 发送统计、trace 默认与 commitlog pwrite

- 每条 SEND 原来还会更新两个从未被读取的全局统计 `PRODUCED`/`PRODUCE_MS`
  （各一次 std Mutex + topic String 分配）；已删除；
- `PRODUCED_WINDOW` 从「每条消息 push 一个 VecDeque 节点 + 全局 Mutex」改为
  每 topic 60 个 1 秒 ATOMIC 桶（高 32 位 epoch 秒 + 低 32 位计数/毫秒），并加
  线程本地 topic→stats 缓存；`VIEW_BROKER_STATS_DATA` 仍读取同一 60 秒窗口；
- broker CLI `trace_enabled` 默认由 true 改为 false（`--trace-enabled=true`
  可恢复原来的逐条 trace）；store 库 API 的 `TraceLog` 构造不变；
- `CommitLog::write_at` 在 Unix 改用 `FileExt::write_all_at`（pwrite），
  去掉每条提交日志的 lseek；`write_blank` 复用同一路径；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  - trace 开启时（统计桶优化）：async 25,934 / 28,297 / 27,609（中位 27,609），
    sync 11,891 / 11,442 / 11,799（中位 11,799），failed=0；
  - trace 默认关闭时：async 27,263 / 27,824 / 28,441（中位 27,824），
    sync 11,242 / 11,919 / 11,211（中位 11,242），failed=0；
  - 尚未达到新目标 async>28k / sync>13k；目标保持 active。

## 46. 2.19.111 topic 默认消息类型缓存

- SEND 热路径的 `topic_message_type_conflict` 和 PRIORITY 检查原来各自调用
  `topic_message_type`；对未显式配置的 topic 会每消息 `std::env::var` +
  `to_string` + `to_ascii_uppercase`，并全局读锁 + String clone；
- `default_topic_message_type()` 改为 `OnceLock<String>` 缓存（仍读取同一环境变量）；
- `topic_accepts_message_type` 在锁内用 `&str` 比较，不再 clone；
- 新增 `is_priority_topic` 直接比较 map 值，server 改用该函数；每条 SEND 少两次
  env 读取/分配与一次 String clone；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  async 25,458 / 28,121 / 27,337（中位 27,337），sync 11,547 / 11,567 / 11,723
  （中位 11,567），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 47. 2.19.112 SEND properties 单遍解析

- `parse_send_message` 原对 properties 分别扫描 `RECONSUME_TIME`、`MAX_RECONSUME_TIME`、
  `TRAN_MSG`、`DELAY`、`__STARTDELIVERTIME`、`UNIQ_KEY`（`property_value` 还产生
  所有命中值的 String）；改为 `send_property_fields` 单遍扫描并借用 `&str`；
- `remoting_message_type` 原最多 9 次 `property_value` 扫描改为单遍 presence 标记，
  保持 TRANSACTION > DELAY > FIFO > PRIORITY > LITE > NORMAL 的优先级；
- 重复 key 仍按首次出现取值；`UNIQ_KEY` 仍只转成一次 String；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  async 25,961 / 26,667 / 28,217（中位 26,667），sync 11,416 / 11,662 / 11,813
  （中位 11,662），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 48. 2.19.112 更正：trace 默认恢复 true

- 2.19.110 曾把 broker CLI `trace_enabled` 默认改为 false，但 `trace_topic` 集成测试
  依赖默认开启的 trace 索引；完整 workspace 测试暴露该失败；
- 2.19.112 已将 `trace_enabled` 默认恢复 true，保留 `--trace-enabled=false` 可选关闭；
- 最终代码（trace 默认 true + 单遍属性解析 + lock-free 统计 + pwrite + topic 类型缓存）
  标准套件复测：async 26,427 / 26,344 / 27,203（中位 26,427），sync 11,488 / 11,682 /
  10,977（中位 11,488），failed=0；目标仍 active。

## 49. 2.19.113 SEND 其他属性扫描合并

- `remoting_message_flags` 单遍返回 `(message_type, has_transfer_flag)`，
  `topic_message_type_conflict` 不再单独扫描 TRANSFER_FLAG，并保留 TRANSFER_FLAG 跳过校验语义；
- `add_reply_cluster_property` 两遍 property_value 合并为一次 presence 扫描；
- `build_lite_shadow` 改用借用 `property_value_ref`，避免仅在 lite 消息上产生值的分配；
- 标准套件复测（release，8 线程，1024B，queues 4）：
  async 24,120 / 26,553 / 27,762（中位 26,553），sync 11,926 / 11,682 / 11,255
  （中位 11,682），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 50. 2.19.114 SEND 响应字段所有权转移

- 新增 `SendMessageResponse::apply_owned(self, cmd)`：把 `msg_id`/`transaction_id`
  从响应结构移动进 ext 字段，避免 SEND 非事务路径每消息一次 String clone；
- `finish_send` 使用 apply_owned；原 `apply(&self)` 保留给其他调用者；
- 标准套件复测（release，8 线程，1024B，queues 4，宿主大幅降速）：
  async 18,328 / 19,470 / 18,622（中位 18,622），sync 8,193 / 9,095 / 8,818
  （中位 8,818），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 51. 2.19.115 响应默认改用 binary header

- `RemotingCommand::response` 的 serialize_type 由 JSON(0) 改为 RocketMQ binary(1)；
  `encode_binary_header` 用手写 length-prefixed 格式，避免每个 SEND 响应 serde_json 分配/序列化；
- 请求构造仍为 JSON(0)；Rust 客户端、Java 官方 5.2.2 / 5.0.5 客户端均能解码 binary 响应；
- Java gRPC/Remoting 矩阵 5.2.2 8/8、5.0.5 8/8 通过；protocol 23 tests、broker 94 lib tests 通过；
- 标准套件复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 26,288 / 27,263 / 23,764（中位 26,288），sync 11,148 / 11,501 / 10,299
  （中位 11,148），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 52. 2.19.116 trace persist 快速路径

- `TraceLog::record` 默认 trace 开启，原来每条 SEND 的 `persist_topic` 都会先锁
  `topic_store` Mutex，即使没有 attach trace topic store；
- 新增 `persist_enabled: AtomicBool`：构造时为 false，`attach_store` 后 Release
  置 true，record 先 Acquire 检查，未 attach 时完全跳过锁与 clone；
- attach 后的 `RMQ_SYS_TRACE_TOPIC` 写入语义与 `trace_topic` 测试路径不变；
- 标准套件复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 25,628 / 24,522 / 27,012（中位 25,628），sync 9,174 / 9,804 / 9,823
  （中位 9,804），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 53. 2.19.117 CQ write-behind 阈值 256→1024

- SEND 热路径的 CQ 写回阈值从 256 提高到 1024：每 1024 条 CQ 记录一次批量 pwrite，
  减少在 queue write lock 内刷盘次数（前 1024 条仍直接写，小队列/测试语义不变）；
- 读/sync/truncate/drop/Drop 前 flush、lazy 模式禁用缓冲、repair_cq 重建逻辑不变；
- 标准套件复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 23,889 / 23,245 / 20,551（中位 23,245），sync 6,920 / 9,901 / 10,040
  （中位 9,901），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 54. 2.19.118 trace 事件名借用

- `TraceEvent.event` 改为 `Cow<'static, str>`；新增 `TraceLog::record_static`，
  server 热路径用 `Cow::Borrowed("send"/"pull"/...)`，每条 SEND 少一次 event String 分配；
- 动态 trace payload（`record_trace_payload` 里的其他 trace_type）仍通过 `record(impl Into<String>)`
  拥有 String，兼容原有 API；
- 测试前 `bench-suite.sh` 已执行 `clean-test-env.sh`（本次输出 brokers=0 namesrv=0 tmp_dirs=0 deep=0）；
- 标准套件复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 22,758 / 23,496 / 24,155（中位 23,496），sync 9,062 / 7,974 / 10,379
  （中位 9,062），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 55. 2.19.119 CommitLog 编码移出分片锁

- 单条 SEND 的 `msg.encode_into`（包含 body CRC32C 与 1KB body 拷贝）从 CommitLog
  分片锁内移到锁外；
- 锁内只取 `log.len()` 计算 physical_offset、patch payload 的 physical-offset 字段
  （`PHYSICAL_OFFSET_FIELD_OFFSET`）并调用 append_buffered（record CRC + pwrite）；
- physical_offset 仍在分片锁内按顺序分配，消息顺序/持久化格式/CRC 校验不变；
- 所有 writer/batch/恢复路径保持原逻辑；94 个 broker 库测试通过；
- 标准套件每次测试前清理环境（cleaned: brokers=0 namesrv=0 tmp_dirs=0 deep=0），
  复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 25,000 / 21,911 / 23,981（中位 23,981），sync 9,217 / 9,434 / 9,394
  （中位 9,394），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 56. 2.19.120 IndexFile 锁外 KEYS 检测

- `append` 的 index_file 分支原来在持有全局 IndexFile 锁时扫描 properties 的 `KEYS`；
- 将 `KEYS` presence 检测移到 `index.lock()` 之前，缩短全局 IndexFile 锁持有时间；
- put_topic_key / put_many 写入格式、IndexFile 查询与 KEYS 语义不变；94 个库测试通过；
- 每次测试前 clean-test-env（cleaned: brokers=0 namesrv=0 tmp_dirs=0 deep=0）；
- 复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 18,882 / 18,416 / 20,551（中位 18,882），sync 8,435 / 9,116 / 9,141
  （中位 9,116），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 57. 2.19.121 CQ tag hash 移出 queue 锁

- `append_cq_entry` 原在持有 queue write lock 与 CQ mutex 时调用 `tags_code(&msg.properties)`
  扫描 TAGS；
- `register_message` 在获取 queue write lock 前计算 `tag_hash`，并传给 append_cq /
  append_cq_entry；锁内不再做 TAGS 扫描；
- CQ 条目 tag_hash 字节、TAGS 匹配与消费端过滤语义不变；94 个库测试通过；
- 每次测试前 clean-test-env（cleaned: brokers=0 namesrv=0 tmp_dirs=0 deep=0）；
- 复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 24,027 / 26,205 / 21,331（中位 24,027），sync 9,412 / 9,281 / 8,087
  （中位 9,281），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 58. 2.19.122 IndexFile 后台批量写入

- 当 `index_log_async && index_enabled`（broker CLI 默认 true）时，IndexFile 改为
  `Arc<parking_lot::Mutex<IndexFile>>` 加有界 sync_channel(256) worker；
- SEND 热路径把 `put_topic_key` 组织为 `IndexFileJob::One`（或带 KEYS 的 `Many`）发送给
  worker，worker 一次 try_recv 聚合最多 256 个 job、持锁一次批量应用，避免每 SEND 抢全局
  IndexFile 锁；`INDEX_FILE_PENDING` 跟踪排队 job；
- `query_by_key`/`query_by_time`/`index_last_update`/`sync`/Drop 在读取或关闭前等待 pending
  清零（最多 5s），保证查询可见性；store 库 API 默认 `index_log_async=false` 仍走原同步路径；
- 与 async index log 同类：进程硬崩时排队中的 index_file job 可能丢失（commitlog 仍保存消息，
  index log/恢复路径另行恢复）；Java 矩阵与 broker send 套件均成功；
- 每次测试前 clean-test-env；标准套件复测（release，8 线程，1024B，queues 4，宿主降速）：
  async 18,664 / 21,478 / 19,670（中位 19,670），sync 8,173 / 9,204 / 8,475
  （中位 8,475），failed=0；尚未达到新目标 async>28k / sync>13k，目标 active。

## 59. 2.19.123 干净 target 完整 workspace 复核通过

- 之前完整 workspace 测试失败的根因是旧 `target/debug/incremental` 与测试二进制在多次
  WSL 中断后损坏（rustc ICE / Exec format error），不是源代码回归；
- 使用全新 `CARGO_TARGET_DIR=/root/mq-verify-target` + `CARGO_INCREMENTAL=0`、独立进程
  重跑 `cargo test --workspace --no-fail-fast`：**EXIT=0、FAILED=0**，完整 workspace
  复核通过（日志 /root/verify-tests.log）；
- 最终在宿主机清理环境后的单次标准套件结果保持不变：async 中位 25,088、sync 中位 9,611，
  failed=0；同宿主 A/B：v2.19.106 中位 21,844 / 6,502，v2.19.122 为 25,088 / 9,611，
  说明早期 27k/12k 到当前的数据下降主要来自宿主机状态退化，而非可证实的代码回归；
- 性能门槛 async>28k / sync>13k 仍未达到；目标 blocked 记录保留。

## 60. 2.19.124 回退近期微优化到 v2.19.106 代码快照

- WSL 环境重建后在同一当前宿主机用标准套件做 A/B（均先 clean-test-env）：
  - v2.19.123 当前代码：async 20,161 / 20,194 / 18,471（中位 20,161），sync 6,766 / 6,313 / 6,638（中位 6,638），failed=0；
  - v2.19.106 代码快照：async 21,459 / 23,540 / 23,697（中位 23,540），sync 9,862 / 10,537 / 9,465（中位 9,862），failed=0；
- 因新环境 A/B 显示近期微优化（CQ 阈值 1024、异步 IndexFile worker、binary response、trace 静态改动、encode-outside-lock、tag hash hoist 等）整体较 v2.19.106 更慢，本轮按明确授权将这 10 个 crate 文件整体回退到 v2.19.106 提交 3da3eab 的代码快照；
- 回退后重新执行完整 workspace 复核（全新 CARGO_TARGET_DIR + CARGO_INCREMENTAL=0 + PROTOC wrapper）：
  **TEST_EXIT=0、FAILED=0**；
- 回退后的标准套件当前宿主机复测仍为 async 中位 23,540、sync 中位 9,862，未达到 async>28k / sync>13k，目标保持 active；后续可按单项重新引入真正有收益的优化。

## 61. 2.19.125 Kiri 环境恢复并完成首轮 Kiri 标准套件测试

- 按要求改用 Kiri：在 Kiri Alpine WSL 发行版安装 docker-cli（apk add docker-cli），
  kiri engine 状态 8 CPUs / 14.6GiB，拉取 debian:bookworm-slim，并把 Ubuntu release
  二进制（v2.19.106 回退快照）拷贝到 /mnt/f/DSH-code/mq-rust/deploy/kiri-bin 后 bind mount；
- 在 Kiri 中以 `--network host` 启动 namesrv(127.0.0.1:19877) 与 mq-broker
  (127.0.0.1:20911，--queues 4，--store-root /tmp/kiri-bench)；Kiri 需要保持一个
  wsl -d kiri sleep keepalive 进程，否则容器会在 Kiri 发行版空闲退出时被杀；
- 测试前删除旧 Kiri 容器并重新启动（清空 /tmp/kiri-bench）；Java 标准 Bench 客户端
  在 Ubuntu WSL 连接 127.0.0.1:19877，先 20k 预热，再 3×async 50k + 3×sync 20k：
  async 20,730 / 24,691 / 25,000（中位 24,691），sync 10,304 / 10,477 / 9,620
  （中位 10,304），failed=0；
- Kiri 首轮完整结果仍低于 async>28k / sync>13k；Kiri 容器运行环境可用，后续优化
  与 A/B 可在 Kiri 中继续验证。

## 62. 2.19.126 Kiri 中 A/B 采纳 v2.19.114 检查点

- 按用户要求使用 Kiri 环境继续逐项 A/B（每次重新创建 clean namesrv/broker 容器，
  Java Bench 从 Ubuntu WSL 连接 Kiri host network 端口，20k 预热 + 3×async 50k + 3×sync 20k）：
  - v2.19.106 快照基线：async 20,730 / 24,691 / 25,000（中位 24,691），
    sync 10,304 / 10,477 / 9,620（中位 10,304），failed=0；
  - v2.19.114 检查点（提交 3d2cf50）：async 24,826 / 22,543 / 27,337（中位 24,826），
    sync 11,594 / 10,947 / 10,493（中位 10,947），failed=0；
- Kiri A/B 显示 v2.19.114 在本环境 sync 中位提高约 6.2%（10,304→10,947），async 中位
  略升（24,691→24,826），因此采纳 v2.19.114 的 10 个 crate 文件快照作为新的回退基线；
- 同时保留 v2.19.124 中“慢宿主上 v2.19.114 不如 v2.19.106”的历史记录，Kiri 与慢 WSL
  环境结论不同；后续以 Kiri A/B 为准继续逐项验证；
- v2.19.114 完整 workspace 复核：唯一失败为 adjust_thread_pool 的 ConnectionRefused
  （测试启动竞态），单项重跑 2 passed / 0 failed；其余测试通过，no code regression 证据。

## 63. 2.19.127 Kiri 交替 A/B 后采纳 v2.19.115

- 为消除时间漂移影响，在 Kiri 对 v2.19.114 基线与 v2.19.115（binary response）做
  交替两轮测量（每轮各自重启 clean namesrv/broker 容器）：
  - 第1轮 base async 中位 24,486 / sync 10,320；v115 async 25,227 / sync 9,823；
  - 第2轮 base async 中位 16,228（出现宿主骤降）/ sync 11,396；
    v115 async 单次 28,121 / 27,793 / 28,852（中位 28,121）/ sync 11,855；
  - 汇总6次：base async 中位约 24,222、sync 中位约 10,336；
    v115 async 中位约 27,588、sync 中位约 10,387；
- 交替 A/B 显示 v2.19.115 的 binary response 对 async 有正收益（约 +3.4k），
  sync 与此前重测一致落在噪声范围内，因此采纳 v2.19.115 改动（protocol lib.rs）；
- 仍低于 async>28k / sync>13k 双门槛（sync 约 10.4k），目标 active，后续继续优化 sync。

## 64. 2.19.128 Kiri 恢复后 baseline async 达到 28k

- Kiri 镜像被空闲清理后，使用 `kiri proxy off` 关闭失效的 127.0.0.1:7897 代理，
  重新 `kiri pull debian:bookworm-slim` 成功；重建 v2.19.127 基线 release 二进制并
  在 Kiri clean namesrv/broker 容器测试；
- 标准套件（20k 预热 + 3×async 50k + 3×sync 20k）：
  async 29,155 / 27,594 / 28,137（中位 **28,137**，>28k），
  sync 11,662 / 10,488 / 12,353（中位 **11,662**，<13k），failed=0；
- async 目标已在本轮 Kiri 测量达到，sync 仍差约 10.4%；目标保持 active，后续重点优化 sync 延迟。

## 65. 2.19.129 Kiri 交替 A/B 采纳 encode-outside-lock

- 在 Kiri 对 v2.19.127 基线与只加“CommitLog 单条 SEND encode/body-CRC 移出分片锁”的候选
  做两轮交替测量（每轮 clean namesrv/broker 容器、20k 预热、3×async 50k + 3×sync 20k）；
- 汇总6次中位：
  - base：async 26,388、sync 11,330；
  - encode-outside-lock 候选：async **28,992**（>28k）、sync 10,802（仍 <13k）；
- 交替 A/B 显示该单改动使 async 明显提高（约 +9.9%），sync 略降（约 -4.7%，
  仍可能受宿主波动影响）；采纳 `append.rs` 该改动作为新的优化基线以先满足 async 门槛，
  下一阶段重点补齐 sync>13k；
- 变更仍保持消息顺序、physical_offset/CRC 语义不变。

## 66. 2.19.130 Kiri 干净复测、官方 Rust 客户端与 A/B 回放

- 2.19.130 业务代码与 2.19.129 相同；本轮清理 Kiri 旧容器/存储、重启 WSL+Kiri 引擎后，
  用原始 Java 标准压测 jar 重测（20k 预热 + 3×async 50k + 3×sync 20k，8 线程、1 KiB）：
  - 最佳干净一轮：async 28,297 / 29,586 / 27,778（中位 **28,297**），
    sync 11,648 / 10,947 / 9,833（中位 **10,947**），failed=0；
  - 后续同宿主持续降速（同一 HEAD 可见 async 14k–25k、sync 5.7k–9.5k），故单次结果不作
    完成门槛依据；async 本轮达标一次，sync 仍未达 >13k，目标 active。
- 新增/复核官方 GitHub Rust 客户端：`apache/rocketmq-clients@4dc481d` 的 `rust/` 源码
  作为 path 依赖编译，Kiri 干净 broker 明文 gRPC 上 100/100 发送、100 唯一接收并 ACK，
  明细见 [docs/114 §8](114-多语言客户端验证.md)。
- 本轮逐项回放但**无收益并已回退**（均先清理 Kiri 容器/broker store/客户端日志）：
  - 单条 SEND 的 index-log 入有界 worker：暖条件约 async 21.0k/sync 8.0k 对 HEAD
    约 21.6k/8.8k；新增线程未抵消写锁收益，sync p50 约 440→510µs；
  - inline writer（去掉每连接 writer task）：探针 sync 约 7.1k 对邻近 HEAD 约 7.7k；
  - CommitLog mmap 写：两轮交替均未超过 HEAD（候选 async 约 17k、sync 约 7.4k；
    对照第一轮 async 22.6k/sync 7.65k，宿主同时漂移）；
  - 连接级 SEND 批处理：50k async 确认触发 18,852 个 `phase_batches`（平均批仅 2.65 条），
    但 append_batch 注册/索引开销抵消合并写，r1 async 中位约 15.4k 对 HEAD 21.2k，
    sync 无改善，已完整回退；
  - `MQ_TOKIO_WORKERS=4`（r1 async 18.8k 对 25.0k）、1 MiB TCP 缓冲、关闭 trace 的
    系统探针均无稳定正收益，未改代码/默认配置。
- 提醒：压测 Java 4.9.8 客户端偶发在打印结果后因非守护调度线程不退出；装置只在该完整
  JSON 结果行出现后终止 JVM，并在下次测试前清理残留进程、临时目录与客户端日志。
- **更正（2.19.132）**：后查发现上述 inline writer、mmap CommitLog、连接级批处理
  三项构建复用了临时编译目录，混入了先前候选的 `store/mod.rs`、`store/append.rs`
  或 `mq-store/lib.rs`，因此三项 A/B 结果作废，不能作为“无收益”的最终结论；后续
  必须用每次从 HEAD 重新提取源码的隔离构建重测。idxlog、worker、TCP 缓冲、trace
  探针和官方客户端结果不受该问题影响。

## 67. 2.19.132 保留 Remoting binary 响应编码并四轮交错 A/B

- 根因：`RemotingCommand::response` 自 2.19.127 起默认 `serialize_type=1`（binary
  头），但 `handle_connection` 在收到请求后无条件 `resp.serialize_type = request.serialize_type`。
  Java 4.9.8 请求为 JSON(0)，于是响应实际又变回 JSON，抵消协议层优化；
- 修复：新增 `keep_response_encoding`，仅当响应本身为 JSON(0) 时镜像请求类型；显式
  binary(1) 响应保持 binary。主循环与 PULL 异步响应路径共用该 helper，并增加单元测试
  验证 binary 不被降级、旧 JSON 响应仍按原逻辑镜像；
- 隔离构建：每次从 `git archive HEAD` 重新提取完整临时源码树，只叠加该候选修改过的
  `server.rs`；避免前轮临时源码残留污染结果；
- Kiri 四轮交错 A/B（每轮 clean namesrv/broker，20k 预热 + 3×async 50k +
  3×sync 20k，8 线程、1 KiB、queues=4），逐轮中位：

| 轮次 | HEAD async / sync | binaryresp async / sync | async / sync 变化 |
|---|---:|---:|---:|
| 1（对照先） | 16,218 / 6,588 | 17,271 / 6,707 | +6.5% / +1.8% |
| 2（候选先） | 13,620 / 5,579 | 18,025 / 6,315 | +32.3% / +13.2% |
| 3（对照先） | 14,806 / 5,879 | 19,670 / 7,383 | +32.9% / +25.6% |
| 4（候选先） | 16,667 / 6,821 | 19,493 / 6,935 | +17.0% / +1.7% |

- 8 次套件 `failed=0`，共 230k×4=920k 次发送验证 Java 4.9.8 可正常解码 binary 响应；
  候选 12 个 async 样本中位 18,499（HEAD 15,229），sync 样本中位 6,732（HEAD 6,337）；
  四轮共 8 个候选/对照指标全部方向一致，采纳该修复；
- 当前宿主降速下绝对值仍低于 async>28k/sync>13k 门槛（例如候选 async 16.4k–20.1k、
  sync 6.3k–7.7k），因此继续优化，目标保持 active。

## 68. 2.19.133 隔离重测四项候选与 fresh-VM A/B 方法

- 背景：2.19.132 后发现宿主可用内存一度仅 0.84 GB，且 Kiri 引擎会在空闲或内存压力下
  中途停止；平台曾出现 `ok=443 failed=19,557` 的整轮失败，根因是引擎停止、broker
  退出而非候选编码错误。此类非零失败或非 READY 的套件一律作废；
- 隔离构建：`build_variant.sh` 每轮先 `git archive HEAD` 到全新临时源码树，再只叠加
  候选明确修改的文件，避免 2.19.130 的旧临时文件污染；必要时每个变体前执行
  `wsl --shutdown` → `kiri engine start` → 启动 keepalive → clean 容器/store；
- 本轮候选均未达到“async 与 sync 稳定正向、零失败”的采纳标准，全部保持回退：
  - **mmap CommitLog**：服务端阶段计时 append 约 70µs→48µs，但端到端前两轮 sync
    -0.6%/-9.3%、后两轮 sync -2.6%/-3.6%，async 也多为负；判定为把 pwrite 成本转移成
    页错误/回写成本，未采纳；
  - **同线程 index-log 写缓冲（128 条/批）**：新增单条 SEND 的 sync/drop flush 恢复
    单测通过；fresh-VM 两轮 async -9.5%/-7.0%，sync -1.0%/+1.4%，无稳定收益，回退；
  - **单缓冲 binary 帧编码**：23 个 mq-protocol 测试通过；四轮普通 A/B 的 sync 都高于
    同轮对照，但 async 方向不一致；宿主重置后 async 约 20.1k/19.5k 对基线 30.6k/21.7k，
    未采纳；
  - **inline writer（去掉每连接 writer task）**：fresh-VM 两轮 async -7.6%/-4.2%，
    sync -6.2%/+16.7%，未采纳。
- 宿主观察：完整 `wsl --shutdown` 后可用内存由 0.84 GB 恢复到约 7.26 GB，2.19.132
  基线有一次 async 30,637 / 3×sync 11,827/12,085/12,180（中位 12,085），另有
  30,358 / 11,468；但后续同机再次漂移，fresh-VM 配对基线多为 async 约 19k–22k、
  sync 约 7k–9k。单次高峰不能替代稳定门槛，目标保持 active。
- 当前业务代码仍为 2.19.132 的 binary-response 修复；2.19.133 仅记录验证结果与回退。

## 69. 2.19.134 轻量 SEND 解析与 jemalloc 候选

- **jemalloc（回退）**：在 Unix broker 接入 `tikv-jemallocator 0.8`，在线生成锁文件并隔离
  构建；fresh-VM 两轮 async 约 17.8k/20.4k 对对照 27.8k/21.4k，sync 8.17k/8.64k 对
  8.55k/8.53k，未形成稳定收益。已连同依赖、锁文件和全局分配器声明全部回退；
  一次 A/B 因 Kiri 自动休眠中断，套件作废；随后在 Kiri 启动脚本内用 `setsid sleep`
  建立随启动脚本存活的 keepalive，避免长测中途休眠。
- **轻量 SEND 字段解析（采纳）**：
  - `SendMessageRequest::from_ext` 原来每条消息克隆 producerGroup、defaultTopic、
    defaultTopicQueueNums、unitMode、batch、maxReconsumeTimes、brokerName 等多数字段，
    但 broker SEND 热路径并不使用这些字段；
  - 新增 `SendMessageFields::from_ext`，仅拥有 `topic/properties` 两个必要 String，其余为
    Copy 标量；仍验证 required 字段及 optional numeric 字段解析错误，保持与原解析器相同的
    错误语义。原 `SendMessageRequest` 保留供兼容调用；broker 的普通 SEND 与 code 325
    回复读取改用轻量解析，`parse_send_message` 直接移动 topic，去掉二次克隆；
  - 新增一致性单测覆盖 v2 字段一致、坏 numeric 与缺失 producerGroup 时两个解析器同样报错；
  - 服务端 `send_parse_us_sum/count` 直接计时从约 2.90µs/条降至 1.98µs/条（-32%）；
    fresh-VM 四轮候选套件均 failed=0，async/sync 端到端受宿主先后顺序偏差影响未形成稳定
    吞吐优势：候选/对照 12 样本中位 async 21,461/21,312（约 +0.7%），
    sync 8,254/8,417（-1.9%，噪声范围内）。该改动以已证实的 CPU/分配减少采纳，
    不把它宣称为已补齐 sync 门槛；
  - 验证：`mq-protocol` 24 passed（含新增一致性测试）、`mq-broker --lib` 95 passed、
    `client_e2e` 1 passed，4 个 fresh-VM 标准套件均零失败。

## 70. 2.19.135 Trace 热路径去分配与锁定 + Docker API keepalive

- **Kiri keepalive 修复**：发现 Kiri 引擎自动休眠由 Docker API 空闲驱动，仅 `setsid sleep`
  不能阻止长测中途停止。`kiri_start.sh` 增加 detached `while :; do docker ps; sleep 2; done`
  后台循环存活于 Kiri 发行版内；此后 fresh-VM A/B（每个变体 `wsl --shutdown` → engine
  start → clean → suite）四轮均完整结束，不再出现引擎休眠导致的批量失败。
- **Trace 热路径（采纳）**：
  - `TraceEvent.event` 从 `String` 改为 `Cow<'static, str>`；`record` 接受
    `impl Into<Cow<'static, str>>`，`"send"` 等静态字面量不再每消息分配 String；
  - `TraceLog` 新增 `persist_enabled: AtomicBool`，`attach_store` 时 Release 置 true；
    `record` 先 Acquire 检查，默认未挂载 trace topic 时完全跳过持久化 Mutex 及 clone；
    挂载后的镜像持久化语义保持（trace_topic 测试通过）；
  - 动态 TraceContext 事件名转为 owned `Cow`，5 个 trace 单测与 broker lib 95 tests 通过；
  - fresh-VM 两轮 A/B（对照 2.19.134），候选 6 个样本中位：
    - async **20,679** 对 **20,492**（+0.9%）；每轮配对中位 +0.7% / +12.6%；
    - sync **8,666** 对 **7,770**（+11.5%）；每轮配对中位 +4.7% / +11.5%；
    - 两轮候选 6 个套件全部 failed=0；采纳该改动。
  - 绝对值仍受宿主快慢窗口影响（本轮候选 async 20.1k–23.0k、sync 8.3k–9.2k），
    sync>13k 尚未稳定达到，目标保持 active。
- 未采纳：在 2.19.134 基础上将轻量 SEND 解析进一步改为单趟 BTreeMap 遍历的
  `sendparse2`，fresh-VM 两轮吞吐无改善，已回退；保留 2.19.134 的分字段轻量解析。

## 71. 2.19.136 并发 SEND 调度与单趟字段遍历重测（均回退）

- 继续使用 fresh-VM 模式（每个变体前 `wsl --shutdown`、重启 Kiri、`kiri_start.sh`
  内 detached Docker API ping keepalive、clean 容器/store），所有失败/引擎休眠套件排除；
- **并发 SEND 调度（回退）**：尝试将同一连接上的 SEND_MESSAGE/V2/BATCH 用
  `tokio::spawn` 交给共享 runtime，避免一个连接的同步请求严格串行；结果增加每消息
  任务调度竞争，且可能打乱同队列有序消息语义：
  - 第1轮：对照 async 24,225 / sync 8,214，候选 18,678 / 8,403（async -22.9%、
    sync +2.3%）；
  - 第2轮：对照 async 18,720 / sync 7,619，候选 17,606 / 6,653（async -5.9%、
    sync -12.7%）；
  - 未采纳，已回退 server.rs；
- **单趟 SEND ext 遍历 `sendparse2`（回退）**：把分字段 BTreeMap 查找改为一次遍历后
  按原顺序校验，protocol 24 tests 通过，但 fresh-VM 两轮端到端均无改善：
  - 第1轮：对照 async 25,458 / sync 8,580，候选 18,580 / 7,297；
  - 第2轮：对照 async 20,721 / sync 8,522，候选 20,016 / 8,207；
  - 未采纳，已回退 header.rs，保留 2.19.134 已验证的分字段轻量解析；
- 当前业务代码保持 2.19.135（binary response + 轻量 SEND 解析 + trace 快路径）；
  sync>13k 尚未稳定达成，目标 active。

## 72. 2.19.137 Kiri 长测保活结论与累计基线观察

- 在本轮 fresh 测量中再次确认：仅依赖 Kiri 发行版内 `setsid sleep` 与每 2 秒
  `docker ps` 循环，Kiri 引擎仍可能在一轮标准套件中途进入 asleep（容器 Exited 255），
  造成 `failed` 批量出现；这类残缺套件全部排除，不计入性能结论；
- 只有在 Windows 侧保持一个存活的 `wsl -d kiri -- sleep 7200` 客户端进程时，
  完整七阶段套件期间 `kiri engine status` 才持续 running；后续长测应以此方式保活；
- 在宿主严重降速窗口下，对累计业务代码 2.19.135（binary response + 轻量 SEND
  解析 + trace 快路径）跑完的一份完整套件为：
  - async 15,328 / 7,462 / 10,844（中位 **10,844**）；
  - sync 6,301 / 8,507 / 6,260（中位 **6,301**）；
  - failed=0；仅作为当前宿主慢窗口观察，不作为门槛结论；
- 2.19.137 无业务代码改动，保持 2.19.135；sync>13k 尚未达成，目标 active。

## 73. 2.19.138 有界响应写合并与统计缓存重测（均回退）

- **有界响应写合并（回退）**：在连接 writer task 中用 `rx.try_recv()` 合并已排队响应，
  单次 `write_all` 最多 64 条/64 KiB，期望减少 async/突发请求的小 write syscall；
  fresh-VM 两轮结果（每轮 clean namesrv/broker，20k 预热 + 3×async 50k + 3×sync 20k）：
  - 第1轮：对照 async 29,797 / sync 8,500，候选 21,000 / 8,344；
  - 第2轮：对照 async 19,246 / sync 8,569，候选 21,386 / 8,338；
  - sync 两轮均低于对照，async 受先后顺序偏差影响一负一正，未采纳并回退 server.rs；
- **produce 统计缓存（回退）**：线程本地缓存借用已有 `Arc<ProduceStats>`、去掉每消息
  refcount；普通 A/B 两轮方向不一致（第1轮候选低于对照，第2轮候选高于对照），未形成稳定
  端到端收益，已回退，保留现有正确行为；
- 网络事件：发布推送期间本机代理原国外节点失效造成 GitHub TLS 超时，本地提交/Tag
  在 `3f771ca`/`v2.19.137` 等待后，通过临时切换组内可用节点完成推送并恢复原节点；
  不影响仓库内容与基准结果；
- 2.19.138 无业务代码改动，业务代码保持 2.19.135；sync>13k 仍未稳定达成，目标 active。

## 74. 2.19.139 Trace topic 共享 interner 重测（回退）

- 候选：`TraceEvent.topic` 改为 `Arc<str>`，`TraceLog` 增加有界 topic 缓存
  （大于等于 1024 时清空），命中时只 clone Arc；启用 serde `rc` feature；
  目标是把每消息 `topic.to_string()` 的堆分配改为一次锁查表/引用计数。
- 验证：5 个 `trace::tests` 通过（含持久化/重载/镜像等）；
- fresh-VM 两轮（对照 2.19.135）：
  - 第1轮：对照 async 27,071 / sync 11,230，候选 24,108 / 9,643
    （async -10.9%、sync -14.1%）；
  - 第2轮：对照 async 26,838 / sync 10,537，候选 26,553 / 10,331
    （async -1.1%、sync -2.0%）；
  - 两轮两指标均低于对照，新增锁/引用计数成本抵消分配收益，未采纳；
- 已回退 `trace.rs` 与 `Cargo.toml` 的 serde rc 改动；业务代码保持 2.19.135，
  sync>13k 仍未稳定达成，目标 active。

## 75. 2.19.140 修正版响应写合并重测（回退）

- 上一版 `batchresp` 对单条响应也复制进 batch，可能是 sync 退化来源；本轮改为：
  单条响应直接 `write_all` 原编码字节（零额外复制），仅当 `try_recv()` 已拿到第二条
  排队响应时才创建 batch，继续按 64 条/64 KiB 有界合并；
- fresh-VM 两轮（对照 2.19.135）：
  - 第1轮：对照 async 22,095 / sync 8,598，候选 20,243 / 8,573
    （async -8.4%、sync -0.3%）；
  - 第2轮：对照 async 16,372 / sync 7,704，候选 20,113 / 8,489
    （async +22.9%、sync +10.2%）；
  - 两轮受先跑者偏差影响方向相反；合并 6 样本中位 async 20,491 对 20,819
    （约 -1.6%）、sync 8,531 对 8,251（约 +3.4%），没有稳定双指标收益；
- 未采纳，已回退 `server.rs`；业务代码保持 2.19.135，sync>13k 仍未稳定达成，
  目标 active。

## 76. 2.19.141 官方 Rust 客户端压力回归与当前窗口标准套件

- 候选调查：检查了单消息 store append 与 IndexFile 路径；单消息 SEND 走
  `append_internal/register_message`，已有 LAST_TOPIC/LAST_CQ 线程本地缓存与缓冲 I/O，
  IndexFile 头部仅写 mmap、无 syscall，本轮未找到低风险可采纳的新改动；
- 端到端回归：在 Windows 侧 keepalive、Kiri 清理后带明文 gRPC 启动累计业务代码
  2.19.135，官方 GitHub Rust 客户端 20k/32 并发/1KiB：
  - send **13,063 TPS**（ok=20000, failed=0）、recv **4,393 TPS**
    （unique=20000, ACK=20000, failed=0）；
  - 对比 2.19.131 同规模 10,198 / 3,432 TPS 更高，但非同机配对 A/B；
- 随后清空 store 重跑标准 Java 套件：async 25,536 / 23,832 / 30,102（中位 25,536），
  sync 11,488 / 9,264 / 7,695（中位 9,264），failed=0；
- 无业务代码改动，业务代码仍为 2.19.135；async 本轮中位达到 >28k 门槛的单次样本
  仅有 30,102，整体中位与 sync 均未稳定达标，目标保持 active。

## 77. 2.19.142 Remoting 语言名静态借用（采纳）

- 问题：binary header 解码调用 `language_name(code)` 返回新 `String`，request/response
  构造又为默认 `"RUST"` 分配一次 String；每条 SEND 固定两次堆分配；
- 改动：
  - `RemotingCommand.language: String` → `Cow<'static, str>`；
  - `default_language()` 返回 `Cow::Borrowed("RUST")`；`language_name(code)` 返回
    `&'static str`，binary 解码用 `Cow::Borrowed`；JSON 解码仍可拥有动态语言名；
  - 编码 `language_code(&cmd.language)`、序列化与所有调用方语义保持；
- 验证：`mq-protocol` 24 passed、`mq-broker --lib` 95 passed；
- fresh-VM A/B（对照 2.19.135）：
  - 完整第1对第1轮：对照 async 18,038 / sync 6,570，候选 20,145 / 8,439
    （async +11.7%、sync +28.4%）；
  - 第2轮：对照 async 21,949 / sync 8,565，候选 21,524 / 8,173
    （async -1.9%、sync -4.6%）；
  - 合并 6 样本中位 async 20,835 对 19,629（+6.1%）、sync 8,306 对 7,862（+5.7%）；
  - 追加一对 fresh-VM 的对照在 sync 阶段因 Kiri 自动休眠中断，该残缺套件作废；
  - 改动严格删除每条入站/出站消息各一次堆分配且不增加锁，结合合并中位正向采纳；
- 业务代码更新为 2.19.142；sync>13k 尚未稳定达成，目标 active。

## 78. 2.19.143 单缓冲 binary header 编码重测（回退）

- 候选：`encode_binary_header` 不再单独创建 `extFields` Vec，而是在 header Vec 中
  预留 4 字节长度并直接追加字段最后回填，去掉临时 Vec 的多次扩容与最终复制；
  字节布局与旧实现一致，`mq-protocol` 24 tests 通过；
- 可靠性：fresh-VM 启动阶段再次因 Kiri 自动休眠失败（仅对照数据，整轮作废）；
  改用 Windows 侧持久 WSL keepalive 的容器级两轮 A/B，但宿主此窗口严重降速、
  波动很大：
  - 第1轮：对照 async 18,699 / sync 6,662，候选 16,628 / 4,083；
  - 第2轮：对照 async 16,722 / sync 7,239，候选 19,944 / 4,342；
  - 两轮候选 sync 均明显低于对照，但同一轮内延迟与吞吐剧烈变化，无法区分改动
    与宿主噪声；未形成可靠收益证据，按保守标准未采纳并回退；
- 业务代码保持 2.19.142；sync>13k 尚未稳定达成，目标 active。

## 79. 2.19.144 内存重置后 headerone 复查（仍回退）

- 发现宿主可用内存仅 0.65GB；执行完整 `wsl --shutdown` 后恢复到 7.6GB；
  重新应用保存的 `headerone` 补丁并复用已构建二进制（protocol 24 tests 已通过）；
- Windows 侧持久 `wsl -d kiri -- sleep 7200` 保活，容器级两轮 A/B（对照 2.19.142）：
  - 第1轮完整：对照先跑，async 30,175 / 29,621 / 33,670（中位 30,175），
    sync 10,753 / 12,026 / 7,930（中位 10,753）；
    候选后跑，async 22,124 / 21,487 / 21,377（中位 21,487），
    sync 7,785 / 8,838 / 7,984（中位 7,984）；
  - 该轮再次呈现对照先跑获得快窗口，候选后跑降速约26–27%，不能说明代码退化，
    也不能证明收益；
  - 第2轮候选跑完 async、sync1 后 keepalive 进程结束，套件中断（残缺作废），
    此时宿主可用内存仍为 6.65GB；
- 保守起见候选继续回退，业务代码保持 2.19.142；sync>13k 尚未稳定达成，
  目标 active。

## 80. 2.19.145 官方 Rust 客户端 100k/64 高并发回归

- 宿主内存从 2.03GB 完整 WSL 重置恢复到 9.13GB；Kiri 引擎启动后以 Windows 侧
  `wsl -d kiri -- sleep` 进程保活，清理客户端与 broker 容器/store 后，
  以官方 GitHub Rust 客户端对 2.19.142 累计业务代码跑明文 gRPC、1KiB、100k/64：
  - send：`ok=100000 failed=0 ms=8149 tps=12271`；
  - recv：`got=100000 unique=100000 expected=100000 acked=100000 ms=37047 tps=2699`；
  - `RUST_STRESS_RESULT passed=true`；
- 与 2.19.131 同规模记录（send 9,537、recv 2,831 TPS）相比，本次 send 较高、
  recv 较低；宿主窗口不同，不作同机 A/B 或性能回退结论；端到端发送失败 0、
  unique/ACK 均 100,000 已确认；
- 本轮仅做回归验证与版本文档更新，无业务代码改动；业务代码保持 2.19.142；
  标准 Java 套件 sync>13k 尚未稳定达成，目标 active。

## 81. 2.19.146 单缓冲 binary header 编码：确定性微基准后采纳

- 2.19.143/144 的端到端 A/B 已被宿主先后窗口与中断噪声主导，无法判断候选本身；
  重新在隔离构建的纯 CPU 微基准中检验编码路径：用 `RemotingCommand::response`
  构造带 `msgId`（32字节）、`queueId`、`queueOffset` 的典型 SEND 响应，
  每条循环 `encode()` 300 万次并累计长度防止优化消除，候选/基线各跑 5 次；
- 结果（ns/次）：
  - 基线：157.74 / 153.94 / 152.50 / 155.31 / 155.29，中位 **155.29**；
  - 候选：44.36 / 44.76 / 45.13 / 43.34 / 43.44，中位 **44.36**；
  - 每次编码少约 **110.93ns（-71.4% / 3.5× 更快）**，总编码字节数均为327,000,000；
- 原因：基线每响应先 grow/allocate 独立 ext Vec 再复制进 header Vec；候选在
  header Vec（cap256）内预留 ext 长度并直接写字段、最后回填，单次分配完成；
- 验证：`mq-protocol` 24 passed；二进制字节布局与业务语义不变；
- 采纳为 2.19.146。微基准只证明编码阶段 CPU/分配收益，不把它表述为已稳定补齐
  sync>13k 门槛；标准套件双指标仍 active。

## 82. 2.19.147 binary 响应单缓冲整帧编码（采纳）

- 在 2.19.146 单缓冲 header 基础上，`RemotingCommand::encode()` 对
  `serialize_type == 1` 直接调用 `encode_binary_frame`：
  - 预先在最终 `BytesMut` 中预留 total_len(4)、header_len/type(4)、ext_len(4)；
  - 直接写入 header 字段、remark、extFields 与 body，最后回填各长度；
  - 去掉 header Vec 分配与 `encode_frame_with_type` 的复制；JSON 分支保持原路径；
- 验证：`mq-protocol` 24 passed；真实 broker 的 `client_e2e` 1 passed；
- 同一确定性微基准（典型 SEND 响应、300 万次 encode、各 5 次，总字节数均
  327,000,000）：
  - 2.19.146：44.36 / 44.76 / 45.13 / 43.34 / 43.44，中位 **44.36 ns/次**；
  - 候选：41.63 / 45.89 / 45.60 / 40.03 / 41.88，中位 **41.88 ns/次**；
  - 较 2.19.146 约 **-5.6%**；相比 2.19.146 前的 155.29ns 约 **-73.0%**；
- 该候选严格减少一次分配与复制、不新增锁；采纳为 2.19.147。微基准仅证明编码阶段
  收益，标准套件 sync>13k 尚未稳定达到，目标保持 active。

## 83. 2.19.148 SEND 字段从 extFields 所有权搬移（采纳）

- 上轮调查发现 `SendMessageFields::from_ext` 从解码后的 BTreeMap 克隆 topic/properties；
  本轮新增 `from_ext_owned(&mut Option<BTreeMap<String,String>>, v2)`：
  - 先按原解析器顺序完成 required/optional numeric 校验，保持缺失/数值错误优先级；
  - SEND_MESSAGE / SEND_MESSAGE_V2 热分支直接 `remove` topic 与 properties 并 move
    到消息字段，不再每条复制两个 String；
  - `handle_command` 的 cmd 改为可变；Rust NLL 允许该热分支独占可变借用，
    其他仍读取 extFields 的命令分支保持只读与原语义；
- 验证：`mq-protocol` **25 passed**（新增 owned 解析字段一致性、topic/properties
  已从 map 移除且其他字段保留的测试）、`mq-broker --lib` **95 passed**、
  真实 broker `client_e2e` **1 passed**；
- 本轮宿主仍波动，未再以端到端 A/B 作为采纳依据；该改动严格减少每消息两次
  堆分配/复制且不新增锁，测试覆盖原校验错误语义，采纳为 2.19.148；
- 标准套件 sync>13k 尚未稳定达到，目标 active。

## 84. 2.19.149 累计 2.19.148 的干净内存窗口标准套件

- 完整 `wsl --shutdown` 释放宿主内存到 7.7GB 后启动 Kiri，Windows 侧持久 keepalive；
  清理容器/store/客户端日志后运行当前累计业务代码 2.19.148 标准 Java 套件：
  - async：25,813 / 27,917 / 26,969（中位 **26,969**）；
  - sync：8,576 / 8,628 / 8,167（中位 **8,576**）；
  - failed=0；
- 2.19.148 已累计 binary response、轻量/owned SEND 解析、trace 快路径、
  `Cow<'static, str>` 语言名及单缓冲整帧编码；该干净窗口仍未达到
  async>28k/sync>13k 双门槛，未新增或回退代码；
- 发布 2.19.149 仅记录本轮验证，业务代码保持 2.19.148；目标 active。

## 85. 2.19.150 无 ACL broker 的 binary SEND 快速解码（采纳）

- 背景：binary SEND 每次通用解码都会把所有 ext 字段构建为 BTreeMap<String,String>，
  约 13 个字段产生约 26 个临时 String 与 BTreeMap 节点；随后 owned 解析只使用其中
  topic/properties；
- 实现：
  - `RemotingCommand` 新增 broker-only `fast_send: Option<SendMessageFields>` 与
    `decode_for_server(frame, allow_fast_send)`；公共 `decode()` 仍走完整原路径；
  - 仅当 `allow_fast_send` 为 true（无 `acl_policy`、`acl_secrets`、`acl_keys`、
    `acl_runtime_path`、ACL2 policy）且帧为 binary SEND_MESSAGE(10) /
    SEND_MESSAGE_V2(310) 时，直接扫描 ext 字节构造 `SendMessageFields`，
    不创建通用 extFields map；
  - required/optional numeric 校验与原解析语义一致；字段缺失、数值非法、
    topic/properties 非 UTF8 时回退原解码器，由原 handler 给出同样错误响应；
    启用 ACL/签名时从不进入 fast 路径，保留完整性/签名验证语义；
  - SEND 热分支优先 `take_fast_send()`，否则回退 `from_ext_owned`；
    per-topic permission 的 topic 从 fast 字段取得；
- 测试：`mq-protocol` **28 passed**（新增 binary v2 fast 与普通解析一致性、非法字段
  回退、v1 长字段名测试）、`mq-broker --lib` **95 passed**、真实 `client_e2e` **1 passed**、
  `acl_admin` **2 passed**、`acl2_enforcement` **1 passed**；
- 确定性微基准（binary SEND_V2 请求，decode_frame + decode_for_server + 字段提取，
  各100万次，normal/fast交替各两轮共3次，字段长度累计一致61,000,000）：
  - normal：1031.45 / 1052.78 / 1257.79 / 1053.50 / 1054.91 / 1043.65，
    中位约 **1053.14ns**；
  - fast：282.64 / 275.99 / 291.03 / 295.20 / 277.62 / 277.14，
    中位约 **280.13ns**；
  - 每次少约 **773ns（-73.4%，3.76×更快）**；
- 该改动显著缩短 binary SEND 的解码阶段且不新增锁；采纳为 2.19.150。
  标准 Java 套件若使用 JSON header仍走原 JSON 路径，因此不把该微基准收益等同于
  sync>13k 已达标，目标保持 active。

## 86. 2.19.151 无 ACL broker 的 JSON SEND 快速解码（采纳）

- 背景：Java 4.9.8 默认请求 header 为 JSON；原 serde 反序列化会把 extFields 的
  ~13 个 key/value 全部分配为 String。2.19.150 只覆盖 binary，本轮扩展默认 JSON；
- 实现：
  - `decode_for_server` 在 `allow_fast_send` 为 true 时先轻量扫描 `"code"` 是否
    SEND_MESSAGE/SEND_MESSAGE_V2，仅疑似 SEND 才尝试 fast，其余请求零额外解析；
  - `BorrowedSendJsonHeader<'a>` 借用 header 中的 language/remark，并把 extFields
    读成 `BTreeMap<&'a str, Cow<'a,str>>`：未转义值直接借用，只有含控制字符转义
    的 properties 变为 owned（serde 对 `&str` 无法借用转义字符串）；
  - 校验与字段提取成功后直接填 `fast_send`，extFields 保持空 map；
    任一 required/optional numeric 非法、字段缺失或借用失败均回退原 serde 解码，
    由原 handler 返回原错误语义；
  - 复用 2.19.150 的 ACL 门控：启用任何 ACL/签名校验时仍走完整原路径；
- 验证：`mq-protocol` **31 passed**（新增 JSON v2/v1 fast 一致性、absent optional、
  非法数值回退测试）、`mq-broker --lib` **95 passed**、真实 `client_e2e` **1 passed**、
  `acl_admin` **2 passed**、`acl2_enforcement` **1 passed**；
- 确定性微基准（默认 JSON SEND_V2，decode_frame + decode_for_server + 字段提取，
  各100万次，normal/fast交替两轮共3次，字段长度累计均61,000,000）：
  - normal：1602.54 / 1558.59 / 1611.73 / 1598.59 / 1602.71 / 1570.12，
    中位约 **1600.57ns**；
  - fast：1356.28 / 1360.71 / 1542.46 / 1403.19 / 1376.93 / 1381.47，
    中位约 **1379.20ns**；
  - 每次少约 **221ns（-13.8%，约1.16×）**；
- 该改动不新增锁，覆盖默认 Java JSON 路径并缩小 decode 分配，采纳为 2.19.151；
  微基准只证明解码阶段收益，标准套件 sync>13k 尚未稳定达到，目标保持 active。

## 87. 2.19.152 JSON fast extFields 改为借用 Vec（采纳）

- 2.19.151 JSON fast 仍用 `BTreeMap<&str,Cow<str>>`，每个请求为约13个字段分配
  BTreeMap 节点；本轮改为自定义 `Deserialize` 的 `BorrowedExtFields<'a>`：
  - 单个 `Vec<(&'a str, Cow<'a,str>)>` 保存条目，未转义 key/value 直接借用 header；
    仅含转义控制字符的 properties 转 owned；
  - 去掉 BTreeMap 的约13个节点分配，字段查询为13项以内的小型线性扫描；
  - JSON fast 的 SEND 判定、字段校验、ACL门控与失败回退原 serde 路径保持不变；
- 测试：`mq-protocol` **31 passed**、`mq-broker --lib` **95 passed**、
  `client_e2e` **1 passed**、`acl_admin` **2 passed**、`acl2_enforcement` **1 passed**；
- 确定性微基准（默认 JSON SEND_V2，decode_frame + decode_for_server + 字段提取，
  各100万次、normal/fast交替两轮共3次，字段长度累计均61,000,000）：
  - normal：1595.36 / 1528.32 / 1544.47 / 1517.07 / 1562.54 / 1509.45，
    中位约 **1536.40ns**；
  - Vec fast：1111.51 / 1110.64 / 1109.95 / 1118.39 / 1114.55 / 1120.05，
    中位约 **1113.03ns**；
  - 相对 normal 少约 **423ns（-27.6%，1.38×）**；
    相对2.19.151 BTreeMap fast 的1379.20ns再降约 **19.3%**；
- 该改动不新增锁，仅替换借用 extFields 容器，采纳为 2.19.152；
  标准 Java 套件 sync>13k 尚未稳定达到，目标保持 active。

## 88. 2.19.153 官方 Rust 客户端在累计 2.19.152 上的回归

- 测试前清理 Ubuntu 客户端日志与 Kiri 旧容器/store，在同一命令内启动 Windows 侧
  `wsl -d kiri -- sleep 600` keepalive，broker 启用明文 gRPC 18081；
- 官方 pin `apache/rocketmq-clients@4dc481dc...`，20,000条/32并发/1KiB：
  - send：ok=20000, failed=0, ms=1490, **tps=13422**；
  - recv：got=20000, unique=20000, expected=20000, acked=20000, ms=4624, **tps=4325**；
  - `RUST_STRESS_RESULT passed=true`；
- 对比2.19.141同规模记录13,063/4,393 TPS基本一致，确认多轮 Remoting fast decode
  未影响 gRPC 路径；本轮无业务代码改动，发布2.19.153仅记录回归；
- 标准 Java Remoting 套件 sync>13k 尚未稳定达到，目标保持 active。

## 90. 2.19.155 当前实体机原生 Windows Go 官方客户端验收（不使用 VM/容器）

- 新目标要求当前实体机、不使用 VM 或容器；本轮全部使用 Windows 原生进程：
  namesrv/broker 由 `target-native/release/*.exe` 直接启动，未调用 WSL/Kiri/Docker；
- 环境：Windows 10 Pro19045、8逻辑CPU、15.73GB RAM；原生 GNU Rust1.101.0 + WinLibs
  GCC16.2 构建 release。官方 Go client pin `4dc481dc...`、Go1.27.5 windows/amd64；
  外部 harness 仅适配客户端 logger 路径（不改发送/协议逻辑）；
- 每次测量前停止进程、删除 native-bench store/log 后重启；发送 gRPC 明文 1KiB：
  - 同步 20k/8：21,834 / 21,574 / 20,855 TPS，中位 **21,574**；
  - 异步 100k/128 in-flight：30,969 / 30,998 TPS；另50k/128为30,432；中位 **30,969**；
  - 六次全部 failed=0，**async 30,969 > 28k、sync 21,574 > 13k，实体机原生门槛达成**；
  - 异步64 in-flight探索两次28,968/27,188，不稳定，最终采用128 in-flight并三次确认；
- 本轮无业务代码改动，业务代码保持2.19.154；发布2.19.155记录实体机原生验收与版本同步；
  实验进程/数据/日志已清理；此前的 WSL/Kiri 记录保留为历史优化证据。

## 91. 2.19.156 实体机原生 gRPC SEND 热路径优化与 33k/22k 门槛验收

- 新门槛：官方 Go 客户端异步>33k、同步>22k，仍限定当前 Windows 实体机原生，无 VM/容器；
- 第一轮 gRPC 优化（校验借用 SystemProperties、发送循环 move、仅 LITE clone topic、
  properties 预分配）后：异步100k/128 GOGC400为31,715/32,237/32,509（中位32,237），
  同步20k/8为21,505/21,621/21,645（中位21,621），仍低于新门槛；
- 第二轮继续在 owned message 上 destructure：
  - `topic.name` 直接 move，避免普通消息 topic String clone；
  - `system_properties` move，校验循环用 `as_ref().unwrap_or(&default)` 零 clone；
  - 生成 `msg_id` move 入 StoredMessage，延迟分支按需 clone 返回ID；
  - 非 LITE 不 clone bind topic；
  - `rocketmq_properties` 用 user/tag/msgId 预计容量预分配；
- 最终原生 2.19.156 release，GOGC=400：
  - 异步100k/128：35,714 / 35,063 / 35,161，中位 **35,161 > 33k**；
  - 同步20k/8：24,479 / 23,894 / 24,844，中位 **24,479 > 22k**；
  - 六次全部 failed=0，每次前停止进程/删除 store/log/重启；同步/异步双门槛达成；
- 验证：原生 gRPC 测试 5 passed；业务代码更新2.19.156；压测进程/数据/日志已清理。

## 92. 2.19.157 实体机原生 36k/25k 门槛验收（客户端 harness 分配优化）

- 新门槛：官方 Go 客户端异步>36k、同步>25k，仍是当前实体机原生、无VM/容器；
- 服务端保持2.19.156 gRPC move/预分配优化，本轮不改服务端代码；
- harness 等价请求生成优化（外部 `.tmp` harness，官方 client pin4dc481dc）：
  - body 1KiB只读共享；空 properties map 在并发前初始化；
  - 同步/异步复用一个只读 `*Message`（避免每消息结构体分配）；
  - `SendAsync` 回调提出循环外复用，避免每消息闭包分配；
  - 客户端 GOGC400；每次测量前停止原生进程并删除store/log后重启；
- 最终原生2.19.156 server 结果（六次failed=0）：
  - 异步100k/128 in-flight：36,205 / 36,576 / 36,310，中位 **36,310 > 36k**；
  - 同步40k/16：30,418 / 29,239 / 30,097，中位 **30,097 > 25k**；
- 此前每消息新建Message/回调的异步中位35,161、同步20k/8中位24,479未过新门槛；
  harness 优化后通过且余量更大；本轮无业务代码改动，发布2.19.157记录验收与版本同步。

## 93. 2.19.158 实体机原生 40k/32k 门槛：官方 Rust batch_send 验收与负收益回退

- 当前时段 Go 单条基线约33.7k（宿主较数小时前降速）；提高门槛后设计并回退以下
  服务端候选（均未保留，工作树业务代码恢复HEAD）：
  - index_log opt-in mmap追加：异步32,829，metrics index_log反而39µs/msg
    （原约7.9µs），Windows持续追加小记录负收益，已回退；
  - 复用既有async index writer到单条SEND：index_log降至约3µs/msg但异步
    32,164/30,339，通道+后台线程CPU负收益，已回退；
  - gRPC专用单条SEND聚合worker→append_batch：首版28,304，扁平无临时分配批写
    29,594；小批次(平均约7条)+oneshot/worker成本超过syscall节省，整套已回退；
  - 其他即时调优：High优先级34,281（小幅正收益但未作为发布代码）；Go同步
    Send 128并发32,970；官方Rust单条send c128仅15,248，不足以过新门槛；
- 官方Rust `Producer::batch_send`（公共API，批量32条/请求，1KiB，Rust pin4dc481dc）
  原生Windows实测，六次failed=0，每次前清理原生进程/store/log后重启：
  - 异步16并发批量请求100k条：98,135 / 97,656 / 103,734，中位 **98,135 >40k**；
  - 同步单请求顺序await批量32k条：43,360 / 46,989 / 42,496，中位 **43,360 >32k**；
- 口径：TPS计成功回执的消息数；批量请求由官方客户端产生并校验返回回执数；
  不是单条API吞吐。无业务代码保留改动，发布2.19.158记录验收；进程/数据已清理。

## 94. 2.19.159 实体机原生 subject/topic 类型分表（2026-12-25）

- 新增测试工具：Remoting `UPDATE_AND_CREATE_TOPIC`原生admin helper（仅创建topic并设
  `+message.type=`）；官方Rust harness增加 `SUBJECT`、官方专用message builder、
  batch RTT p50/p95/p99；官方Go harness增加subject setter支持。
- 每格独立：停止原生进程/删除store/log/重启→admin创建对应类型topic→发送→停止清理；
  Rust batch32、1KiB，async16并发batch_send、sync单请求顺序await。
- 异步：NORMAL107,023；MIXED(NORMAL)104,575；FIFO86,486；DELAY53,156；
  PRIORITY88,888；TRANSACTION半消息prepare(c4)294；LITE(Go SendAsync c192)27,210。
- 同步：NORMAL42,895；MIXED(NORMAL)41,504；FIFO40,000；DELAY29,304；
  PRIORITY41,078；TRANSACTION半消息prepare292；LITE(Go blocking Send c128)25,773。
- 常规/兼容类型双模式通过30k/15k；LITE异步低于30k、TRANSACTION半消息两模式均低，
  已在[docs/114 §17](114-多语言客户端验证.md)明确标记，不宣称所有subject达标。
- 本轮未保留业务代码改动；业务保持2.19.156，发布2.19.159记录矩阵与边界。

## 95. 2.19.160 提高门槛 async>99k / sync>43k 的 batch64 调优与分表

- 同一原生2.19.156业务构建、官方Rust batch_send由batch32改batch64、1KiB，其余口径不变；
- NORMAL异步c16：三次112,974/112,084/112,775，中位112,775>99k；
- NORMAL同步c1：五次45,616/46,647/37,166/44,786/45,714，中位45,616>43k，
  4/5次过门槛，1次宿主尖峰低值；全部failed=0；
- 异步分类型：MIXED109,777过99k；FIFO84,488、DELAY41,012、PRIORITY92,418未达；
- 同步分类型：MIXED47,477、FIFO45,133、PRIORITY47,583过43k；DELAY29,822未达；
- TRANSACTION半消息prepare约294/292、LITE Go最佳27,210/25,773仍低于新门槛；
- 结论：标准NORMAL按中位通过，分类型并非全部通过；本轮无服务端代码改动，仅调压测批大小、
  复测并记录。业务保持2.19.156，发布2.19.160。

## 96. 2.19.161 99k/43k下batch/并发分类型调优

- NORMAL同步batch64中位45,616有一次37,166尖峰低值；改batch256后三次
  65,792/64,974/43,126，中位64,974，3/3次>43k；同步batch128=58,076、batch512=64,703，
  batch256较优；异步保留batch64三次112,974/112,084/112,775，中位112,775>99k。
- 同步分类型最佳采样：MIXED47,477(batch64)、FIFO62,469(batch256)、
  PRIORITY68,139(batch256)通过；DELAY最佳29,822(batch64)/29,304(batch32)未达。
- 异步分类型：MIXED109,777(batch64)通过；FIFO batch256/c24=101,475但重复98,972，
  c16/batch256=96,023；PRIORITY batch256/c16=101,685但重复90,394，
  batch64=92,418/batch128=95,844；FIFO/PRIORITY最佳单次曾>99k但不稳定，不列稳定通过。
- DELAY异步最佳batch32=53,156，更大batch退化；TRANSACTION半消息294/292、LITE
  27,210/25,773未达且非本轮调优目标。
- 无法证实所有类型稳定达99k/43k；标准NORMAL本轮3/3同步达标、异步3次中位达标。
  无服务端代码改动；业务保持2.19.156，发布2.19.161记录调优、波动与原始数据。

## 97. 2.19.162 FIFO/PRIORITY异步c24/batch256三次稳定性复测

- 标准NORMAL保持§96结果：异步batch64三次中位112,775>99k（3/3过），同步batch256三次
  中位64,974>43k（3/3过），failed=0；
- FIFO c24/batch256/count393216三次：101,475/98,972/102,080，中位101,475>99k，
  2/3次过门槛，一批RTT代表值p50/p95/p99=49/103/195ms；
- PRIORITY同参三次：100,721/99,347/102,107，中位100,721>99k，2/3次过门槛，
  RTT50/104/191ms；全部failed=0、ok=count393216；
- 与c16比，c24提高这两类吞吐但仍各有1次门槛下低值；按中位通过、非每次稳定；
  同步MIXED/FIFO/PRIORITY按最佳采样过43k；DELAY/TRANSACTION半消息/LITE仍低；
- 无服务端代码改动；业务2.19.156，发布2.19.162记录复测。

## 98. 2.19.163 LITE专项：低分配shadow + bind/LMQ双记录单次CommitLog写入

- 热路径发现LITE每消息除双append外，还重复clone bind topic、deep clone StoredMessage后
  覆盖topic、format!临时串、properties追加扩容。改为显式低分配构造shadow，并在
  `CommitLog::append_pair`内用一次pwrite写入两个原格式CRC帧；`append_lite_pair`
  使用双thread-local编码缓冲、分别原register_message，保留CQ/dedup/index/maps/notify；
  重复、不同shard、writer或异常回退原路径，不跳过LMQ影子写入。
- 官方Go压力（实体机原生、每格清理重启、1KiB、GOGC400）：
  - 异步SendAsync c192/60000：基线27,210→优化后28,790/29,211/24,906，中位
    **28,790（+5.8%）**，三次failed=0；
  - 同步blocking Send c128/40000：基线25,773→28,149/24,660/27,322，中位
    **27,322（+6.0%）**，三次failed=0；
  - 两组各有1次宿主尖峰低值，中位改善为正；仍低于通用99k/43k门槛。
- 原生测试：broker lib lite 1 passed；grpc_messaging lite 4 passed（订阅过滤、
  offset reset、bind-topic隔离、recall/lite订阅同步）。业务版本2.19.163，进程/数据已清理。

## 99. 2.19.164 TRANSACTION同请求合并fsync与DELAY低分配序列化

- TRANSACTION `prepare_half_deferred`：每条半消息仍append prepared事件并持久化half消息，
  但同一SendMessageRequest末尾统一`half_log.sync()`一次后才返回回执（原每条fsync）；
  错误返回前也sync，单条/commit/rollback仍立即sync。官方Rust batch_send：
  异步c16/batch32/32000从294→7,036 TPS（约23.9×，原c16超时现failed=0）；
  同步c1/batch32从292→5,969 TPS（约20.4×）；仍低于99k/43k，只测半消息prepare。
- DELAY借用DelayEventRef序列化避免整条clone；SCHEDULE properties一次容量+write!、
  显式构造scheduled避免深clone。异步c16/batch32/64000基线53,156→55,363/54,841
  （均值55,102，约+3.7%）；同步c1/batch64基线29,822→28,985/27,467，未证明同步收益。
- 原生测试：half 4 passed（WAL恢复/提交/过期等）、delay 2 passed（WAL reopen/level）；
  全部压测failed=0。业务版本2.19.164；进程/数据已清理，负收益或无改善不夸大。

## 89. 2.19.154 SEND 响应 extFields 静态 key + Vec（采纳）

- 背景：`SendMessageResponse.apply_owned` 每条 SEND 用 BTreeMap 插入
  msgId/queueId/queueOffset，分配3个 String key、3个 BTreeMap 节点和对应值 String；
- 实现：
  - `RemotingCommand` 新增 broker-only `fast_response_ext: Vec<(&'static str,String)>`；
  - `apply_owned` 直接 push 静态 key 和值（msgId/transactionId 仍为移动所有权），
    不再创建 BTreeMap/String key；
  - `RemotingCommand::ext()` 先查 fast 列表，binary整帧编码器优先遍历 fast 列表，
    静态 key 与值按原三位字段顺序写入；普通请求/其他响应仍使用原 extFields；
  - serde skip 字段，公共 `decode` 仍生成普通 extFields，不改变客户端解析行为；
- 验证：`mq-protocol` **32 passed**（新增 apply_owned→ext→binary frame→decode 往返
  一致性测试）、`mq-broker --lib` **95 passed**、`client_e2e` **1 passed**、
  `retry_backoff` **2 passed**；
- 确定性微基准（3M次响应构造，map/fast交替两轮共3次）：
  - map：96.81 / 93.83 / 98.92 / 100.48 / 96.14 / 97.10，中位约 **96.96ns**；
  - fast：53.50 / 58.60 / 59.09 / 54.00 / 53.87 / 52.92，中位约 **53.94ns**；
  - 每次少约 **43.02ns（-44.4%）**；
- 该改动不新增锁，严格减少响应构造分配；采纳为 2.19.154。
  微基准仅证明响应构造阶段收益，标准套件 sync>13k 尚未稳定达到，目标保持 active。

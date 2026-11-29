# RocketMQ 对标实施状态（R274–R294）

> 日期：2026-11-29  
> 结论：存储/事务/广播取得实质进展；Proxy/gRPC 数据面、Controller 兼容、20 位文件名、Complete Trace/SQL92 仍未完成。不能宣称完整 RocketMQ 兼容。

---

## 1. 已完成

| 项 | 轮次 | 证据 |
|---|---|---|
| IndexFile 结构（420,000,040B） | R274 | `mq-store/src/index.rs`、单测 |
| IndexFile 接入 Broker + key/time 查询 + `/index/query` | R275 | `store.rs`、单测 |
| sync/async 刷盘 | R276 | `--flush-disk-type`、单测 |
| IndexFile mmap | R277 | `memmap2`、单测 |
| 默认 CommitLog 1GB / CQ 30 万条 | R278 | 常量测试 |
| 广播模型识别 + Broker offset 跳过 | R279 | 单测 |
| 广播 Java E2E 20/20 + 20/20 | R280 | `MqRustBroadcast` |
| 事务内部 Topic 常量 + Op WAL | R281 | `mq-txn`、`op_half` |
| Half 写入 `RMQ_SYS_TRANS_HALF_TOPIC` | R282 | 单测 |
| Op 写入 `RMQ_SYS_TRANS_OP_HALF_TOPIC` CQ | R283 | 单测 |
| op_done checkpoint | R284/R286 | 单测 |
| Half 原地址属性 + `/tx/op` | R285 | 单测/路由 |
| CommitLog 读 mmap | R287 | `Mmap`、恢复测试 |
| CQ repair 生命周期修复 | R289 | `self.cq.clear()` |
| CQ 读 mmap | R290 | 重开映射测试 |
| 事务 check-back 默认 60s/4h/15 | R291 | CLI 默认值 |
| 2C8G 600s | R292 | 353,152/15,104，p99 18.37s |
| `/tx` 过滤 op_done、`/tx/op?limit` | R293 | 单测/路由 |

---

## 2. 未完成

### P0 存储/布局

- CommitLog 20 位起始偏移文件名；
- CQ 20 位文件名；
- CommitLog/CQ 固定大小预映射；
- CQ 写 mmap；
- 与 RocketMQ 文件级互操作（哈希/格式差异）。

### P1 事务/接入

- Half/Op offset 级 checkpoint 对比（当前按 msg_id 集合）；
- Half 从属性反解原地址；
- `QUERY_MESSAGE` Java 请求码；
- Proxy 组件 + gRPC 数据面；
- 5.x gRPC SDK 兼容。

### P2 生态/HA

- Controller/DLedger 兼容（SyncStateSet/MasterEpoch/EpochFile）；
- Trace Topic（`RMQ_SYS_TRACE_TOPIC`）与完整 Trace 协议；
- SQL92 完整语法/BloomFilter；
- 8C/SSD 性能矩阵；
- 写 mmap 后的崩溃/掉电测试。

---

## 3. 质量门禁

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace       103 项通过
docs consistency: OK
```

Java E2E：

```text
MqRustBroadcast broadcast: first=20 second=20
```

---

## 4. 关键边界

- 当前是“4.9.8 Remoting 子集 + 自研 Half/Op + 自研 Raft/TC”，不是 RocketMQ 存储/事务/HA 的内部兼容实现；
- 5.x 仅 Remoting SDK 子集可用，gRPC 数据面/Proxy 未实现；
- IndexFile 哈希为 CRC32C，不与 Java `UtilAll.hash` 文件级互操作；
- 性能数据是 Kiri 单机容器条件，不代表 RocketMQ 官方 benchmark。

---

## 5. 建议下一步

1. R7：Proxy + gRPC 数据面（或明确 out-of-scope）；
2. R4：20 位文件名 + 固定映射；
3. R8：Controller 兼容性设计；
4. R9：Trace Topic + SQL92 完整；
5. R10：8C/SSD 性能矩阵。

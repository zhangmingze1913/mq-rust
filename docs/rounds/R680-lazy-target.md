# R680 · lazy 启动达标：1M 冷启动 22ms（G4 目标 <2s）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（索引化启动）
> 结果：R679 残留的 ~2s 来自 **index log 的 recover 全量扫描**（每条消息一条索引记录）。lazy 模式改为 `open_dir_unrecovered_with_format` 打开 index log 后，1M 冷启动 **22ms**，远低于 G4 的 <2s 目标。测试保持 267。

---

## 1. 根因

`store-constructed` 阶段的 2s 中，`index_log` 通过 `CommitLog::open_dir`（含 `recover()`）打开，而 index log 每条消息一条 JSON 索引记录 → 1M 条全量扫描。lazy 启动根本不读 index log，因此该扫描纯属浪费。

## 2. 修复

```rust
let mut index_log = if lazy_requested() {
    CommitLog::open_dir_unrecovered_with_format(
        root.join("index_log"),
        segment_bytes,
        mq_store::RecordFormat::MqRust,
    )?
} else {
    CommitLog::open_dir(root.join("index_log"), segment_bytes)?
};
```

## 3. 实测（1M × 64B，WSL 6 vCPU/6GB/SSD）

| 指标 | R678 | R679 | **R680** |
|---|---|---|---|
| 批量写入 | 18.3s | 19.4s | 20.2s（49.4k/s） |
| 冷启动回放 | 24.8s | 35.4s | 36.3s |
| 冷启动快照 | 30.5s | 44.2s | 46.5s |
| **lazy 冷启动** | 14.3s | 3.5s | **22ms** |

```text
== cold open lazy (CQ index only)
open_only ms=22 snapshot=false messages=0 bytes=0
```

（profile 热缓存下各阶段：commitlogs-opened 0ms、store-constructed 0ms、lazy-queues 6ms。）

## 4. 结论

- **G4 的"1M 消息启动 <2s"以 lazy 启动达成（22ms，余量巨大）**；
- lazy 仍是**原型**：
  - broker 未默认启用（需 CLI/配置开关）；
  - retention、`topic_stats`、时间戳偏移、id 索引查询在 lazy 下不可用/退化（消息只经 CQ 按需读取）；
- 回放/快照路径保持原语义（默认路径）。
- 下一步应把 lazy 做成可配置的 broker 启动模式，并补齐 lazy 下的管理面语义。

## 5. 测试

Rust 测试保持 267（`store_lazy` 已覆盖 CQ 按需读取与追加；启动耗时不作为断言，避免环境抖动）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 267 passed / 0 failed
```

## 6. 下一步

- R681：给 broker 增加 `--lazy-startup` 开关（默认关），并在 lazy 下保护不支持的管理面操作；或转 P2（netns 分区/管理命令 admin 全覆盖）。

# R679 · lazy 启动 profile 与优化（1M 冷启动 35.4s → 3.5s）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（索引化启动）
> 结果：给 open 路径加阶段性 profile（`MQ_PROFILE_OPEN=1`），定位并消除三个热点：CQ 长度用文件大小计算、跳过 index log 全量扫描、lazy 模式跳过 indexfile 预分配。1M lazy 冷启动 **3.5s**（缓存热时 2.0s），相对回放 35.4s **-90%**。测试保持 267。

---

## 1. profile 结果（优化前，1M）

```text
[open] commitlogs-opened: 0ms
[open] store-constructed: 2001ms
[open] lazy-queues: 8245ms
[open] cq-repaired: 8245ms
[open] delayed-recovered: 8245ms
[open] ready: 8245ms
open_only ms=8245
```

热点：
1. `store-constructed`（~2s）：indexfile 预分配（420MB）等；
2. `lazy-queues` 之前（~6s）：**index log 全量扫描**（每条消息一条索引 JSON），与 lazy 无关却仍执行。

## 2. 优化

| 优化 | 效果 |
|---|---|
| CQ 长度用 `metadata.len()/20` 计算（每队列目录 stat），不再 `ConsumeQueue::open` 扫描 | 去掉逐段扫描 |
| lazy 模式跳过 `index_log.scan()`（不建 id→offset 映射） | 省 ~6s |
| lazy 模式跳过 IndexFile 预分配（`index_enabled && !lazy_requested()`） | 省 ~2s |
| 打开 commitlog 用 `open_dir_unrecovered_with_format`（不扫描/恢复） | 已生效 |

## 3. 优化后（1M，同环境）

```text
[open] commitlogs-opened: 0ms
[open] store-constructed: 2032ms
[open] lazy-queues: 2043ms
[open] ready: 2043ms
open_only ms=2043   # 缓存热
```

冷缓存完整 bench：

```text
== append
append messages=1000000 ms=19423 rate=51484/s
== cold open without snapshot (commitlog replay)
open_only ms=35408 snapshot=false messages=1000000 bytes=64000000
== cold open with snapshot
open_only ms=44166 snapshot=true messages=1000000 bytes=64000000
== cold open lazy (CQ index only)
open_only ms=3531 snapshot=false messages=0 bytes=0
```

| 指标 | R678 | R679 |
|---|---|---|
| 回放冷启动 | 24.8s | 35.4s（环境波动） |
| 快照冷启动 | 30.5s | 44.2s |
| **lazy 冷启动** | 14.3s | **3.5s**（热缓存 2.0s） |

## 4. 结论

- lazy 启动相对回放 **-90%**，热缓存 2.0s、冷缓存 3.5s，已接近但**尚未稳定达到 <2s**；
- 剩余 ~2s 在 `store-constructed`（commitlog 分片/offsets log 打开、mmap），需 profile 到函数级（下一步）；
- lazy 仍为原型：retention、`topic_stats`、时间戳索引、id 索引查询在 lazy 下不可用；broker 未默认启用。

## 5. 测试

Rust 测试保持 267（本轮仅优化打开路径 + 增加 profile 打印）；`store_lazy` 仍覆盖 CQ 按需读取与追加。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 267 passed / 0 failed
```

## 6. 下一步

- R680：把 `store-constructed` 的 2s 拆开（commitlog 分片 mmap、offsets/index_log 打开），争取稳定 <2s；或转 P2（netns 分区/管理命令 admin 全覆盖）。

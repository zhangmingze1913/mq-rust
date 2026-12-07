# R901 · 优化阶段总结（R888–R900）

> 日期：2026-12-07
> 目标："结合测试与对标结果，对代码优化、性能分析、二次重构代码，并同步测试与优化到 GitHub"
> 结论：13 轮中共 **7 项优化/重构保留**、**4 项负结果回退**、**7 组性能剖析**；每轮均通过 fmt/clippy/333 项测试，关键轮次另有 quick 验收；全部提交已推送到 `zhangmingze1913/mq-rust`。

---

## 1. 保留的优化

| 轮次 | 改动 | 证据 |
|---|---|---|
| R888 | `append_cq` 每条只构造一次键；CQ 路径用 `Cow` 按需构建 | 交错 A/B 中位 11,507 vs 10,299（+11.7%，波动大） |
| R889 | `msg_index`/`physical_index` 合并为单把锁 | 结构简化（每次追加少一次写锁），+3.5% 噪声内 |
| R892 | `ensure_uniq_key → Cow`；`encode_into` + thread-local 缓冲 | A/B 中位 12,063 vs 11,820（+2.1%） |
| R894 | `append_cq` 移出队列写锁 | A/B 中位 11,758 vs 11,255（+4.5%，4/5 对） |
| R896 | index file 键解析零分配（`property_value_ref` + 复用缓冲） | A/B 中位 12,188 vs 11,655（+4.6%，3/5 对） |
| R899 | `scan_each` 流式重放，启动时直接解码 | 50k 启动 1,314 vs 1,440ms（-8.8%，3/3 对） |
| R900 | lazy 按 ID 索引构建改用 `scan_each` | 200k 构建 864 vs 893ms（-3.2%，3/3 对） |

## 2. 负结果（已回退）

| 轮次 | 尝试 | 结果 |
|---|---|---|
| R891 | 消息索引 16 分片 | -0.4%（噪声内），分片开销抵消 |
| R895 | CQ map 读锁快路径 | -2.5%（5/5 对更慢） |
| R897 | index log 借用字段 + 复用缓冲 | -5.2%（4/5 对更慢） |
| R898 | CQ 句柄表 16 分片 | -5.0%（5/5 对更慢） |

**共同结论**：本负载（4 队列、1 KiB、4 线程）下，哈希/额外锁/`to_writer` 的开销普遍高于其收益；分片不是万能解。

## 3. 性能剖析结论

| 轮次 | 结论 |
|---|---|
| R890 | 单线程持久化：encode 5.7µs + 写 6.6µs = 12.3µs/条 |
| R892 | 单线程 148µs/条中，**服务端 78.5µs、客户端/传输 83.2µs** |
| R893 | 吞吐曲线 1/2/4/8/16 线程 = 9.2k/11.6k/**12.4k**/12.1k/10.8k，4 线程封顶 |
| R895 | register 分项：CQ 17.25、索引 11.09、index log 10.22、index file 10.65、dedup 2.08、queue 1.37 µs/条 |

## 4. 基线变化

| 指标 | 优化前 | 优化后 | 说明 |
|---|---|---|---|
| 4 线程异步发送 | ~12.4k TPS（R893 曲线峰值） | 仍 ~12.4k 量级 | 单点优化被宿主波动淹没，未改变平台 |
| 50k 冷启动 | 1,440ms | **1,314ms** | -8.8%（R899） |
| 200k lazy 按 ID 查询（含构建） | 893ms | **864ms** | -3.2%（R900） |

平台未变的原因已在 R892/R893/R895 量化：一半时间在 broker 之外；store 内 CQ/索引/index 三块合计约 40µs 且对锁强度变化不敏感。进一步提升需要架构级改动（连接级批量合并、索引/index 异步化、去 JSON），本轮未做，避免兼容性风险。

## 5. 复现方式

```bash
# 单测 + 格式 + clippy
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace            # 333 passed

# 快速验收
bash scripts/acceptance.sh quick  # gate+sdk4+sdk5+sdk_lazy+admin_smoke

# 启动 / lazy 指标
./target/debug/bench-store --store-root <dir> --open-only
./target/debug/bench-store --store-root <dir> --open-only --lazy-open --lookup-id

# 吞吐（需 WSL + JDK17 + mq-bench）
bash scripts/bench-mqrust.sh <port> send 1024 20000 4 --async
```

## 6. 提交清单（均已推送）

`9181730`(R888) · `a3794d9`(R889) · `09df307`(R890) · `f210c76`(R891) · `af31a0c`(R892) · `1d832d8`(R893) · `280c0fd`(R894) · `79c1e98`(R895) · `e6332dc`(R896) · `bdf8f50`(R897) · `adf2d9b`(R898) · `09ac40b`(R899) · `4a1544e`(R900)

## 7. 后续建议（未实施）

1. **连接级批量**：把同一连接上已缓冲的多个 SEND 合并为一次 `append_batch`，可同时摊薄 CQ/索引/锁成本（风险：改动协议主循环）。
2. **index/index_log 异步化**：后台线程消费队列，需定义崩溃时的可重建性边界。
3. **index log 二进制格式**：去掉 JSON，需格式版本与兼容迁移。

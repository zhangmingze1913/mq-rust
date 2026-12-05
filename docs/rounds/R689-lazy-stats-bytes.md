# R689 · lazy `topic_stats` 字节数（索引汇总）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P3（lazy 统计字节数）
> 结果：lazy 下 `topic_stats` 的字节数改由按需时间索引汇总（body 长度），索引未构建时仍为 0（不触发隐式全量解码）。测试 275 → 276。

---

## 1. 实现

`topic_stats()` 的字节数分支：

```text
lazy   → time_index[(topic, queue)] 的 body_len 之和（若索引已构建）
非 lazy → 内存 messages 的 body.len() 之和（原行为）
```

- 不在 `topic_stats` 内隐式构建索引：避免统计接口触发一次全量解码；
- 索引可通过任意 lazy 查询（`message_by_id` / `VIEW_MESSAGE_BY_ID` / 时间戳搜索 / bytes/age retention）构建。

## 2. 测试（+1）

`store_lazy.rs::lazy_topic_stats_report_indexed_bytes`：
1. 写入 3 条（body 11B）；
2. lazy 打开，先 `message_by_id("lazy-0")` 构建索引；
3. `topic_stats()` → 该 topic `count=3`、`bytes=33`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 276 passed / 0 failed
```

## 3. 边界

| 场景 | 字节数 |
|---|---|
| lazy 且索引已构建 | ✅ 真实 body 字节 |
| lazy 且索引未构建 | 0（不隐式解码；文档注明） |
| 非 lazy | 保持原行为 |

## 4. lazy 收尾状态

- 拉取/发送、统计计数、三种 retention、commitlog 裁剪、id/physical/时间戳查询、字节统计均已可用；
- 1M 启动 22ms（R680）；
- 剩余：lazy 下 stats 字节需先触发一次索引；默认 broker 路径（回放/快照）不受影响。

## 5. 下一步

- R690：转 P2 非 lazy 项（netns 分区演练 / 管理命令 admin 全覆盖 / 307 真代理），或做 120 轮阶段小结。

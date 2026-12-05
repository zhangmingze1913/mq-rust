# R683 · lazy retention：按 CQ 头裁剪（max-messages）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy retention）
> 结果：lazy 模式下 `retain(max_messages, …)` 不再直接 no-op：按 CQ 头裁剪、推进 `base_offset` 并持久化；byte/age 限制显式告警忽略。测试 270 → 271。

---

## 1. 实现

`retain()` 的 lazy 分支：

1. 仅执行 `max_messages`：对每个队列，若 `len > max_messages`，计算 `drop`；
2. 调 `drop_cq_prefix(topic, queue_id, len, drop)`：按需打开 CQ、校验长度后丢弃前 `drop` 条（CQ 段重写/重命名）；
3. 成功则 `base_offset += drop`、`len -= drop`、累计 `dropped`；
4. 持久化 `retention.json`（下次 lazy 打开时 `load_lazy_queues` 读取 base）；
5. `max_bytes`/`max_age_ms` 在 lazy 下无法计算（无消息体/时间戳）→ 打印警告并忽略。

commitlog 文件裁剪（`trim_commitlogs`）仍依赖内存消息，lazy 下暂不执行（CQ 头已推进，位点语义正确；物理空间回收留待后续）。

## 2. 测试（+1，改写 1）

`store_lazy.rs`：
- `lazy_retention_is_explicitly_skipped`（改写为按 max-messages 生效）：写入 5 条 → lazy → `retain(2,0,0)` 返回 3；`max_offset=5`；`read(0,10)` 返回 `start=3,end=5`、2 条、offset 3/4；
- `lazy_retention_survives_a_reopen`：裁剪后关闭、再次 lazy 打开 → `max_offset=5`、`read` 仍从 3 开始，证明 `retention.json` 持久化生效。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 271 passed / 0 failed
```

## 3. 边界

| 限制 | lazy 下 |
|---|---|
| `max_messages` | ✅ 生效（CQ 头裁剪 + base 持久化） |
| `max_bytes` / `max_age_ms` | ⚠️ 忽略并告警 |
| commitlog 物理裁剪 | ❌ 仍依赖内存消息，未执行 |
| 默认路径 | 不受影响 |

## 4. 下一步

- R684：lazy 下基于 CQ 首条 physical offset 的 commitlog 裁剪；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。

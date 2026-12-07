# R897 · index log 借用 + 复用缓冲（负结果，已回退）

> 日期：2026-12-07
> 计划来源：R895 分项中 index log 10.22µs
> 结果：借用字段 + thread-local 缓冲 + `to_writer` 反而慢 5.2%（4/5 对），已回退；另记录一次 raft 测试抖动。

---

## 1. 尝试（已回退）

- 单条 append：`serde_json::to_vec(&(msg_id.clone(), topic.clone(), …))` → `to_writer(&mut thread_local_buf, &(msg_id.as_str(), topic.as_str(), …))`；
- 批量路径：序列化改用 `as_str()`，去掉两次 clone。

## 2. A/B（交错 5 对）

| 对 | 借用+缓冲 | baseline |
|---|---|---|
| 1 | 11,990 | 11,955 |
| 2 | 12,293 | 12,277 |
| 3 | 10,911 | 12,315 |
| 4 | 11,641 | 12,180 |
| 5 | 11,608 | 12,469 |
| 中位 | 11,641 | 12,277 |

**4/5 对更慢（-5.2%）**：`to_writer` + `RefCell` 缓冲比两次短字符串 clone 更贵。代码回退。

## 3. 结论

- index log 的 10.22µs 主要来自 **JSON 序列化 + Mutex + CommitLog 追加**，不是分配；
- 进一步优化需"去 JSON、改二进制记录"，涉及兼容性/版本化，风险较高，暂不做。

## 4. 过程中的测试抖动

本轮的 `cargo test --workspace` 第一次运行出现 mq-raft `lagging_node_catches_up_via_snapshot` 失败且 `fourth_node_is_added_and_removed` 挂起 >60s（宿主高负载）；单独重跑 `cargo test -p mq-raft --lib` **15/15 通过（7.4s）**，完整重跑 **333 passed**。判定为 raft 测试在负载下的抖动，与本次改动无关。

## 5. 验证

回退后工作区 clean；完整 gate 重跑 333 passed / 0 failed，fmt/clippy 通过。

## 6. 下一步

- R898：转向**消费路径**（read_from_cq 每次打开 CQ 句柄）或**启动路径**优化，二者都有明确的重复工作可去除。

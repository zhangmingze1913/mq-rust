# R573 · M1.4：`PULL_OFFSET_MOVED(21)` 与 minOffset 语义

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M1 第 3 项（G6）
> 结果：拉取请求偏移越界时返回 `PULL_OFFSET_MOVED(21)` 并给出正确的 `nextBeginOffset`，响应中的 `minOffset` 由恒 0 改为真实最小位点；`cargo test` 147 → 148。

---

## 1. 上游语义（4.9.8 `PullMessageProcessor`）

| 场景 | 上游状态码 | 行为 |
|---|---|---|
| 请求 offset < minOffset | `OFFSET_TOO_SMALL` → `PULL_OFFSET_MOVED(21)` | 客户端按 `nextBeginOffset` 重置 |
| 请求 offset > maxOffset | `OFFSET_OVERFLOW_BADLY` → `PULL_OFFSET_MOVED(21)` | 同上 |
| 请求 offset == maxOffset（正好在末尾） | `OFFSET_OVERFLOW_ONE` → `PULL_NOT_FOUND(19)` | 正常空拉 |
| 队列无数据且请求 offset != 0 | `NO_MESSAGE_IN_QUEUE` → `PULL_OFFSET_MOVED(21)` | 同样重置 |
| 队列无数据且请求 offset == 0 | `PULL_NOT_FOUND(19)` | 正常空拉 |

来源：`apache/rocketmq@rocketmq-all-4.9.8` `broker/.../PullMessageProcessor.java`（状态分支）与 `GetMessageResult` 状态定义。

---

## 2. 实现

`crates/mq-broker/src/server.rs`：

1. 拉取前先取 `min_offset`/`max_offset`；若 `queueOffset < min` 或 `> max`，直接返回 21，`nextBeginOffset` 取 min 或 max，并记录 `pull offset moved` 日志。
2. `queueOffset == max` 走原有空拉路径（19），与上游 `OFFSET_OVERFLOW_ONE` 对齐。
3. 统一由 `pull_response(code, opaque, next, min, max)` 构造响应，正常路径的 `minOffset` 不再是 0。

行为影响：被 retention 裁剪过的老消费位点、或跨集群迁移后的位点，客户端会收到 21 并自动纠正；此前会被静默地从 min 开始投递（偏移不一致但无提示）。

---

## 3. 测试

- `pull_response_carries_offset_fields`（server）：21/19 两种响应的 `nextBeginOffset`/`minOffset`/`maxOffset`/`suggestWhichBrokerId`。
- 现有 store 测试（`retention_trims_commitlog_and_persists_base`）已覆盖 `min_offset` 在裁剪后的值，本次改动直接复用它。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 148 passed / 0 failed
```

---

## 4. 剩余（G6 内）

| 项 | 状态 |
|---|---|
| 21 / minOffset 真实值 | ✅ 本轮 |
| `PULL_RETRY_IMMEDIATELY(20)`：tag/SQL92 过滤后为空时应返回 20（上游 `NO_MATCHED_MESSAGE`） | ❌ 当前返回 19 |
| 长轮询上限 1s（上游默认 15s，可配 `longPollingEnable`/`pullTimeDelayMillsWhenSuspend`） | ❌ 仍为 1s |
| `suggestWhichBrokerId` 用于主从读扩散 | ❌ 恒 0（无读扩散） |

---

## 5. 下一步

- R574：`PULL_RETRY_IMMEDIATELY(20)` + 长轮询参数化（G6 收口），或转 M1.1 刷盘语义。

---

## 6. 本轮附带：推送通道加固

本轮 `github.com:443` 又出现长时间不可达（`push-github.ps1` 8 次尝试全部 000），而 `api.github.com` 正常。新增 `scripts/push-via-api.mjs`：用 Git Data API（blob → tree → commit → PATCH ref）逐条镜像本地提交，**要求重建出的 commit SHA 与本地完全一致**才更新 ref（否则中止，避免历史分叉），并在成功后更新本地 `origin/main` 跟踪引用。

- 已用于本轮 4 个提交（`cca957b` / `84a6d37` / `238a45f` / `99b6f72`），远端 head 与本地一致；
- `scripts/round-commit.ps1` 在直推失败后自动回退到该脚本；
- 实测：直推不可用时 API 镜像 2 个提交约数秒完成。

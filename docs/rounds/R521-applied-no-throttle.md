# R521 · 第二次重启差 256：去掉 applied 写盘节流

> 日期：2026-12-03  
> 结果：R520 首次重启 total 一致（75776）；第二次重启 broker-1 变成 110848，follower 110592，差 256。已移除 `persist_applied` 的 500ms 节流。

---

## 1. 复验

第一次重启后：

```text
三副本 total=75776
```

继续写 34,816 条后：

```text
三副本 total=110592
```

第二次重启：

```text
broker-1: total_messages=110848  （+256）
broker-2/3: total_messages=110592
```

## 2. 判断

- `persist_applied` 有 500ms 节流；
- 最后一次 applied/total 可能未落盘；
- 重启时 `max(snapshot.total, applied.total)` 与重放 entry 叠加，出现一批偏差；
- 多次重启会累积观察差异。

## 3. 变更

```rust
// 之前：log_id.is_some() 且 500ms 内则跳过
if !force && log_id.is_some() && now.saturating_sub(last) < 500 { return; }
// 现在：有 log_id 就写
if !force && log_id.is_none() && now.saturating_sub(last) < 500 { return; }
```

即每个 entry 都持久化 `{applied,total}`。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 代价

- 每个 entry 一次小 JSON 写 + rename；
- 高频写入下 I/O 增加，需后续观测；
- 正确性优先。

## 6. 待验证

- 连续 3 次重启 total 保持一致；
- 吞吐影响；
- kind 重启复验。

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

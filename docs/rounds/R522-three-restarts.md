# R522 · 连续三次重启 total 稳定

> 日期：2026-12-03  
> 结果：全新卷写入 69,120 条后连续重启 3 次，每次三副本 `total_messages` 均为 69120。

---

## 1. 准备

```text
sent=69,120 failed=0
broker-1/2/3: messages=50000 total_messages=69120 last_applied=271
```

## 2. 连续重启

| 次数 | broker-1 | broker-2 | broker-3 |
|---|---|---|---|
| 1 | 69120 | 69120 | 69120 |
| 2 | 69120 | 69120 | 69120 |
| 3 | 69120 | 69120 | 69120 |

每次重启等待 20s 后查询 `/raft/state`。

## 3. 结论

- R518（applied 持久化 total）+
- R519（处理完成后再写 applied）+
- R521（去掉 500ms 节流）

共同修复了：

- 重启 total 缩水；
- 二次重启差一批；
- 连续重启累计漂移。

## 4. 注意

- `messages` 仍是快照尾部语义（重启后 1000/1256，follower 50000）；
- `total_messages` 才是累计值；
- 业务数据以 commitlog 为准。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 6. 后续

- kind 重启复验；
- 写入吞吐影响评估（每 entry 写 applied）；
- 安全 purge；
- 退出前强制 persist。

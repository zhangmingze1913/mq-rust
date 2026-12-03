# R545 · Append 条目数 16/32/64 对比，默认改 32

> 日期：2026-12-03  
> 结果：60s 同环境对比，32 的 p99 最好（539ms），16 吞吐略高但 p99 1119ms；默认从 64 改为 32。

---

## 1. 结果（nowait，election15，fresh volume，45s 预热）

| `MAX_PAYLOAD_ENTRIES` | sent | failed | p50 | p99 |
|---|---|---|---|---|
| 64 | 264,192 | 512 | 55ms | 845ms |
| 32 | 328,704 | 1,792 | 38ms | 539ms |
| 16 | 338,176 | 1,024 | 39ms | 1,119ms |

## 2. 结论

- 32 在吞吐与 p99 间最均衡；
- 16 吞吐略高但 p99 翻倍；
- 64 吞吐与 p99 都较差；
- 默认改为 32，仍可用 `MQ_RAFT_MAX_PAYLOAD_ENTRIES` 覆盖。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 后续

- 600s 用 32 复测 leader_changes/failed；
- 与 `MQ_COMMIT_COALESCE_MAX`、RPC timeout 联动；
- 固定 CPU 复测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

# R338 · Controller Elect / SyncStateSet 接口

> 日期：2026-11-30  
> 结果：Admin 新增 `POST /controller/elect`、`GET /controller/sync-state-set`；elect 幂等，master 未变时不递增 epoch。

---

## 1. 接口

```text
POST /controller/elect
GET  /controller/sync-state-set
```

`elect`：

- 优先保留当前 master（若仍在 SyncStateSet）；
- 否则选择 SyncStateSet 第一个；
- master 变化时才 `set_master`（epoch+1）；
- 无候选返回 409。

`sync-state-set` 返回：

```json
{ "epoch": 1, "master": "b:10911", "sync_state_set": ["b:10911"], "quorum": 1 }
```

## 2. 测试

`controller_fence_and_status` 增加：

```text
register -> master -> elect（幂等）-> sync-state-set
```

门禁：

```text
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍不是 DLedger Controller RPC；
- elect 不基于心跳/存活状态，只按已注册集合选择；
- 没有 master 租约/自动降级。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```

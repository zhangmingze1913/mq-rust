# R312 · Controller SyncStateSet / Epoch 最小模型

> 日期：2026-11-30  
> 结果：新增 `ControllerState` 文件模型（master + sync_state_set + epoch），Admin 增加注册/master 接口；不是 DLedger Controller RPC。

---

## 1. 模型

`<store_root>/controller.json`：

```json
{
  "epoch": 1,
  "master": "b:10911",
  "sync_state_set": ["a:10911", "b:10911"]
}
```

- `register(addr)`：去重加入 SyncStateSet；
- `unregister(addr)`；
- `set_master(addr)`：注册 + 设置 master + epoch+1；
- `quorum = len/2 + 1`；
- 保存使用 `.tmp` + rename。

## 2. Admin 接口

```text
GET  /controller/status
POST /controller/register?addr=...
POST /controller/master?addr=...
```

`/controller/status` 同时返回 fence epoch 与 controller epoch/master/sync_state_set。

## 3. 测试

- `state_roundtrip_and_epoch`：注册/选主/持久化/重开/epoch 递增；
- `missing_file_is_default`；
- `controller_admin` 集成测试新增 register/master/status 断言。

```text
workspace: 113 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 没有 Controller RPC、选主协商、副本心跳；
- 没有 SyncStateSet 缩减的安全协议；
- 文件写入非 fsync；
- 不是 DLedger Controller 兼容实现。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（113 项）
```

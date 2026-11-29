# R311 · Controller 状态与 Fence 管理接口

> 日期：2026-11-30  
> 结果：Admin 新增 `/controller/status`、`/controller/fence`、`/controller/unfence`；epoch 持久化到 `<store_root>/fence_epoch`。这是最小 Controller 语义，不是 DLedger Controller 兼容实现。

---

## 1. 接口

```text
GET  /controller/status   -> { epoch, fenced, advertise }
POST /controller/fence    -> epoch+1, fenced=true
POST /controller/unfence  -> fenced=false
```

- epoch 存于 `<store_root>/fence_epoch`；
- 写请求受 admin token 保护（与现有 admin 鉴权一致）；
- fenced 直接控制 `read_only`。

## 2. 实现

- `admin::serve` / `handle` 增加 `store_root`；
- 读取/写入 `fence_epoch`；
- `read_only` 与现有 `/fence` 外部控制共用同一原子量。

## 3. 测试

新增 `controller_fence_and_status` 集成测试：

```text
GET status -> epoch=0, fenced=false
POST fence -> epoch=1, fenced=true
GET status -> epoch=1, fenced=true
POST unfence -> fenced=false
```

```text
workspace: 111 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 没有 SyncStateSet、MasterEpoch、EpochFile 的完整 DLedger Controller 协议；
- 没有 Controller 选主/副本注册；
- epoch 只做单调递增与本地持久化。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（111 项）
```

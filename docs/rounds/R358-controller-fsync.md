# R358 · Controller 状态 fsync + 60/300s 复测

> 日期：2026-11-30  
> 结果：Controller 状态写入增加 `sync_all`（文件 + 目录）；R357 镜像 60s 428,032、300s 468,992。

---

## 1. 变更

NameServer/Broker `ControllerState::save`：

```text
write_all(temp) -> sync_all(file) -> rename -> sync_all(parent)
```

避免掉电后 `controller.json` 为空/截断。

## 2. 60s

```text
sent=428,032
failed=2,048
received=430,080
p50=45ms
p99=1,096ms
```

## 3. 300s

```text
sent=468,992
failed=15,360
received=490,240
p50=108ms
p99=17,294ms
```

低于 R336 的 700,928，但仍在同一量级；本轮环境/集群状态存在波动。

## 4. 验证

```text
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- fsync 增加心跳写盘延迟；
- 300s 波动未定位；
- 未复测 600s。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

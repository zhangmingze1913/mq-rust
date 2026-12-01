# R393 · BrokerId 申请冲突重试

> 日期：2026-12-01  
> 结果：Broker 启动时同步 `applyBrokerId`，失败则重新 `getNextBrokerId`、重写 `.broker.meta`，最多 5 次。

---

## 1. 变更

启动流程：

```text
identity = load .broker.meta or (getNextBrokerId -> new identity)
for attempt in 0..5:
    if applyBrokerId(id, addr, registerCode) == 200: break
    id = getNextBrokerId() or id+1
    identity = new(id); save(.broker.meta)
```

心跳线程不再负责 apply，只发心跳/fenced。

## 2. 验证

```text
mq-broker controller: 4 项通过
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 未实现 `.broker.meta.temp` CAS；
- 冲突重试无退避；
- Controller 不可达时仍用 fallback id。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

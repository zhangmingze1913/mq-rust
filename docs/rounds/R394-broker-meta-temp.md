# R394 · `.broker.meta.temp` 两阶段落盘

> 日期：2026-12-01  
> 结果：Broker 首次/冲突重试先写 `.broker.meta.temp`，applyBrokerId 成功后才原子 promote 为 `.broker.meta`。

---

## 1. 变更

```text
load(meta) or load(temp) or (getNext -> new -> save(temp))
apply 成功 -> promote(temp, meta)
apply 失败 -> 删除 temp、重新 getNext、写 temp
```

`BrokerIdentity::temp_path` / `promote`。

## 2. 测试

`broker_identity_persists_id_and_code` 增加：

```text
save(temp)
promote(temp, meta) == true
temp 不存在
load(meta) == identity
```

```text
mq-broker controller: 1 项通过
workspace: 130 项通过
```

## 3. 边界

- 未 fsync 临时文件；
- 重启时若 temp 存在会复用其 id/code；
- Controller 冲突时无退避。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

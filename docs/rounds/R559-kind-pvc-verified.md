# R559 · P3：单节点 kind PVC 持久化验证

> 日期：2026-12-04  
> 结果：删除 `mq-rust-broker-0` pod 后 StatefulSet 重建，PVC 数据保留，三副本 `total_messages=192` 一致。

---

## 1. 环境

```text
kind 单节点 mq1（多节点创建失败，见 R558）
3 broker + namesrv
```

## 2. 写入

K8s FullLink（多次重试后）：

```text
三副本 apply_messages=192 total_messages=192
last_applied=4/5
```

冷 IndexFile 导致 `sent=0 failed=256`，但已有 192 条落盘。

## 3. PVC 验证

```text
kubectl delete pod mq-rust-broker-0
StatefulSet 重建 pod，Ready
```

重建后：

```text
broker-0: messages=192 total_messages=192 last_applied=5 leader=2
broker-1: messages=192 total_messages=192
broker-2: messages=192 total_messages=192
```

- 数据来自同一 PVC，未丢失；
- broker-0 重启后从日志/快照恢复 192 条；
- leader 在 broker-0 重启期间切到 2（leader_changes 1–3）。

## 4. 结论

- StatefulSet PVC 持久化路径可用；
- pod 重建不等于数据丢失；
- 单节点 kind 的 3 broker 仍受冷 IndexFile/资源限制，写入吞吐差。

## 5. 未完成

- 多节点 kind / anti-affinity（R558 环境阻塞）；
- 动态 3→4→3 的单节点复验（历史 R496 成功，但当前环境未重复）；
- FullLink 大规模写入。

## 6. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

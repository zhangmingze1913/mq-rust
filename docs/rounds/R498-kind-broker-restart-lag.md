# R498 · kind 内删除 broker-0 后状态落后（未追上）

> 日期：2026-12-03  
> 结果：删除 `mq-rust-broker-0` 后重建，leader 从 1 切到 3；broker-0 `messages=1000`，broker-1/2 仍为 1280，20s 后未追上。

---

## 1. 前后状态

before（broker-0 leader）：

```json
{"leader":1,"messages":1280,"apply_batches":20,"members":[1,2,3]}
```

执行：

```text
kubectl delete pod mq-rust-broker-0
wait Ready
```

after（20s）：

```text
broker-0: leader=3 messages=1000 apply_batches=0
broker-1: leader=3 messages=1280 apply_batches=20
broker-2: leader=3 messages=1280 apply_batches=20
```

## 2. broker-0 日志

```text
disk skip record at 223
disk skip record at 253
...
disk skip record at 633368
Candidate vote changed: msg sent by vote <T5-N1:->; current my vote <T1-N1:->
```

- commitlog 扫描大量 skip；
- broker-0 的 vote 仍是 T1，leader 是 T5；
- 新 pod 未完成 term/日志追赶。

## 3. 判断

- 这不是“PVC 不持久”，而是重建后 **Raft term/日志追赶异常**；
- 可能原因：
  - broker-0 启动时 term 未持久化/未从 leader 获取；
  - commitlog 扫描 skip 导致本地状态机只到 1000；
  - openraft 消息被 vote 检查忽略。
- 需要单独修复，不在本轮改代码。

## 4. 影响

- 删除 leader pod 后，该副本可能长期落后；
- 三副本仍有两副本 1280，读写由 leader-3 提供；
- 生产滚动重启需要验证此路径。

## 5. 后续

- 对比 Docker 环境删 leader 的行为；
- 检查 raft term 持久化路径；
- 检查 commitlog scan skip 的触发条件；
- 增加“删除 leader pod 后追平”测试。

## 6. 质量门禁

```text
workspace: 138 项通过（代码未变）
```

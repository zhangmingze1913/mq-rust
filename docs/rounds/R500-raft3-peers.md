# R500 · raft3-dynamic 引导 peers 修正；重启问题仍在

> 日期：2026-12-03  
> 结果：`raft3-dynamic.yaml` 的 PEERS 误含 4 号，导致 3 副本部署时 members 直接是 `[1,2,3,4]`、4 号不存在、写入失败；改为 1–3 后新部署 members `[1,2,3]`，热态 FullLink 可用。

---

## 1. 清单修复

之前：

```text
PEERS="1@...,2@...,3@...,4@..."
```

3 副本时 4 号不存在，但 broker-0 初始化把 4 也作为 voter：

```json
"members":[1,2,3,4]
```

写入需要不存在的 4 号，FullLink `sent=0 failed=256`。

现在：

```text
PEERS="1@...,2@...,3@..."
```

新部署：

```json
"members":[1,2,3]
```

热态 FullLink：

```text
sent=1472 failed=384 received=1792 p50=174ms
```

## 2. 冷启动仍慢

首次 FullLink 前 256 条：

```text
broker-1 index_file_us=11.36M
broker-2 index_file_us=14.53M
```

单节点 kind 冷 IndexFile 仍可阻塞 10s+，首次发送 `sent=0`。

## 3. 重启仍落后

再次删除 broker-0：

```text
before: messages=2048
after : broker-0 messages=1128, broker-1/2=2048
日志: disk skip record ... / vote T1 vs leader T3
```

R499 的写锁修复尚未在此次 Pod 中确认生效：Pod `imageID` 为 `...49a...`，而节点 `crictl` 的 `mq-rust:latest` 为 `...767f...`，需先确认镜像一致再判断。

## 4. 结论

- 清单引导 bug 已修（R500）；
- K8s 3 副本可正常引导与写入（热态）；
- 冷 IndexFile 与重启追平仍是问题；
- R499 需在干净镜像上复验。

## 5. 后续

- 清除 kind 节点旧镜像/重建集群，确保 Pod 使用新镜像；
- 复验 R499；
- 冷启动预热或延迟索引；
- 追平逻辑单独排查。

## 6. 质量门禁

```text
workspace: 138 项通过（清单/文档改动）
```

# R503 · 干净 kind 复验受阻：node3 不可达、FullLink 零发送

> 日期：2026-12-03  
> 结果：重建 kind、加载新镜像（`9dd5ee…`）后 3 broker 均 Ready、members `[1,2,3]`，但 broker-0 持续报 node3 `Unreachable/early eof`，FullLink `sent=0 failed=0 received=0`，无法验证 R501。

---

## 1. 环境

```text
kind 重建（mq1）
mq-rust:latest 新 digest 9dd5ee77…
mq-rust-test:latest 300a105…
3 broker + namesrv Ready
members [1,2,3]
```

## 2. 现象

broker-0 日志：

```text
HeartbeatWorker(id=1, target=3) failed: Unreachable early eof
ReplicationCore recv RPCError: Unreachable node: early eof
update progress error: Unreachable node: early eof
```

FullLink：

```text
FULL_LINK_RESULT sent=0 failed=0 received=0
```

- 客户端连上了 namesrv（无异常堆栈）；
- 但 broker-0 无法连 broker-2（target=3），Raft 复制受阻；
- 发送端没有产生成功/失败计数，说明生产链路在更早阶段卡住。

## 3. 判断

- 单节点 kind 同时跑 3 broker + namesrv + 客户端，网络/CPU 已不稳定；
- 该环境无法区分 R501 是否生效；
- 之前 3→4→3 成功过一次，说明不是清单必然失败，而是环境抖动。

## 4. 后续

- 用 2 CPU/4GB 以上的多节点 kind 或真实集群复验；
- 降低单节点并发（只跑 2 broker）先验证重启；
- 或在 Docker 3 容器环境删 leader 复验 R501。

## 5. 质量门禁

```text
workspace: 139 项通过（代码未变）
```

# R438 · 缩容后重启 4 号：不自动重新入组

> 日期：2026-12-02  
> 结果：4 号被 remove 后重启，`members=[]`、`leader=null`，不重新加入；3 节点 members 保持 `[1,2,3]`，20s 压测 93,184/0。

---

## 1. 操作

```text
POST /raft/remove?node=4  (R437)
docker restart mq-broker-4
```

## 2. 重启后

mq-broker-1：

```json
{"leader":1,"members":[1,2,3],"messages":50000}
```

mq-broker-4：

```json
{"leader":null,"members":[],"messages":0}
```

- 4 号不初始化、不选举、不自动入组；
- leader 的 voter 集合保持 3 节点。

## 3. 压测

4 号容器仍运行但非 voter：

```text
sent=93,184 failed=0 received=93,184
p50=311ms p99=1,958ms
```

## 4. 判断

- 动态缩容闭环可用；
- 被移除节点重启后保持 idle，需显式 `/raft/add` 才会回归；
- `/raft/state` 的 `initialized` 字段仍按 Raft 句柄存在判断，对 idle 节点显示 true，是语义瑕疵。

## 5. 后续

- 把 `initialized` 改为 `members` 非空或 marker；
- 缩容后停容器并清理 namesrv 路由；
- K8s 缩容清单。

## 6. 质量门禁

```text
workspace: 133 项通过（代码未变）
```

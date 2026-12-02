# R440 · 4 节点 add/remove 复测：idle 节点 initialized=false

> 日期：2026-12-02  
> 结果：R439 镜像上完成 add→remove→重启 4 号，3 节点 `initialized=true/members=[1,2,3]`，idle 4 号 `initialized=false/members=[]`。

---

## 1. 流程

```text
3 节点启动
POST /raft/add?node=4 -> {"added":4}
POST /raft/remove?node=4 -> {"removed":4}
docker restart mq-broker-4
```

## 2. 结果

mq-broker-1：

```json
{"initialized":true,"leader":1,"members":[1,2,3],"messages":0}
```

mq-broker-4（idle）：

```json
{"initialized":false,"leader":null,"members":[],"messages":0}
```

## 3. 压测

```text
sent=57,088 failed=0 received=57,088
p50=200ms p99=1,135ms
```

## 4. 结论

- 扩缩容 API、idle 语义、`initialized` 字段均符合预期；
- 4 号不会自动回归；
- 动态拓扑 API 可用。

## 5. 质量门禁

```text
workspace: 133 项通过（代码未变）
```

# R425 · GET_SYSTEM_TOPIC_LIST_FROM_NS(304)

> 日期：2026-12-01  
> 结果：Namesrv 新增 304，返回系统主题列表 JSON；新增单测。

---

## 1. 变更

```json
{
  "topicList": [
    "TBW102",
    "%RETRY%full_link_consumer",
    "RMQ_SYS_TRACE_TOPIC",
    "RMQ_SYS_TRANS_HALF_TOPIC",
    "RMQ_SYS_TRANS_OP_HALF_TOPIC"
  ]
}
```

- 常量 `GET_SYSTEM_TOPIC_LIST_FROM_NS = 304`；
- 分支直接设置响应体（与 305 一致）。

## 2. 测试

`system_topic_list_returns_topic_list`：

```text
请求 304 -> code 200
body.topicList 是数组
```

## 3. 验证

```text
mq-namesrv: 8 项通过
workspace: 132 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 固定列表，不含动态 group；
- 未用 Java `getSystemTopicList` 实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（132 项）
```

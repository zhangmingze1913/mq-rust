# R322 · Leader 未知时的写入重试

> 日期：2026-11-30  
> 结果：`client_write_or_forward` 在 `ForwardToLeader(None)`（选举窗口）时最多重试 20×50ms，而不是立即把 “has to forward request to: None, None” 返回给客户端。

---

## 1. 问题

300s 复测中 broker2 日志：

```text
broker connection closed ... store error: has to forward request to: None, None
```

含义：follower 收到写请求，但当前不知道 leader（选举/心跳窗口），于是立即失败并关闭客户端连接。

## 2. 变更

```text
for attempt in 0..20:
  client_write(req)
  - Ok -> return
  - ForwardToLeader(Some(id)) -> forward
  - ForwardToLeader(None) -> sleep 50ms, retry
  - 其他错误 -> return
```

最长等待约 1s，让心跳/投票结果传播。

## 3. 验证

```text
mq-raft: 7 项通过
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未重建镜像复测；
- 重试会占用请求处理时间；
- leader 长期不可用时仍会失败。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

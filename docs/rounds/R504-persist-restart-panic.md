# R504 · 持久卷重启复验：49 条 skip + openraft panic

> 日期：2026-12-03  
> 结果：用命名卷重启 3 broker 后，broker-1 退出码 139，panic `<openraft replication_handler>: no data to send`；日志仍有 49 条 `disk skip record`。R499/R501 未能解决。

---

## 1. 环境

```text
start-persist.sh：mq-broker-{1,2,3} 挂载 mqdata{1,2,3}:/data
重启前 messages=11264（三副本一致）
docker rm/run 重启后：
  broker-2/3 members=[] initialized=false
  broker-1 Exited(139)
```

## 2. broker-1 日志

```text
disk skip record at 4646323
...
disk skip record at 5708283
thread 'tokio-rt-worker' panicked at openraft-0.10.1/.../replication_handler/mod.rs:471:
internal error: entered unreachable code: no data to send
```

共 49 条 skip。

## 3. 判断

- 文件锁防止了并发打开，但**已有的 raft.log 记录仍无法反序列化**；
- skip 后 `get_log_state` / `try_get_log_entries` 返回的日志不连续，openraft 传空数据触发 panic；
- 这不是“并发写交错”一个原因能解释，可能是：
  - 记录长度/内容写入后未 fsync，重启丢尾部；
  - 大记录 bincode 反序列化失败；
  - 旧镜像写入的格式与当前不同；
  - 卷中残留旧数据。

## 4. 影响

- 持久卷重启不可用；
- 需要更稳健的 DiskLogStore：校验、截断到最后一条完整记录、日志损坏时回退快照。

## 5. 后续

- 用**全新卷**、单 broker 重启最小复现；
- 记录每条写入长度与反序列化错误；
- 实现 open 时截断到最后一个可解析记录；
- 增加“损坏日志不 panic”的测试。

## 6. 质量门禁

```text
workspace: 139 项通过（代码未变）
```

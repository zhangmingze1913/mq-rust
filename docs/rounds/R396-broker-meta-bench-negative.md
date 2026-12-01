# R396 · Broker meta 后压测异常（负结果）

> 日期：2026-12-01  
> 结果：R394 镜像首轮 300s 未产出结果；20s `sent=0`；重启后 60s 仅 11,776；broker2 心跳落后。

---

## 1. 现象

300s：异常退出，无 `FULL_LINK_RESULT`。

20s：

```text
sent=0 failed=1024 received=512 p50=21247ms
```

重启后 60s：

```text
sent=11,776 failed=1,792 received=13,824 p50=1255ms p99=20789ms
```

## 2. Controller

```json
{
  "master": "mq-broker-3:10921",
  "leaders": { "mq-broker-3:10921": true },
  "heartbeats": {
    "mq-broker-2:10921": 1796114879293,   // 落后约 150s
    "mq-broker-1:10921": 1796115029292,
    "mq-broker-3:10921": 1796115029334
  }
}
```

broker2 容器 Up，但心跳停滞。

## 3. 判断

- 不能确认是 R391–R394 的 BrokerId/RegisterCode 改动导致；
- 也不能确认环境无辜；
- 需要单 broker/无 Controller 对照，以及 broker2 进程栈。

## 4. 后续

- 关闭 Controller 基准复测；
- 检查 broker2 是否卡在 apply/心跳线程；
- 回退 R391–R394 做 A/B。

## 5. 质量门禁

```text
workspace: 130 项通过（代码未变）
```

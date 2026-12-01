# R428 · 启动就绪 60s 内可用，view 字段生效

> 日期：2026-12-01  
> 结果：R427 镜像启动 60s 后 20s 压测发送 121,344、失败 0；`/controller/view` 已含 epoch/syncStateSet/leaders。

---

## 1. 启动

```text
start-kiri.sh -> sleep 60 -> FullLink 20s
sent=121,344 failed=0 received=121,344 p50=158ms p99=1,339ms
```

此前 R427 之前 90s 仍可能失败；注册移出关键路径后 60s 可用。

## 2. 视图

```json
{
  "addr": "mq-broker-1:10921",
  "alive": ["mq-broker-1:10921"],
  "elected": "mq-broker-1:10921",
  "epoch": 3,
  "fenced": false,
  "leaders": {
    "mq-broker-1:10921": false,
    "mq-broker-2:10921": true,
    "mq-broker-3:10921": false
  },
  "master": "mq-broker-1:10921",
  "syncStateSet": ["mq-broker-1", "mq-broker-2", "mq-broker-3"]
}
```

说明：

- 字段已生效；
- `master` 与 `leaders` 可能短暂不一致，因为 view 是每 broker 最近一次心跳快照（最长 30s 旧）；
- 以 `GET /controller/status` 实时状态为准。

## 3. 验证

```text
workspace: 132 项通过（代码未变）
```

## 4. 边界

- 未做 60s 以下的更细粒度就绪测量；
- view 仍是原始缓存，不合并 Controller 实时状态。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（132 项）
```

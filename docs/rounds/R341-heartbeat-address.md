# R341 · Broker 心跳地址修正

> 日期：2026-11-30  
> 结果：Broker 自动心跳原先使用 `--advertise-addr` 默认值 `127.0.0.1:10921`；改为优先使用 `--advertise`（如 `mq-broker-1:10921`）。

---

## 1. 观察

NameServer 容器 `/controller.json`：

```json
{
  "epoch": 0,
  "master": "",
  "sync_state_set": ["127.0.0.1:10921"],
  "heartbeats": { "127.0.0.1:10921": 1796030886002 }
}
```

心跳确实到达，但地址是默认 `127.0.0.1:10921`，不是 `--advertise mq-broker-1:10921`。

## 2. 原因

`main` 中：

```text
advertise_addr: String   // --advertise-addr，默认 127.0.0.1
advertise: Option<String> // --advertise
```

心跳线程只用了 `args.advertise_addr`。

## 3. 修复

```text
let advertise = args.advertise.clone()
    .unwrap_or_else(|| args.advertise_addr.clone());
```

启动脚本已传 `--advertise mq-broker-N:10921`。

## 4. 验证

```text
workspace: 117 项通过
cargo fmt / clippy: 通过
```

未重建镜像复测；文件观察证明 Namesrv Controller 路由/持久化工作。

## 5. 边界

- 仍为 HTTP Controller；
- 心跳 TTL 10s；
- 未自动调用 elect（需外部/管理接口）。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（117 项）
```

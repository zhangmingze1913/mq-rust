# R340 · NameServer 集中 Controller + Broker 自动心跳

> 日期：2026-11-30  
> 结果：NameServer admin 新增 Controller 心跳/elect/status；Broker 新增 `--controller-url`，每 5s 自动上报心跳。

---

## 1. NameServer Controller

`mq-namesrv` 新增 `controller.rs` 与 `--controller-file`（默认 `./controller.json`）：

```text
POST /controller/heartbeat?addr=...
POST /controller/elect
GET  /controller/status
```

状态与 Broker 端 ControllerState 类似：epoch/master/sync_state_set/heartbeats。

## 2. Broker 自动心跳

新增：

```text
mq-broker --controller-url http://mq-ns:9878
```

启动线程每 5s POST `/controller/heartbeat?addr=<advertise>`。

`start-kiri.sh` 已为 3 broker 注入：

```text
--controller-url http://mq-ns:9878
```

## 3. 测试

- `mq-namesrv` controller 心跳/elect/failover 单测；
- `mq-broker` Controller 状态/心跳测试；
- 全量：

```text
workspace: 117 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仍是 HTTP Controller，不是 DLedger Controller RPC；
- 未在 Kiri 重建镜像验证自动心跳；
- Controller 文件无 fsync/选主协商。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（117 项）
```

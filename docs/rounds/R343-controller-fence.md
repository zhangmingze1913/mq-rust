# R343 · Controller Fence 下发到 Broker

> 日期：2026-11-30  
> 结果：NameServer Controller 支持 `fenced`；心跳响应携带 `fenced`，Broker 读取后设置 `read_only`。

---

## 1. 变更

NameServer：

```text
POST /controller/fence?fenced=true|false
```

- `ControllerState.fenced` 持久化；
- `/controller/status` 与心跳响应都返回 `fenced`。

Broker：

- 心跳响应文本包含 `"fenced":` 时更新 `read_only`；
- `true` 进入只读，`false` 解除；
- 5s 轮询。

## 2. 测试

- `mq-namesrv` controller 心跳/elect/fence；
- 全量：

```text
workspace: 117 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 只读检查仍由 Broker 现有写路径执行；
- Controller 不主动推送，靠心跳 5s 轮询；
- 仍为 HTTP Controller，不是 DLedger RPC。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（117 项）
```

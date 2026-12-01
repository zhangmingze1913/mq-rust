# R421 · 心跳响应字段测试

> 日期：2026-12-01  
> 结果：新增 Namesrv Admin HTTP 测试，验证 `/controller/heartbeat` 响应包含 epoch/syncStateSet/leaders。

---

## 1. 测试

```text
POST /controller/heartbeat?addr=127.0.0.1:10921&leader=true
-> "epoch": ...
-> "syncStateSet": ...
-> "leaders": ...
```

实现要点：

- `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]`；
- `run_admin` 绑定临时端口；
- 阻塞 `TcpStream` 读取不能放在 current_thread 运行时。

## 2. 验证

```text
mq-namesrv: 7 项通过
workspace: 131 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 只验证字段存在，不验证值；
- 未验证 TTL/elect 结果；
- 端口来自 bind/drop，存在极小竞争。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（131 项）
```

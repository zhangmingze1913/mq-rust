# R618 · 4.9.8 SLAVE 角色：写拒绝与拉取重定向

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G6 / M4 收尾
> 结果：broker 支持 `MQ_BROKER_ROLE=slave`：写请求返回 `SLAVE_NOT_AVAILABLE(11)`；未开 `slaveReadEnable` 时所有拉取返回 `PULL_RETRY_IMMEDIATELY(20)` 且 `suggestWhichBrokerId=0`。测试 210 → 213。

---

## 1. 上游语义（release-4.9.8）

- `SendMessageProcessor`：`brokerId != MASTER_ID` 时返回 `ResponseCode.SLAVE_NOT_AVAILABLE(11)`（从节点只读）；
- `PullMessageProcessor`：
  ```java
  switch (brokerRole) {
    case ASYNC_MASTER, SYNC_MASTER: break;
    case SLAVE:
      if (!brokerConfig.isSlaveReadEnable()) {
        response.setCode(ResponseCode.PULL_RETRY_IMMEDIATELY);   // 20
        responseHeader.setSuggestWhichBrokerId(MixAll.MASTER_ID); // 0
      }
      break;
  }
  ```
- 开启 `slaveReadEnable` 的从节点允许读，拉取走正常 `FOUND/NOT_FOUND` 分支。

## 2. 实现（`crates/mq-broker/src/server.rs`）

- 新增 `broker_is_slave()`：读取 `MQ_BROKER_ROLE`（大小写不敏感，`slave` 即从节点；其余为主节点），与既有 `MQ_SLAVE_READ_ENABLE` 风格一致；
- **写闸门**：在 `read_only` 检查之后，对 `SEND_MESSAGE`/`SEND_MESSAGE_V2`/`SEND_BATCH_MESSAGE`/`END_TRANSACTION` 返回 `SLAVE_NOT_AVAILABLE(11)`，remark `"slave is read-only"`；
- **拉取闸门**：`PULL_MESSAGE` 解析请求后，若 `broker_is_slave() && !slave_read_enable()`：
  - 计算 `min/max`，`nextBeginOffset = queueOffset.clamp(min, max)`；
  - 返回 `PULL_RETRY_IMMEDIATELY(20)` + `suggestWhichBrokerId=0`（主节点）。

## 3. 测试（+3，`crates/mq-broker/tests/slave_role.rs`）

原始 Remoting + 独立 broker 进程：

| 场景 | SEND | PULL | suggest |
|---|---|---|---|
| `MQ_BROKER_ROLE=slave` | 11 | 20 | 0 |
| `MQ_BROKER_ROLE=slave` + `MQ_SLAVE_READ_ENABLE=1` | 11 | 19（读路径放行、队列为空） | 0 |
| 不设置角色（主节点） | 0 | 19 | 0 |

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 213 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 配置来源 | 角色用环境变量（`MQ_BROKER_ROLE`），尚未接入 `broker.conf`/CLI；`MQ_SLAVE_READ_ENABLE` 同理 |
| 真实主从 | 从节点没有从主节点同步数据的能力，仅模拟读写语义 |
| gRPC | 5.x `PullMessage`/`SendMessage` 未套用 SLAVE 闸门（Proxy 侧语义） |
| 通知主节点 | 从节点不向主节点转发/上报偏移 |
| 事务回查 | `CHECK_TRANSACTION_STATE` 未在从节点拒绝 |

## 5. 下一步

- R619：把 `MQ_BROKER_ROLE`/`MQ_SLAVE_READ_ENABLE` 接入 CLI/`broker.conf`（可配置化），或补 gRPC 侧 SLAVE 语义；也可把 4.9.8 剩余检查项再复核一轮。

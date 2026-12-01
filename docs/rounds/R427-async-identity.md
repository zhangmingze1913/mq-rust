# R427 · BrokerId 注册移出启动关键路径

> 日期：2026-12-01  
> 结果：`getNextBrokerId`/`applyBrokerId` 的同步重试从 main 移到心跳线程，Broker 启动不再等待 Controller。

---

## 1. 变更

之前：

```text
main: load identity -> getNext/apply (最多 5 次，每次 1.5s)
然后才创建 Raft/开始监听
```

现在：

```text
main: 立即创建 Raft/监听
心跳线程: load identity -> getNext/apply 重试 -> heartbeat 循环
```

## 2. 动机

- R396/R411 期间观察到启动 90s 后仍可能未就绪；
- Controller 不可达时，apply 重试会阻塞 Broker 启动；
- BrokerId 只影响 Controller 注册，不影响消息服务。

## 3. 验证

```text
workspace: 132 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- apply 失败时 Broker 仍会服务，只是 Controller 未登记；
- 心跳线程在 apply 重试期间不发心跳；
- 未做启动时延对比测试。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（132 项）
```

# R429 · Java 4.9.8 兼容 smoke 通过

> 日期：2026-12-01  
> 结果：在 R428 镜像（异步 BrokerId 注册 + view 字段）上运行 `MqRustCompatSmoke`，同步/异步/拉取全部通过。

---

## 1. 结果

```text
RESULT received=15 asyncOk=5 send=true
```

- 同步/异步发送成功；
- 拉取 15 条；
- 多队列 offset 正确。

## 2. 运行

```sh
docker run --rm --network mqnet --add-host mq-ns:172.18.0.2 \
  -v /mnt/h/mq/k8stest/out:/app/extra \
  --entrypoint java mq-rust-test:latest \
  -cp "/app/extra:/app/out:/app/lib/*" \
  MqRustCompatSmoke mq-ns:9877 PERF429
```

## 3. 意义

- 验证 R391–R428 的 Controller/meta/心跳/配置改动未破坏 Java 4.9.8 客户端；
- 使用与仓库交付相同的 `mq-rust-test` 镜像。

## 4. 边界

- 仅一个 smoke 源，不是 23 个 Java 源的全量回归；
- 未覆盖事务/广播/DLQ 等扩展场景。

## 5. 质量门禁

```text
workspace: 132 项通过（代码未变）
```

# R359 · Controller 心跳/TTL 可配置

> 日期：2026-11-30  
> 结果：Broker 可配心跳周期，NameServer 可配存活 TTL，便于缩短故障切换或降低写盘频率。

---

## 1. 新增参数

Broker：

```text
--controller-heartbeat-ms 5000   # 默认 5s，最小 500ms
```

NameServer：

```text
--controller-ttl-ms 10000        # 默认 10s，最小 1000ms
```

心跳、elect、status 使用配置 TTL。

## 2. 验证

```text
mq-namesrv: 5 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 默认保持不变；
- 未在 Kiri 复测切换时延；
- TTL 过小会放大网络抖动。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```

# R266 · 写入 in-flight 上限

> 日期：2026-11-29  
> 结果：新增可选 `MQ_MAX_INFLIGHT_SENDS`；超过上限的 SEND/BATCH 立即返回 SYSTEM_BUSY，默认 0 不限制。

---

## 1. 变更

- `InflightGuard`：进程级原子计数；
- `MQ_MAX_INFLIGHT_SENDS` 首次读取，0 表示禁用；
- SEND_MESSAGE / SEND_MESSAGE_V2 / SEND_BATCH_MESSAGE 入口获取许可；
- 超限直接 `SYSTEM_BUSY`，避免请求堆积到超时。

## 2. 使用

```text
MQ_MAX_INFLIGHT_SENDS=64 broker ...
```

默认不设置保持旧行为。

## 3. 说明

- 过载时快速失败，由客户端重试；
- 本轮 Kiri 资源被其他服务占用，未取得有意义的限流对比数据；
- 建议在独占环境用多生产者验证。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```

# R272 · 2C8G 受限全链路压测

> 日期：2026-11-29  
> 结果：恢复 Kiri 网络后，按 2C/8G 限制（3×0.5C/2G broker + namesrv + 测试）完成 60s/300s 压测。

---

## 1. 资源限制

```text
broker ×3: --cpus=0.5 --memory=2g
namesrv:   --cpus=0.25 --memory=1g
test:      --cpus=0.25 --memory=1g
合计约 2 CPU / 8 GB
```

## 2. 结果

batch128 60s：

```text
sent=58,368 failed=128 p50=203ms p99=2.20s
```

batch128 300s：

```text
sent=333,312 failed=1,152 p50=143ms p99=20.75s
```

batch256 60s：

```text
sent=71,680 failed=1,280 p50=499ms p99=6.10s
```

## 3. 对比 4C/10G

| 环境 | batch | 时长 | sent | failed | p50 | p99 |
|---|---|---|---|---|---|---|
| 4C/10G | 128 | 300s | 401,536 | 0 | 136ms | 655ms |
| 2C/8G | 128 | 300s | 333,312 | 1,152 | 143ms | 20.75s |
| 2C/8G | 256 | 60s | 71,680 | 1,280 | 499ms | 6.10s |

## 4. 结论

- 2C8G 可稳定提供约 1,100 msg/s；
- 300s 尾段 p99 明显恶化（20.75s），CPU 是瓶颈；
- 2C 下 batch128 仍优于 batch256（p50/p99）；
- 满足 2C8G 前置条件并取得数据。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```

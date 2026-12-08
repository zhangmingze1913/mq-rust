# R926 · 网络层优化：TCP_NODELAY 保留，响应批量写回退

> 日期：2026-12-08
> 目标：提升异步吞吐（网络层方向，替代已被否决的 broker 内合并）
> 结果：`TCP_NODELAY` **+1.0%（3/3 对）保留**；writer 响应批量写中位持平、已回退。

---

## 1. TCP_NODELAY（保留）

`run()` 的 accept 循环对每个连接 `stream.set_nodelay(true)`，关闭 Nagle：

| 对 | 开启 | 基线 |
|---|---|---|
| 1 | 18,605 | 18,467 |
| 2 | 18,349 | 18,165 |
| 3 | 17,889 | 16,835 |
| 中位 | **18,349** | 18,165 |

+1.0%、3/3 对略优，单行改动、无行为变化。

## 2. 响应批量写（已回退）

writer 任务用 `try_recv` 把已排队响应合并为一次 `write_all`（上限 256KB）：

| 对 | 批量写 | 基线 |
|---|---|---|
| 1 | 17,730 | 13,860 |
| 2 | 13,908 | 14,493 |
| 3 | 14,482 | 15,444 |
| 中位 | 14,482 | 14,493 |

中位持平、方向不一致（首对异常高），收益不成立；**已回退**，避免热路径复杂度。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 341 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS
                        QUICK_EXIT=0 / TOTAL=341
```

## 4. 结论与下一步

- 网络层低风险改动的收益量级在 1% 左右；broker 内合并已证否（R923）；
- 下一轮转向**消费路径**或 **JVM 客户端并发**：
  - 消费：`read_from_cq` 每次拉取重新打开 CQ 句柄（可缓存句柄）；
  - 客户端：`tools/mq-bench` 增加连接数/批量可调，观察客户端侧并发是否是瓶颈。

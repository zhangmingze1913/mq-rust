# R892 · 单线程请求分解 + encode 缓冲复用

> 日期：2026-12-07
> 计划来源：R890 指出 store 外 ~85µs，需定位其构成
> 结果：单线程分解显示服务端处理 78.5µs、客户端/传输 83.2µs（各约一半）；同时把 encode 改为缓冲复用（A/B 中位 +2.1%，3/5 对占优）。

---

## 1. 单线程分解（10,000 条，TPS 6,184）

| 段 | 每条 µs |
|---|---|
| parse | 9.95 |
| append | 58.9 |
| post | 8.4 |
| 服务端合计 | 78.5 |
| 客户端/传输 | 83.2 |

- 服务端内部 parse+post 仅 18µs，append 与 store 分项（persist 12.3 + register 51.2）一致；
- **一半时间在 broker 之外**：JVM、socket、RTT —— 这是单线程延迟的下限，服务端难以继续压缩。

## 2. encode 优化

| 改动 | 说明 |
|---|---|
| `ensure_uniq_key → Cow` | 已有 UNIQ_KEY 时不再复制 properties |
| `StoredMessage::encode_into` | `encode()` 复用之，支持外部缓冲 |
| broker thread-local 缓冲 | 每 worker 一次分配，替代每条一次 Vec 分配 |

## 3. A/B（交错 5 对）

| 对 | encode 复用 | baseline |
|---|---|---|
| 1 | 9,560 | 11,820 |
| 2 | 12,129 | 10,929 |
| 3 | 11,601 | 10,178 |
| 4 | 12,912 | 11,990 |
| 5 | 12,063 | 12,195 |
| 中位 | 12,063 | 11,820 |

+2.1% 中位、5 对 3 胜；首对异常，保留理由是"每消息少一次分配"而非性能承诺。

## 4. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 5. 下一步

- R893：既然单线程一半在客户端，转向**多线程吞吐**：验证 8/16 线程下的 append 排队与锁竞争曲线，找出吞吐拐点；或评估 4 线程下 audit/trace 的影响。

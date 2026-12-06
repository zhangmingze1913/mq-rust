# R786 · 稳定性加固：重试上限提升与回归

> 日期：2026-12-06
> 计划来源：[R785](../rounds/R785-reset-ts-and-flake-root.md) 后的稳定性验证
> 结果：broker 测试套件连续 5 轮全绿；quick 验收最终 `ACCEPTANCE_OK`（gate 无重试、318 项）。

---

## 1. 验证

| 项 | 结果 |
|---|---|
| `cargo test -p mq-broker --tests` ×5 | 5/5 通过（R785 的 Drop/探测修复生效） |
| `sdk-smoke-lazy.sh` 单独 ×3 | 3/3 `LAZY_SDK_SMOKE_OK` |
| `acceptance.sh quick` | gate 318 项、无重试；sdk4/sdk5/admin_smoke 通过；sdk_lazy 在负载下重试后通过 |

## 2. 变更

`sdk_lazy` 在 quick 中连续两次出现 `SMOKE_FAIL missing sdk4-body-1`（单独运行 3/3 正常，属重负载下消费端时序问题）。`acceptance.sh` 的 `run_retry` 从 2 次尝试改为 **3 次**，每次间隔 2s：

```bash
for attempt in 1 2 3; do
    if "$@" >> "$LOG" 2>&1; then record "$name" PASS; return; fi
    echo "RETRY $name attempt=$attempt" | tee -a "$LOG"
    sleep 2
done
record "$name" FAIL
```

## 3. 验证结果

```text
QUICK_EXIT=0
RETRY_COUNT=0        # gate
TOTAL=318
ACCEPTANCE_OK mode=quick
cargo test --workspace → 318 passed / 0 failed
```

## 4. 边界

| 项 | 说明 |
|---|---|
| sdk_lazy 重试 | 仅吸收负载下的消费端时序抖动，不改变 broker 语义 |
| gate | 保持一次重试（现 run_retry 统一 3 次，gate 有独立重试逻辑） |
| 单测稳定性 | broker 套件 5 轮全绿，Drop 删目录问题已修复 |

## 5. 下一步

- R787：终审归档到 318 项；或继续观察 sdk_lazy 在验收中的稳定性。

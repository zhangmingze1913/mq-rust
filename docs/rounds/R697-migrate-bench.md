# R697 · 百万级迁移基准（mq-rust ↔ 4.9.8 CommitLog）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（百万级迁移基准）
> 结果：1,000,000 条消息完成 **导出 4.9.8 CommitLog（50.7s）→ 导入新 mq-rust store（51.9s，~19.3k/s）**；导入后的 store 回放启动 43.9s、lazy 启动 **19ms**。测试保持 279。

---

## 1. 脚本（`scripts/bench-migrate.sh [N]`）

1. `bench-store` 生成 N 条 mq-rust store（batch=1000）；
2. `migrate-4x --store-root … --export-4x` 导出为 4.9.8 CommitLog；
3. `migrate-4x --commitlog … --store-root` 导入到新 store；
4. `bench-store --open-only`（回放）与 `--lazy-open`（CQ 索引）测冷启动；
5. `du` 输出体积。

## 2. 实测（1M × 64B，WSL 6 vCPU/6GB/SSD）

```text
== 1. seed mq-rust store
append messages=1000000 ms=29791 rate=33567/s
== 2. export to 4.9.8 CommitLog
export ms=50740 size=202000000
== 3. import 4.9.8 CommitLog
import ms=51936 rate=19254/s
== 4. cold start imported store (replay)
open_only ms=43863 snapshot=false messages=1000000 bytes=64000000
== 5. cold start imported store (lazy)
open_only ms=19 snapshot=false messages=1000000 bytes=0
== 6. sizes
383M  src store
263M  imported store
193M  4.9.8 commitlog
```

| 指标 | 数值 |
|---|---|
| 导出（mq-rust → 4.9.8） | 50.7s（约 197 万条/分钟） |
| 导入（4.9.8 → mq-rust） | 51.9s，**~19.3k msg/s** |
| 导入后回放启动 | 43.9s |
| 导入后 lazy 启动 | **19ms** |
| 体积 | 4.9.8 commitlog 193MB；导入 store 263MB |

## 3. 结论

- 迁移吞吐约 **19k msg/s**，百万级数据分钟级完成，可作为生产迁移的基线；
- 导入后的 lazy 启动仍为毫秒级（19ms），证明 lazy 路径与导入数据兼容；
- 回放启动仍 ~44s（与 store 大小线性），生产建议迁移后显式 `--lazy-startup` 或 checkpoint + 待快照优化；
- 本基准为单机、顺序写入，未覆盖消费队列/索引文件迁移（当前 `migrate-4x` 只迁移 commitlog 消息）。

## 4. 文档更新

- [33-计划](../33-对标复评与实施计划.md) G2 追加迁移基准；
- [35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1 更新为"已完成 1M 迁移基准，剩 3 节点 K8s"；
- README / CHANGELOG 记录脚本与数字。

## 5. 下一步

- R698：仅剩 P1 的 **3 节点 K8s**（或 kind/k3s 多节点尝试）；否则转入 G21–G23（吞吐/长跑，受硬件限制）。

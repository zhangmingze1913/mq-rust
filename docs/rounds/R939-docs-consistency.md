# R939 · 文档一致性核对：数字、版本与坏转义

> 日期：2026-12-08
> 目标：让 README 与 docs 同代码/测试保持一致
> 结果：修正 6 处过期数字/标题、1 处损坏转义，统一版本号；1,303 个链接全部有效，341 项测试与 docs 门禁通过。

---

## 1. 背景

随着 R926–R938 的优化与调优，测试数从 333 增至 **341**、新增 docs/46/47，README 顶部仍写 335、docs/20 写 336、docs/36 标题停留在 "R788"、docs/42 头部有损坏转义；同时 workspace 版本 0.1.0 与 tag/docs 的 0.9.0-rc.1 不一致（`mq-broker --version` 会打印 0.1.0）。

## 2. 修正内容

| 文件 | 修正 |
|---|---|
| README.md | 测试数 335 → **341**；性能行改为同批中位 17,123 vs 15,049（异步）/8,065 vs 5,056（同步）并指向 docs/39 §45/§54；阶段说明补 R682–R938 |
| docs/20 | 336 → **341**；日期 → 2026-12-08 |
| docs/36 | 标题 "R788 更新" → "R938 更新"；日期 → 2026-12-08；门槛证据 291 → **341** |
| docs/37 | 标题 → "R938 更新"；基线 R571–R910/335 → R571–R938/**341** |
| docs/33 | 末尾验证块 335（旧分项）→ **341** |
| docs/42 | 头部字面量 `\tools` / `\n` 修正为正常文本与 `tools/mq-bench` |
| Cargo.toml / Cargo.lock | workspace 版本 0.1.0 → **0.9.0-rc.1**（10 个 mq-* crate 同步），`--version` 与文档一致 |

## 3. 验证

```text
docs consistency: OK (tests=341, round=R939, dist=False)
相对链接 1,303 个 → 缺失 0
mq-broker --version → mq-broker 0.9.0-rc.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 341 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0）
```

## 4. 保留的历史记录

- `docs/rounds/*` 与汇总表中各轮测试数为当时真实值（如 R851 的 334），不改写；
- docs/33 中 R571 行引用 `store.rs` 为历史路径，R903 拆分后以 `store/` 模块为准。

## 5. 后续

- 新轮次提交时同步更新 README 顶部基线、docs/20 第 63 行、docs/36/37 基线、`scripts/check-docs.ps1` 的 `ExpectedTests`/`latestRound`；
- 发版时同时更新 tag、workspace 版本与 `scripts/build-dist.ps1` 的产物名。

# R911 · full 验收通过（集成测试证据）

> 日期：2026-12-07
> 目标项：3）集成测试与性能分析
> 结果：`scripts/acceptance.sh full` 全部通过：gate、sdk4、sdk5、sdk_lazy、admin_smoke、migrate_100k，`ACCEPTANCE_OK mode=full`。

---

## 1. 执行

```bash
bash scripts/acceptance.sh full
```

- 环境：WSL Ubuntu 24.04 / rustc 1.100.1 / protoc 3.21.12 / JDK 17；
- 代码：R910 提交态（`95680ea`）；
- 从干净 tar 拷贝重建（排除 `.git`/`target`/`dist`/`data`）。

## 2. 结果

| 阶段 | 结果 |
|---|---|
| gate（fmt / clippy / 335 测试） | **PASS** |
| gate_docs | SKIP（SkipDist 口径） |
| sdk4（官方 4.9.8 SDK） | **PASS** |
| sdk5（官方 5.x SDK） | **PASS** |
| sdk_lazy（lazy 启动） | **PASS** |
| admin_smoke | **PASS** |
| migrate_100k（10 万条迁移） | **PASS** |

```text
ACCEPTANCE_OK mode=full
FULL_EXIT=0
```

## 3. 说明

- `migrate_100k` 覆盖 mq-rust → 4.9.8 CommitLog → mq-rust 的导入导出与冷启动；
- 本轮未改代码，验证的是 R910 文档提交后的完整链路；
- 完整日志在 WSL `/tmp/acceptance-full.log`（未入库）。

## 4. 后续

- R912：release 下补消费/启动重复测量（3 次取中位），完善 docs/42；
- 连接级批量的可行性文档（目标项 1）仍待开展。

# R742 · 回归确认：acceptance full 全绿（302 项）

> 日期：2026-12-06
> 计划来源：[R741](../rounds/R741-migrate-offsets.md)（迁移改动后的回归）
> 结果：`scripts/acceptance.sh full` 全绿：gate（302 项）、4.9.8/5.x/lazy SDK、admin_smoke、100k 迁移基准。Rust 测试保持 302。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
```

## 2. 结论

R738–R741（lazy 索引按需扫描、lazy 索引端到端断言、migrate 保留 queueId、migrate 导入消费位点）未引入回归；`full` 模式覆盖迁移基准。

## 3. 下一步

- R743：把 `--consumer-offset-json` 接入 `validate-4x-store` 闭环；或终审归档到 302 项。

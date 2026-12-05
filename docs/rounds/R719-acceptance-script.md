# R719 · 一键验收脚本（`scripts/acceptance.sh`）

> 日期：2026-12-05
> 计划来源：[37-1.0 预览发行说明](../37-1.0预览发行说明.md)（把散落的验证收敛为一条命令）
> 结果：新增 `scripts/acceptance.sh`，一条命令依次跑 fmt/clippy/test、4.9.8 SDK、5.x SDK、lazy SDK（可选迁移基准与 Docker 集群），输出 PASS/FAIL 汇总。本轮 quick 全部通过。

---

## 1. 用法

```bash
scripts/acceptance.sh          # quick：gate + 4.9.8 SDK + 5.x SDK + lazy SDK
scripts/acceptance.sh full     # + 100k 迁移基准
scripts/acceptance.sh docker   # + Docker 3 节点 Raft（需 dockerd）
scripts/acceptance.sh all      # 全部
```

失败时退出码非 0，并打印 `ACCEPTANCE_FAILED`；日志默认 `/tmp/acceptance.log`。

## 2. 本轮 quick 结果

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP      # WSL 内无 PowerShell；Windows 侧单独跑 check-docs.ps1
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE_OK mode=quick
```

- gate：`fmt --check` + `clippy -D warnings` + `cargo test --workspace`（291 项）；
- sdk4：官方 4.9.8 生产+消费；
- sdk5：官方 5.x Simple/Push/PushRetry/PushDlq；
- sdk_lazy：普通 broker 写入/消费后 `--lazy-startup` 重启，官方 4.9.8 SDK 再次通过。

## 3. 过程中修复

| 问题 | 修复 |
|---|---|
| 脚本在 Windows 检出为 CRLF，`set -euo pipefail` 被当成 `pipefail\r` | 脚本启动时对 `scripts/*.sh` 与工具 runner 统一 `sed 's/\r$//'` |
| 集成测试偶发端口竞争（`trace_topic` 一次 admin 连接被拒） | gate 阶段 `cargo test --workspace` 失败时自动重试一次 |
| WSL 无 PowerShell | `gate_docs` 自动 SKIP（Windows 侧仍由 check-docs 把关） |

## 4. 下一步

- R720：把 `acceptance.sh` 纳入 docs/36 的"如何一键复验"说明，或继续做 `full`/`docker` 模式的一次完整运行记录。

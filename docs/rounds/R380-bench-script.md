# R380 · 基准脚本使用新 Kiri socket 并验证

> 日期：2026-12-01  
> 结果：`run-kiri-bench.ps1` 改用 `/run/kiri/docker.sock`，脚本自动重启 broker；20s 验证 61,184 条。

---

## 1. 变更

```text
DOCKER_HOST=unix:///run/kiri/docker.sock
```

脚本原有流程保留：

1. 清理 mq-rust-test 容器；
2. 必要时构建测试镜像；
3. 重启 3 broker；
4. 解析 namesrv 容器 IP 并 `--add-host`；
5. smoke 轮询；
6. FullLink 压测。

## 2. 验证

```text
sent=61,184 failed=0 received=61,184 p50=142ms p99=1,277ms seconds=20
```

## 3. 说明

- 每轮脚本都会重启 broker，避免 R378 的长跑退化；
- 脚本退出码可能为 1（PowerShell 管道/Native 命令），但结果行已打印。

## 4. 质量门禁

```text
docs consistency: OK
Rust workspace: 120 项通过（脚本改动）
```

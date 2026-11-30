# R330 · Kiri 镜像构建回退脚本

> 日期：2026-11-30  
> 结果：新增 `build-kiri-image.ps1`，BuildKit 失败时自动用 `DOCKER_BUILDKIT=0` 重试；本轮默认快照镜像已构建，但 smoke 仍被环境阻塞。

---

## 1. 构建问题

BuildKit 报错：

```text
Can't add file ... to tar: io: read/write on closed pipe
Kiri's builder (BuildKit) did not start
```

重试 legacy：

```text
DOCKER_BUILDKIT=0 docker build ...
Successfully tagged mq-rust:latest
```

## 2. 脚本

`scripts/build-kiri-image.ps1`：

1. 先用 BuildKit；
2. 失败后用 legacy builder；
3. 两者都失败时输出日志路径。

## 3. 验证

- legacy 构建成功；
- 重启 Kiri 后镜像存在；
- smoke 在 stop `kiri-k8s` 后仍失败/挂起，未取得默认 30s 快照的 600s 数据。

## 4. 边界

- 脚本依赖 Kiri WSL 与绝对路径；
- legacy builder 已 deprecated；
- 未解决 smoke 挂起。

## 5. 质量门禁

```text
Rust workspace: 115 项通过（未改 Rust）
```

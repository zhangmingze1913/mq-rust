# R334 · Kiri WSL 恢复（镜像需重建）

> 日期：2026-11-30  
> 结果：通过安装 Kiri 0.3.0 MSI 恢复 `kiri-linux.tar.gz` 与 WSL 发行版；原镜像/容器数据丢失，需要重建。

---

## 1. 问题

`wsl --terminate kiri` 后：

```text
WSL2 ... ERROR_PATH_NOT_FOUND
ext4.vhdx
```

Kiri 日志：

```text
setup linux: kiri-linux.tar.gz is missing from Kiri's folder
```

本地 `AppData\Local\Kiri` 中没有 `wsl/kiri/ext4.vhdx` 与 `kiri-linux.tar.gz`。

## 2. 恢复

1. 下载并安装 Kiri 0.3.0 x86_64 MSI；
2. 安装包带 `kiri-linux.tar.gz`；
3. 启动 Kiri，重新创建 `ext4.vhdx`；
4. `wsl -l -v` 显示 `kiri Running`；
5. Windows `docker.exe` 使用 `kiri` context 可用。

## 3. 数据影响

- 原 `mq-rust:latest`、`mq-rust-test:latest` 镜像丢失；
- 原容器/数据丢失；
- WSL 内 Docker socket 路径与旧脚本可能不同，需重新确认。

## 4. 后续

```text
1. 重建 mq-rust:latest（legacy builder）
2. 重建 mq-rust-test:latest
3. 重新跑 smoke/60s 验证 R333 选举超时
```

## 5. 质量门禁

```text
Rust workspace: 115 项通过（代码未变）
```

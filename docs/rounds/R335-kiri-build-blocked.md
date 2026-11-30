# R335 · Kiri 恢复后构建仍失败

> 日期：2026-11-30  
> 结果：Kiri 0.3.0 发行版可启动，但 WSL 内无 docker CLI；Windows `docker.exe` 构建时 VM 停止，镜像仍未重建。

---

## 1. 恢复结果

- `wsl -l -v`：`kiri Running`；
- Kiri doctor：

```text
engine  ok    Kiri 0.3.0, socket /run/kiri/docker.sock
docker  warn  no `docker` command found on PATH
```

- WSL 内 `kiri` CLI 存在，但 `kiri build` 无输出/退出 1；
- Windows `docker.exe` 可用（context `kiri`）。

## 2. 构建尝试

Windows：

```text
docker.exe build -f deploy/Dockerfile -t mq-rust:latest .
```

输出：

```text
Pulling moby/buildkit:buildx-stable-1 for Kiri's builder
Sending build context to Docker daemon  901.6kB
the VM stopped
```

VM 停止，镜像未构建。

## 3. 影响

- `mq-rust:latest` / `mq-rust-test:latest` 仍缺失；
- 无法跑 smoke/60s/600s；
- R333 选举超时未验证。

## 4. 后续建议

1. 在 WSL 安装 docker CLI（apt 或 Kiri setup）；
2. 或使用 `kiri machine create` 新建独立机器；
3. 重新构建镜像后跑 smoke。

## 5. 质量门禁

```text
Rust workspace: 115 项通过（代码未变）
```

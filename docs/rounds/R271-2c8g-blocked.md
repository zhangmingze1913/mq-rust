# R271 · 2C8G 前置条件受阻

> 日期：2026-11-29  
> 结果：无法在 2C8G 下复测；Kiri registry 代理/TLS 故障，镜像与基础镜像均不可用。

---

## 1. 前置条件

```text
2 CPU / 8 GB
Kiri 容器
```

## 2. 尝试

- 检查 Kiri：4 CPU / 9.9GB，需限制到 2C8G；
- 重新构建 `mq-rust:latest`、`mq-rust-test:latest`；
- 拉取 `debian:bookworm-slim`、镜像站；
- 关闭/恢复 Windows 系统代理；
- 重启 Kiri 与 clash。

## 3. 错误

```text
couldn't reach Docker Hub through the proxy http://127.0.0.1:7897
network error: io: unexpected end of file
failed to resolve source metadata ... debian:bookworm-slim: not found
```

Kiri 的 Windows 代理中继当前不可用，Docker Hub/镜像站均 TLS EOF；本地 mq-rust 镜像已被清理，无法重建。

## 4. 结论

- 本轮无法满足 2C8G 前置条件并取得数据；
- 已有 4C/10GB 结果（R262–R270）仍有效；
- 需恢复 Kiri 网络/代理，或提供本地镜像 tar / 预构建二进制。

## 5. 质量门禁

```text
未运行压测；代码未改动
```

## 6. 后续

恢复 Clash Verge 后 Kiri 代理恢复，镜像构建成功；2C8G 结果见 R272。

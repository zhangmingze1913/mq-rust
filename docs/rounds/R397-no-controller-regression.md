# R397 · 无 Controller 60s 仍仅 41k：环境退化

> 日期：2026-12-01  
> 结果：关闭 Controller 后 60s 仍只有 41,472，说明 R396 异常不是 BrokerId/meta 改动导致，而是 Kiri/宿主性能退化。

---

## 1. 对照

| 配置 | sent | p50 | p99 |
|---|---|---|---|
| 有 Controller（R396） | 11,776 | 1,255ms | 20.8s |
| **无 Controller（R397）** | **41,472** | **1,079ms** | 12.7s |
| 历史无 Controller（R371） | 457,216 | 45ms | 1.25s |

## 2. 判断

- 关闭 Controller 仍未恢复，排除 R391–R394 的单一责任；
- 同镜像/同 Kiri 从 457k 降到 41k，环境退化约 10×；
- 需重启 Kiri VM / 宿主后复测。

## 3. 后续

- 重启 Kiri 或 `wsl --shutdown` 后复测；
- 清理磁盘/内存；
- 再决定是否回退 Broker meta 改动。

## 4. 质量门禁

```text
workspace: 130 项通过（代码未变）
```

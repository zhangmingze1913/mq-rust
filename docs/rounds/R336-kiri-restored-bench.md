# R336 · Kiri 恢复后 60s/300s 新基线

> 日期：2026-11-30  
> 结果：WSL 安装 docker CLI 后，用 Kiri Forge 重建镜像；60s 461,824 条、300s 700,928 条，均为目前最好；600s 因路由更新异常失败。

---

## 1. 环境恢复

- WSL Alpine：`apk add docker-cli`；
- Kiri 0.3.0 socket：`/run/kiri/docker.sock`；
- 镜像构建：`kiri build`（Forge），BuildKit 缓存损坏不可用；
- `mq-rust:latest`、`mq-rust-test:latest` 重建。

## 2. 60s

```text
sent=461,824
failed=1,024
received=463,616
p50=63ms
p99=1,118ms
```

## 3. 300s

```text
sent=700,928
failed=11,264
received=714,496
p50=70ms
p99=7,939ms
```

失败率约 1.6%。

## 4. 600s

测试在路由更新处异常退出：

```text
MQClientInstance.updateTopicRouteInfoFromNameServer
```

未取得 `FULL_LINK_RESULT`。

## 5. 对照

| 场景 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| R325 有界 60s | 263,680 | 2,560 | 66ms | 2.46s |
| **R336 60s** | **461,824** | 1,024 | **63ms** | **1.12s** |
| R332 300s | 559,616 | 27,392 | 112ms | 18.6s |
| **R336 300s** | **700,928** | 11,264 | **70ms** | **7.94s** |

## 6. 判断

- 选举超时 5/10s + 路由跟随 leader 明显改善；
- 300s 失败率 1.6%，接近历史最好；
- 600s 仍出现路由/leader 抖动，需要继续定位。

## 7. 质量门禁

```text
Rust workspace: 115 项通过（代码未变）
```

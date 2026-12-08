# R936 · TFO/BBR/busy-poll 可行性结论 + 调优收尾

> 日期：2026-12-08
> 目标：tokio/tcp/socket/软件/网络/操作系统系统性调优
> 结果：三项剩余候选均判定不可用（TFO 需客户端支持、WSL 无 BBR、busy-poll 与低 CPU 占用矛盾）；系统调优清单完成，保留 3 项、否决 4 项。

---

## 1. 可行性探测

| 项 | 探测 | 结论 |
|---|---|---|
| TCP_FASTOPEN | `tcp_fastopen=1`（客户端）；服务端需 `=3` + `setsockopt`；客户端 4.9.8 不发 TFO cookie | 不实现 |
| BBR | 可用拥塞控制仅 `reno cubic` | 不可用 |
| SO_BUSY_POLL | `busy_poll=0/busy_read=0`，有 CAP_NET_ADMIN | 不采用（broker 0.14 核） |
| SO_INCOMING_CPU | 需多队列/RPS，回环无意义 | 不适用 |

## 2. 系统性调优最终结论

| 类别 | 项 | 结果 | 状态 |
|---|---|---|---|
| socket | TCP_NODELAY | +1.0% | **保留** |
| socket | backlog 4096 + REUSEADDR | 持平 | **保留**（健壮性） |
| tokio | worker 默认 min(4, cores) | 受控 +8.5~9.8% | **保留**（`MQ_TOKIO_WORKERS`） |
| OS/TCP | sysctl 组合 | 无效 | 不改 |
| socket | SO_SNDBUF/RCVBUF 256KB | -11.9% | 默认关闭 |
| tokio/socket | SO_REUSEPORT 分片 | -1.5% | 回退 |
| TCP | TCP_FASTOPEN | 客户端不支持 | 不实现 |
| TCP | BBR | WSL 内核无模块 | 不可用 |
| socket | SO_BUSY_POLL | 与 0.14 核占用矛盾 | 不采用 |

## 3. 验证

- 本轮无代码改动（仅文档）；代码为 R934 提交态：341 项测试、quick 全绿（R933/R935 期间验证）。
- bench 脚本新增端口守卫（R935）避免无效端口静默失败。

## 4. 边界与后续

- 结论基于 WSL 回环 + 4 连接 + release 构建；多机/高连接数场景需重新评估 `SO_REUSEPORT` 与 sysctl；
- 若换到物理机/内核支持 BBR 的环境，拥塞控制仍是值得复测的项。

# R835 · 回归确认：quick 一次通过（331 项）

> 日期：2026-12-06
> 计划来源：R832–R834（回复消息链路）后的回归
> 结果：`acceptance.sh quick` 退出 0，`RETRY_COUNT=0`、`TOTAL=331`，`ACCEPTANCE_OK mode=quick`。

---

## 1. 本轮结果

```text
QUICK_EXIT=0
RETRY_COUNT=0        # gate
TOTAL=331
ACCEPTANCE_OK mode=quick
```

## 2. 覆盖的改动

| 轮次 | 内容 |
|---|---|
| R832 | 324/325→326 clientId 定向推送 |
| R833 | 同步等待 326 响应 + 可选落盘；mq-tc 测试去抖 |
| R834 | `--store-reply-message` / `storeReplyMessageEnable` 配置化 |

SDK 4.x/5.x、lazy 索引、admin 冒烟全部通过，说明回复消息链路未影响既有协议与事务路径。

## 3. 下一步

- R836：回到性能/功能剩余项——可在 F2（CQ/索引迁移）、F3（K8s 多节点）或一次 full/docker 轮换回归中选择。

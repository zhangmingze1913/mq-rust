# R532 · cap 对比受环境负载影响，未完成

> 日期：2026-12-03  
> 结果：尝试在同一镜像上对比 `MQ_COMMIT_COALESCE_MAX=1024/2048/4096`，但宿主机 load 3.85（4 CPU）、冷启动和客户端卡住导致结果不可用。

---

## 1. 现场

```text
nproc=4
load average: 3.85, 2.91, 3.20
/data 使用 7%
```

cap=1024 预热后：

```text
sent=3,328 failed=1,024 p50=731ms p99=134,832ms
```

- 远低于 R529 的 4096（sent 266,752/600s）；
- 但宿主负载与冷启动差异大，不能归因于 cap；
- 首次对比脚本在冷启动时客户端卡住 17 分钟，已终止。

## 2. 结论

- 本轮没有完成受控对比；
- cap 默认仍为 4096（R529 600s 验证过）；
- 需要固定 cpuset、清理 kind/构建进程、每轮独立预热后再比；
- 不据此调整默认值。

## 3. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 4. 后续

- 停掉 kind control-plane 与后台构建；
- 固定 cpuset 0-3；
- 每 cap 独立卷、预热 60s、跑 3×20s；
- 记录 sent/p50/p99/leader_changes。

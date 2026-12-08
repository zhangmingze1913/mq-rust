# R937 · pinned CPU/NUMA、io_uring、DPDK 与 TFO 抓包级验证

> 日期：2026-12-08
> 目标：系统性调优的二期（此前列为"未做"的项）
> 结果：TFO 抓包确认客户端不发 TFO 选项；io_uring 内核可用但 tokio 不集成；DPDK 无 hugepage/vfio 不可行；CPU 绑核 **-5.9%** 不采用；NUMA 单节点不适用。

---

## 1. TFO 抓包级验证（已完成）

自写 AF_PACKET 嗅探器（`tools/netprobe/tfo_sniff.c`）在回环上捕获到 **4 个客户端 SYN，TFO 选项（kind 34）为 0**：

```text
tcp_syn=4 tfo_option=0
server tcp_fastopen: 1
```

结合 `net.ipv4.tcp_fastopen=1`（仅客户端语义），证明 RocketMQ 4.9.8 的 Netty 客户端**不请求 TFO**，服务端开启无收益 → 与 R936 结论一致，且现在有抓包证据。

## 2. io_uring

`/proc/sys/kernel/io_uring_disabled=0`，直接调用 `io_uring_setup`（syscall 425）成功：

```text
io_uring_setup OK fd=3 (features=0)
```

- 内核支持；
- 但 tokio 无 io_uring 驱动，接入需更换运行时（monoio/glommio），属于重写级改动；
- 结合 broker 仅 0.14 核的现状，**不投入**。

## 3. DPDK

| 检查 | 结果 |
|---|---|
| 2MB/1GB hugepages | **0 / 0** |
| `/dev/vfio` | **不存在** |
| 用户态 NIC PMD | WSL 虚拟网卡无 DPDK 支持 |

→ **不可行**（需要宿主配置 hugepage 与设备直通）。

## 4. CPU 绑核（负结果）

broker+namesrv 用 `taskset -c 0-3` 绑定到 4 个核，其余留给 JVM，3 对对照：

| 对 | 绑核 | 不绑核 |
|---|---|---|
| 1 | 14,993 | 16,584 |
| 2 | 16,653 | 15,361 |
| 3 | 15,198 | 16,155 |
| 中位 | 15,198 | **16,155** |

**-5.9%**：绑核把 JVM 与 broker 挤到固定核上，调度灵活性下降；不采用。

## 5. NUMA

`/sys/devices/system/node/` 仅 `node0` → 单 NUMA 节点，无放置策略可调 → **不适用**。

## 6. 交付物

- `tools/netprobe/io_uring_probe.c`、`tools/netprobe/tfo_sniff.c`、`tools/netprobe/README.md`（可复现探针）；
- 本文档与 docs/46 §8 汇总。

## 7. 验证

- 探针编译运行通过（gcc）；
- 无 broker 代码改动（R934 提交态，341 项测试；本轮仅新增工具与文档）。

## 8. 后续

- 若日后更换运行时，可重新评估 io_uring；
- 物理机 + hugepage + vfio 环境可再评估 DPDK，但收益应与 0.14 核的现状对比后再决定。

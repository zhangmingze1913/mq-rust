# R978 · 性能漂移定位与代码缺陷修复

> 日期：2026-12-10
> 目标：① 漂移原因；② 未完成/重复校验/缺陷/Rust 规范；③ 继续优化与全量验证。
> 结果：漂移定位为**宿主 CPU 吞吐变化**（非缓存/代码），新增校准工具；
> 修复负 queueId 缺陷（+1 回归测试，353 项）；记录 TC Raft 快照未完成限制。

详见 [docs/56](../56-性能漂移与代码审查.md)。

## 1. 漂移

- `sync + drop_caches` 与否对 TPS 无稳定影响；
- 同批校准稳定（7.41–7.99 M ops），而 broker CPU/条 26–30µs → 83–103µs；
- guest `steal=0`，判定 WSL2 宿主侧资源/频率变化；5 次重复 `tps_cv=7.7%`；
- 新增 `scripts/perf-drift.sh`（tps / cpu_us_per_msg / calib / steal / CV）与
  `mq-loadgen --mode cpu`，后续用归一化指标做跨时段比较。

## 2. 代码审查

- **修复**：负 queueId 只在校验处归一化，store 仍收到 -1 → 拒绝；现在写回 `req.queue_id`，
  负值映射 queue 0，并新增回归测试（`invalid_queue` 3 项）；
- **重复校验**：队列范围在入口与 store 双检，属"语义响应 + 直接调用方保护"，保留；
- **未完成**：`mq-tc` TCP Raft 不支持 InstallSnapshot（注释明示、TC 快照关闭）；
  `mq-raft` 已支持完整快照，记录为已知限制；
- **Rust 规范**：`clippy -D warnings` 通过；pedantic 告警以文档/cast 为主，无正确性类问题。

## 3. 验证

```text
cargo test --workspace → 353 passed
acceptance.sh quick → 全 PASS（TOTAL=353）
java-matrix → 34/34；java-matrix5 → 7/7
docs consistency → OK (tests=353, round=R978)
```

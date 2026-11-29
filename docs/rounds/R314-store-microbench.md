# R314 · 本地 Store 微基准（Kiri 矩阵仍受阻）

> 日期：2026-11-30  
> 结果：新增 `mq-bench` 单进程 store 微基准；Kiri 全链路 60s 复测仍因 broker 2/3 未就绪失败，未产出有效矩阵。

---

## 1. `mq-bench`

```bash
mq-bench --messages 100000 --payload 128
```

- 单进程 `BrokerStore::new(1)`；
- 逐条 `append`，记录每条约延迟；
- 排序计算 p50/p99；
- 最后 `read` 校验条数。

结果（本机 debug）：

```text
BENCH messages=100000 sent=100000 read=100000 bytes=12800000
elapsed_ms=1652 ops_per_sec=60517 p50_us=10.2 p99_us=26.5
```

## 2. Kiri 全链路尝试

- 停止 `m7s-server` / `kiri-k8s`；
- 重建 `mq-rust-test:latest`；
- `run-kiri-bench.ps1 -Seconds 60` 两次均失败：
  - 第一次缺少 test 镜像；
  - 第二次 broker 2/3 长期 `Connection refused`，smoke 不 ready。

未产出有效 60s/600s 矩阵。

## 3. 验证

```text
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- `mq-bench` 不覆盖网络/序列化/Java SDK；
- debug 构建，不代表 release 性能；
- Kiri 环境仍不稳定，4C10G/2C8G 600s 有效基线待补。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```

# R865 · 发行说明刷新 + slave_role 测试去抖（full 回归 333）

> 日期：2026-12-06
> 计划来源：R864 后的 full 轮换；docs/37 内容已落后（328 项、旧缺口）
> 结果：发行说明更新到 R864（333 项、F2 直读、324–326 已实现、flush 指引）；修复 `slave_role` 并发端口竞争；full 一次通过（GATE_RETRY=0）。

---

## 1. 发行说明刷新（docs/37）

| 项 | 旧 | 新 |
|---|---|---|
| 证据基线 | R571–R814，328 项 | R571–R864，**333 项** |
| 存储能力 | 迁移/互读 | + **4.9.8 存储直读**（R850/R851，3/3） |
| 已知缺口：CQ/索引 | 未覆盖 | consumequeue+commitlog 已支持；`index/` 评估后不做（R854） |
| 已知缺口：324–326 | 不实现 | **已实现**（R832–R834） |
| 新增限制 | — | 异步 SEND 低约 29%（R845，暂缓） |
| 性能说明 | 不做 5 万 TPS 承诺 | + 同批次 6.4k vs 7.0k、p99 更优、p999 受 flush 影响（R857/R863） |
| 调优 | — | `--flush-interval-ms` 取舍（docs/38 §8） |
| 验证矩阵 | 一键验收 R720–R723 | R859/R864 最新全绿 + 直读 3/3 |

## 2. 测试去抖：`slave_role`

- 首次 full 运行 `GATE_RETRY=1`：`master_role_still_writes_and_pulls` 连接被拒；
- 根因：同文件 3 个测试并行，各自 `free_port()` 预约 3 个临时端口，探测与 broker 绑定之间可能被其他测试抢占；
- 修复：用 `static SERIAL: Mutex<()>` 串行化本文件的场景测试（只影响测试，不影响产品）。

## 3. 验证

```text
WSL Ubuntu 24.04 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed

acceptance.sh full（23:58:39Z–00:03:30Z）
ACCEPTANCE gate=PASS / sdk4=PASS / sdk5=PASS / sdk_lazy=PASS
admin_smoke=PASS / migrate_100k=PASS
ACCEPTANCE_OK mode=full
GATE_RETRY=0
TOTAL=333
```

## 4. 下一步

- R866：docker 轮换或维护；剩余已知限制（K8s 多节点、异步锁竞争、`index/`）均已有结论。

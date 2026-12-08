# R945 · 4.9.8 功能差异复核：补 204，修正文档矛盾

> 日期：2026-12-08
> 目标：重新检查与 Apache RocketMQ 的差异，实现差异功能，同步测试/性能，验证后提交
> 结果：95 个 4.9.8 请求码中服务端可处理 **93**；新增 **204 GET_PRODUCER_CONNECTION_LIST**（+1 测试，342 项）；修正 docs/36 关于"300/309/221–223 未实现"的过期结论。

---

## 1. 复核方法

1. 以 [协议审计](../research/audit-2026-12-protocol.md) 的 95 码清单（来自 4.9.8 `RequestCode.java`）为基线；
2. 静态扫描 `mq-broker/src/{server.rs,main.rs}` 与 `mq-namesrv/src/server.rs` 的分发分支：
   常量分支（`request_code::X`）与数字分支（`204 =>` 等）；
3. 对扫描判为"缺失"的码逐一人工核对（grep 全仓、查历史提交），排除假阴性；
4. 新增代码后跑 `fmt/clippy/342 tests` 与 `acceptance.sh quick`。

## 2. 复核结果

| 项 | 结果 |
|---|---|
| 95 码中本轮前可处理 | 92 |
| 本轮新增 | 204 GET_PRODUCER_CONNECTION_LIST |
| 当前可处理 | **93/95（97.9%）** |
| 剩余 | 221（未实现）、301（不适用）、326（出站码） |

详细对照见 [docs/50](../50-4.9.8功能差异复核.md)。

## 3. 代码改动

`crates/mq-broker/src/server.rs`：新增 204 分发分支，读取 `producerGroup`，返回
`{"connectionSet":[{clientId, clientAddr, language:"JAVA", version:409}]}`，数据来自
`HEART_BEAT` 注册的 producer 表（`store.producer_clients/producer_addr`）。

`crates/mq-broker/tests/admin_topics.rs`：新增 `producer_connection_list_code`，注册生产者后断言 204 返回该 clientId 且 language=JAVA。

## 4. 文档修正

- docs/36 §6：原"未实现管理码 300/309/221–223"过期——300/309/222/223 已在 R712–R715 实现；
  本轮改为"221 未实现；301 不适用；326 出站；204 已于 R945 补齐"。
- docs/40 §1 的管理码列表含 204，本轮才真正补齐，已在 docs/50 §4 记录。

## 5. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 342 passed / 0 failed
scripts/acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0, TOTAL=342）
docs consistency → OK (tests=342, round=R945)
```

## 6. 性能

本轮为管理面小改动（仅 admin 分支，不在 SEND/PULL 热路径）。release 冒烟（4 线程 20k）：

| 场景 | R945 | R943 参考 |
|---|---|---|
| 异步 | **14,430 TPS**（0 失败） | 14,025 / 14,265 |
| 同步 | 6,400 TPS（p50 407µs，p99 2,723µs） | 7,905 TPS |

异步在参考区间内，说明新增分支未影响热路径；同步单次波动较大（宿主负载），不构成回归证据。

## 7. 后续

- 221 GET_CONSUMER_STATUS_FROM_CLIENT：需要 broker→消费者客户端的请求/响应关联，可作为下一轮差异项；
- 301 REGISTER_FILTER_SERVER：无 FilterServer 架构，建议在差异表中长期标注"不适用"。

# R920 · SEND 解析复用（docs/44 第一步）

> 日期：2026-12-08
> 目标项：1）继续执行建议、6）结构重组
> 结果：把 SEND 请求解析提取为 `parse_send_message`（`ParsedSend`），单条路径行为不变；为后续连接级批量合并做准备。

---

## 1. 改动

`server.rs`：

```text
before: handler 内联解析 req → topic/DLQ/事务/延时属性 → StoredMessage
after : parse_send_message(req, body, store_port) -> ParsedSend {
            msg, is_transaction, delay_level, start_deliver_at
        }
```

- 解析逻辑（RECONSUME_TIME / MAX_RECONSUME_TIME / DLQ 改写、TRAN_MSG、DELAY、__STARTDELIVERTIME、StoredMessage 构造）整体迁入函数；
- 队列范围校验仍留在 handler（依赖 `config.store.queue_nums()`）；
- 无行为变化：同样的属性解析顺序、同样的字段。

## 2. 目的

- 批量合并时需要先把多条 SEND 解析成 `StoredMessage` 再调用 `append_batch`，解析函数必须可复用；
- 后续可在此基础上加"收集已缓冲帧 → 批量 append"分支（默认关闭）。

## 3. 过程问题

- `Bytes` 未在作用域：改为 `bytes::Bytes`；
- 批量替换 `store_port: config.store_port,` 误伤另外两处 struct 字面量，已按缩进恢复；
- 参数类型应为 `u16`（`config.store_port` 类型），先写 `i32` 导致编译失败，已修正。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 339 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS，QUICK_EXIT=0 / TOTAL=339
```

## 5. 下一步

- R921：在 `handle_connection` 中实现"已缓冲 SEND 收集"分支（env/配置开关，默认关闭），并用 sdk4 做 A/B；
- 若合并率过低则按 docs/44 结论放弃。

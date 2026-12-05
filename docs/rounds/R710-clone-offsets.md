# R710 · 300 段管理码：302 过滤器注册、314 克隆消费位点

> 日期：2026-12-05
> 计划来源：管理码覆盖审计（R705–R709 续）
> 结果：新增 `REGISTER_MESSAGE_FILTER_CLASS(302)`（接受）与 `CLONE_GROUP_OFFSET(314)`（真实复制源组位点到目标组）；314 加入 admin 门禁。测试 285 → 286。

---

## 1. 实现

| 码 | 名称 | 处理 |
|---|---|---|
| 302 | REGISTER_MESSAGE_FILTER_CLASS | ✅ SUCCESS + remark（过滤在客户端执行，broker 仅接受注册） |
| 314 | CLONE_GROUP_OFFSET | ✅ 读取 `srcGroup` 的 `consumer_offsets`（可按 `topic` 过滤），逐条 `update_offset` 到 `destGroup`，remark 报告克隆条数；缺参数 → SYSTEM_ERROR |
| 300/309 | QUERY_TOPIC_CONSUME_BY_WHO / CONSUME_MESSAGE_DIRECTLY | 未实现（语义依赖客户端/复杂拓扑，暂不臆造） |
| 221/222/223 | INVOKE_BROKER_* | 未实现（broker→namesrv 调用） |

`ADMIN_COMMANDS` 增加 314（数组长度 14）。

## 2. 测试（+1）

`admin_topics.rs::clone_group_offset_copies_offsets`：
1. `UPDATE_CONSUMER_OFFSET` 为 `clone-src` 写入 `clone-topic@0=9`；
2. `CLONE_GROUP_OFFSET(314)` src→dst；
3. `GET_ALL_CONSUMER_OFFSET(43)` 断言源/目标组均为 9；
4. `REGISTER_MESSAGE_FILTER_CLASS(302)` → SUCCESS。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 286 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 302 | broker 不保存 filter class，仅返回成功 |
| 314 | 逐条复制，非原子；离线组同样复制 |
| 未实现 | 300/309/221–223 维持无响应（不在本次范围） |

## 4. 下一步

- R711：300/309 的语义化实现或最终复核收尾。

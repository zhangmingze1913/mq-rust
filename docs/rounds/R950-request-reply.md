# R950 · request-reply（324/325/326）打通，矩阵 27/27

> 日期：2026-12-09
> 目标：用官方 Java 客户端验证请求-应答链路并修复缺陷
> 结果：修复 4 个回复链路缺陷；`producer.request()` 端到端通过；矩阵 **27/27**；测试 **347**。

---

## 1. 场景

`producer.request(msg, 8000)` → 消费者用 `MessageUtil.createReplyMessage(request, "pong")`
构造回复并经 `producer.send(reply)` 发出 → 期望收到 `pong`。

## 2. 发现的 4 个缺陷

| # | 缺陷 | 证据/根因 | 修复 |
|---|---|---|---|
| 1 | 消费者 `createReplyMessage` 报 `property[CLUSTER] is null` | 4.9.8 broker 会给带 `REPLY_TO_CLIENT` 的请求消息补 `CLUSTER` 属性；mq-rust 未补 | SEND 路径对含 `REPLY_TO_CLIENT` 的消息追加 `CLUSTER`（用 `PROPERTY_SEPARATOR`/`NAME_VALUE_SEPARATOR`） |
| 2 | 324 报 `REPLY_TO_CLIENT missing` | 属性分隔符反向使用（键值应为 `\u{1}`、属性间为 `\u{2}`） | 按 `mq_protocol::message` 常量解析 |
| 3 | 325（V2）仍报属性缺失 | 324 分支直接用 V1 ext 读 `properties`，V2 是单字母头 | 325 走 `SendMessageRequest::from_ext(ext, true)` 解码 |
| 4 | 326 推给客户端后 `process reply message fail` | 326 继承 325 的 V2 头，而客户端用 V1 `ReplyMessageRequestHeader` 解码 | 重建 326 头（topic/queueId/sysFlag/properties/born/store 时间与地址） |

## 3. 测试

- `reply_message.rs`：现有 324 测试改用正确属性编码；
- 新增 `reply_v2_header_is_decoded_and_pushed_as_v1`（325 单字母头 → 326 V1 头断言）；
- `server.rs` 新增单元测试 `reply_requests_get_the_cluster_property`（CLUSTER 注入与幂等）。

## 4. 矩阵结果

```text
MATRIX request_reply PASS reply=pong (1051ms)
MATRIX_SUMMARY passed=27 failed=0
```

## 5. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 347 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0, TOTAL=347）
docs consistency → OK (tests=347, round=R950)
```

## 6. 后续（docs/51 §7）

R951 5.x gRPC 场景 + release 性能复核；R952 文档收尾。

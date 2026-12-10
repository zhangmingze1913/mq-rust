# R985 · CQ tag_hash 对齐 Java tagsCode（358 项）

> 日期：2026-12-11
> 目标：对齐 4.9.8 ConsumeQueue 的 tagsCode 字段。
> 结果：CQ 写入 `tags_code`（Java `String.hashCode()`，i64 符号扩展），覆盖正常追加与
> CQ 修复路径；测试 357 → **358**。

---

## 1. 上游行为

4.9.8 `MessageExtBrokerInner.tagsString2tagsCode`：
- tags 为空 → 0；
- 否则 `tags.hashCode()`（Java 的 32 位 hash，按 long 符号扩展）写入 ConsumeQueue 的
  `tagsCode` 字段（每条 CQ entry 20 字节中的 tag hash）。

mq-rust 之前所有 CQ entry 的 `tag_hash` 固定为 0。

## 2. 实现

- `store/mod.rs` 新增 `pub(crate) fn tags_code(properties: &str) -> i64`：
  从 properties 读取 `TAGS`（`\u{1}`/`\u{2}` 编码），按 UTF-16 code unit 计算 Java
  `String.hashCode()`，以 i64 返回；
- `append.rs` 的批量 CQ 与单条 CQ 写入、`mod.rs` 的 CQ 尾部补齐与全量重写均改用该值；
- 空 tags / 无 TAGS 属性 → 0，与上游一致。

## 3. 测试

`store/tests.rs::tags_code_matches_java_string_hash`：

```text
tags_code("")               = 0
tags_code("TAGS\u{1}tagA\u{2}") = 3_552_231   // Java "tagA".hashCode()
tags_code("TAGS\u{1}tagB\u{2}") = 3_552_232
tags_code("KEYS\u{1}k\u{2}")    = 0
```

## 4. 验证

```text
cargo test --workspace → 358 passed
acceptance.sh quick → 全 PASS（TOTAL=358）
java-matrix（4.9.8）→ 36/36（tag_filter 等场景通过）
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=358, round=R985)
```

## 5. 下一轮（R986）

1. 对比 ConsumerManageProcessor（offset 查询/更新、consumer 状态）差异并补齐；
2. 性能复核（tag_hash 计算对发送路径的影响，`cpu_us_per_msg` 同批对照）；
3. 继续业务矩阵与文档同步。

# R981 · 负结果：零分配索引键迭代反而慢 5%（已回退）

> 日期：2026-12-10
> 目标：消除 append 热路径上 `index_keys()` 的每消息分配（Vec + String clone）
> 结果：改为 `for_each_index_key` 闭包零分配迭代后，同批 A/B **慢 5.4%**，已回退。

---

## 1. 改动设想

`register_message` 写 IndexFile 前对每条消息调用：

```rust
for key in index_keys(msg) { entries.push((format!("{}#{}", msg.topic, key), ...)); }
```

`index_keys()` 会 `property_value("KEYS")` 分配 String、clone `msg_id`、构造 Vec 并排序去重。
改为 `for_each_index_key(msg, |key| ...)`（`property_value_ref` + `&str` 迭代）理论上省掉
Vec/String 分配，`read.rs` 的 fallback 查询也同步改为闭包遍历。

## 2. 同批 A/B（48 连接、预热 20k、200k 条、交替 3 对）

| 对 | HEAD（Vec 版） | 闭包零分配版 |
|---|---|---|
| 1 | 74,052 TPS | 71,332 TPS |
| 2 | 74,244 TPS | 70,702 TPS |
| 3 | 74,052 TPS | 68,404 TPS |
| 中位 | **74,052** | **70,702（−5.4%）** |

broker CPU：9.05–9.37s vs 9.45–9.67s（约 +3%）。HEAD 三次几乎不变（74.0k），
候选稳定偏低，判定为真实退化而非噪声。

## 3. 处理

- 已完整回退 4 个文件（append/read/mod/index_keys），工作区恢复干净；
- 推测原因：该写法改变了热循环的代码布局/内联形态（闭包 + `format!` 内联），
  收益被指令布局副作用抵消；不再继续追这条微优化；
- 记录为负结果，避免后续重复尝试。

## 4. 验证

```text
回退后与 R980 已验证状态一致：
cargo test --workspace → 353 passed
acceptance.sh quick → 全 PASS（TOTAL=353）
java-matrix → 36/36；java-matrix5 → 7/7
docs consistency → OK (tests=353, round=R981)
```

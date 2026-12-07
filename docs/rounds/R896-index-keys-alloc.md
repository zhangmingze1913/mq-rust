# R896 · index file 键解析零分配化

> 日期：2026-12-07
> 计划来源：R895 分项中 index file 10.65µs、index log 10.22µs
> 结果：`property_value_ref` + `for_each_index_key` + 复用缓冲，去掉每条消息 3–4 次 String 分配；A/B 中位 +4.6%（3/5 对），quick 全绿。

---

## 1. 改动

| 位置 | 之前 | 之后 |
|---|---|---|
| KEYS 读取 | `property_value` 复制整串 | `property_value_ref` 借用 |
| 键集合 | `Vec<String>`（KEYS 每 key + msg_id 各一次分配） | `Vec<&str>` + sort/dedup |
| `topic#key` | 每 key 一次 `format!` | 复用单个 `String` 缓冲 |
| 生效范围 | 单条 append 的 index file 写入 | 同左（批量路径仍需 owned 键） |

## 2. A/B（交错 5 对）

| 对 | 零分配 | baseline |
|---|---|---|
| 1 | 12,188 | 11,574 |
| 2 | 12,837 | 11,655 |
| 3 | 12,903 | 12,143 |
| 4 | 11,312 | 12,723 |
| 5 | 9,809 | 11,068 |
| 中位 | 12,188 | 11,655 |

中位 +4.6%、3/5 对占优；后两对偏低。保留依据是"去掉每条消息 3–4 次分配"。

## 3. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 4. 下一步

- R897：index log（10.22µs）去 JSON 或批量化的可行性评估；若风险高，转入消费/启动路径优化。

# R454 · 批量写 msg_index/physical_index/index_log

> 日期：2026-12-02  
> 结果：`append_batch` 批量插入 msg/physical 索引并一次 append index_log；60s 发送 218,112，p50 91ms。

---

## 1. 变更

- `register_message` 新增 `record_indexes`；
- 批量路径传 `false`，单条路径 `true`；
- 批量注册后：

```text
msg_index.write 一次插入全部
physical_index.write 一次插入全部
index_log.append_batch 一次写入全部 JSON
```

IndexFile 仍逐条写入。

## 2. 60s

```text
sent=218,112
failed=2,816
received=219,136
p50=91ms
p99=10,766ms
```

## 3. 分段

leader：

| 阶段 | µs | 占比（相对四段和） |
|---|---|---|
| persist | 4,992,645 | 43% |
| register | 5,533,707 | 47% |
| dedup | 705,943 | 6% |
| cq | 976,777 | 8% |

> `apply_micros` 为 49,945,365，明显大于四段之和（12.2M），说明 apply 总时间里还有未计入的等待/其它路径，需下一轮补全。

## 4. 判断

- 索引批量写减少锁次数；
- 60s 吞吐高于上一轮 87k，但环境也更好，不能单独归因；
- apply 统计存在缺口，需定位。

## 5. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 6. 边界

- IndexFile 未批量；
- 统计口径不一致；
- 单次 60s，环境波动。

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```

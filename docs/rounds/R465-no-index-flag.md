# R465 · `--no-index-file` 开关与首测

> 日期：2026-12-02  
> 结果：新增 `--no-index-file`；60s 发送 132,608，p50 106ms；但 `index_us` 仍为 25M，因为该段还包含内存索引与 index_log，未能隔离 IndexFile。

---

## 1. 变更

- `BrokerStore::open_sharded_with_group_segment_opts(..., index_enabled)`；
- 原构造器保持默认开启；
- `mq-broker` 新增 `--no-index-file`。

## 2. 60s（关闭 IndexFile）

```text
sent=132,608
failed=1,536
received=133,120
p50=106ms
p99=1,098ms
```

leader/其他：

| broker | persist | register | index | dedup | cq |
|---|---|---|---|---|---|
| broker-1 | 3.28M | 11.8M | 25.5M | 0.52M | 0.67M |
| broker-2 | 5.96M | 5.02M | 1.11M | 0.48M | 0.66M |
| broker-3 | 5.36M | 14.2M | 20.9M | 0.54M | 0.60M |

## 3. 判断

- 关闭 IndexFile 后 `index_us` 仍高，说明 `index_us` 还包含：
  - `msg_index`/`physical_index` 批量插入；
  - `index_log.append_batch` 的 JSON 编码与写盘；
- 因此本轮不能证明 IndexFile 是瓶颈；
- 期间 leader 从 broker-1 切到 broker-3（`leader:null`/`leader:1` 可见），结果受选主影响。

## 4. 后续

- 把 `index_us` 再拆成 `index_file_us` 与 `index_maps_us`；
- 关闭 IndexFile 时同时跳过 `index_log` 做干净 A/B；
- 稳定选主后复测。

## 5. 质量门禁

```text
workspace: 135 项通过
```

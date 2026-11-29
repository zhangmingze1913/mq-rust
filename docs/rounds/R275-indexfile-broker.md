# R275 · IndexFile 接入 Broker 与查询

> 日期：2026-11-29  
> 结果：BrokerStore 写入 IndexFile，支持按 Key/时间查询；新增 `/index/query`；重启后可查。

---

## 1. 实现

- `BrokerStore` 增加：
  - `index_file: Option<Mutex<IndexFile>>`，路径 `store/indexfile`；
  - `physical_index: HashMap<physical_offset, (topic, queue, offset)>`；
- `register_message` 写入：
  - `topic#UNIQ_KEY`（msg_id）；
  - `topic#KEYS` 中的每个 key（空格分隔）；
  - 跳过 `%RETRY%`/`%DLQ%` 等系统 Topic；
- 查询：
  - `query_by_key(topic, key, max)`；
  - `query_by_time(from, to, max)`；
  - 通过 physical index 还原消息，并按 KEYS/UNIQ_KEY 精确校验；
- 重启：从 CommitLog 重建 physical index，IndexFile 持久化；
- Admin：
  - `GET /index/query?topic=&key=&limit=`；
  - `GET /index/query?from=&to=&limit=`。

## 2. 容量

- 生产默认 5,000,000 slots / 20,000,000 entries（420,000,040B）；
- `cfg(test)` 使用 4,096 slots / 65,536 entries，避免测试创建 400MB 文件。

## 3. 测试

新增 `index_file_supports_key_and_time_queries_across_reopen`：

```text
写入 KEY-1（KEYS=K1 K2）、KEY-2（KEYS=K2）
重启后：
  query_by_key(K1) -> 仅 KEY-1
  query_by_time(1000..1500) -> KEY-1
```

```text
workspace: 97 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 哈希仍为 CRC32C，结构兼容但文件级不与 RocketMQ `UtilAll.hash` 互操作；
- 尚未实现 Java `QUERY_MESSAGE` 请求码的完整返回体，当前为 Admin HTTP；
- 尚未 mmap，R3 完成。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（97 项）
```

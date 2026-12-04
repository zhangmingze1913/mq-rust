# MQ-rust 存储层审计（Store：CommitLog / ConsumeQueue / IndexFile / Broker 写入与保留）

> 审计日期：2026-12-04  
> 被审代码基线：`F:\DSH-code\mq-rust` @ `b1427ce`（2026-12-04 04:02 +0800，`docs: mark p1 as environment bound`）  
> 对标基准：apache/rocketmq `develop`（5.x）`store` 模块 + 4.9.8 行为；上游源码已逐一核对（见 §6）  
> 审计方式：**只读代码静态审计**。本机 `cargo` 不在 PATH（`cargo` 命令不存在），因此**未执行任何测试**；文中所有结论均给出本地代码位置或函数名，文档（`docs/`）仅作对照，冲突时以代码为准。  
> 审计范围：`crates/mq-store/src/lib.rs`、`crates/mq-store/src/index.rs`、`crates/mq-broker/src/store.rs`、`crates/mq-broker/src/main.rs`（store 相关参数），必要时引用 `crates/mq-protocol/src/message.rs`、`crates/mq-broker/src/server.rs`、`crates/mq-broker/src/admin.rs` 作为消费侧证据。

---

## 0. 结论摘要（TL;DR）

**一句话结论：mq-rust 的存储层在“位宽 / 条目尺寸 / Index 文件总长度 / 默认段容量”这些数字上已经贴近 RocketMQ，但在“文件语义、写入时序、恢复模型”上是另一套实现；当前状态是“参数级近似 + 行为级自研”，不是“文件结构兼容”。**

| 维度 | 结论 | 关键依据 |
|---|---|---|
| CommitLog 文件结构兼容 | ❌ **否** | 记录外层多 12B `MQR1` 头（`lib.rs:17-19,249-260`），RocketMQ 记录以 `TOTALSIZE` 开头、无外层头；文件不预分配、无 `BLANK_MAGIC_CODE` 尾部填充（`lib.rs:272-296`） |
| ConsumeQueue 文件结构兼容 | ⚠️ **条目兼容，命名不兼容** | 20B 条目与 300k 条/段一致（`lib.rs:733-752`）；但文件名是 `index*300000`（entry 序号）而非 RocketMQ 的**字节偏移**（`lib.rs:754-761`） |
| IndexFile 文件结构兼容 | ⚠️ **尺寸兼容，字段语义不兼容** | 40B+5,000,000×4+20,000,000×20=420,000,040B 一致（`index.rs:47-49`）；但 header 第 5 字段写的是“槽容量”而非 `hashSlotCount`，`indexCount` 从 0 起（上游从 1 起）、`timeDiff` 存毫秒（上游存秒），见 §2 |
| 刷盘行为 | ⚠️ **近似但无组提交** | 仅 `sync_flush: bool`（`store.rs:1846-1852`）；async=后台每 1000ms 全量 fsync（`main.rs:416-425`），上游 500ms+leastPages=4；sync=每次写后 fsync，无 `GroupCommitService`、无 `FLUSH_DISK_TIMEOUT` 返回码 |
| Reput / CQ 可见性 | ❌ **无此机制** | CQ 与 Index 都在写路径同步写（`store.rs:1504-1506,1476-1500`），无 dispatch 线程、无可见性延迟、无 dispatch lag 指标 |
| 保留/删除 | ⚠️ **语义不同，默认关闭** | 默认 `--retain-*` 全 0 = 永不删除（`main.rs:66-73,438-453`）；无 `deleteWhen=04`、无 `fileReservedTime=72h`、无磁盘水位保护 |
| 崩溃恢复 | ❌ **无 checkpoint/abort** | 每次启动全量 `scan()` 回放进内存（`store.rs:651-667,812-824`），无 `checkpoint`/`abort` 文件，无“从末段向前回退”的 normal recovery |
| 消息查询 | ⚠️ **部分缺失 + 时间查询退化** | 无 `VIEW_MESSAGE_BY_ID(33)`、无 `SEARCH_OFFSET_BY_TIMESTAMP(32)`；Remoting `QUERY_MESSAGE` 的时间区间退化为“队头扫描 ≤1024 条”（`server.rs:918-969`） |

---

## 1. 事实基线（本次逐条核对过的关键事实）

### 1.1 CommitLog

| 事实 | 本地证据 |
|---|---|
| 记录 = `magic(4, "MQR1") + payload_len(4) + crc32c(4) + payload`，`RECORD_HEADER_LEN=12`，单条上限 64MB | `crates/mq-store/src/lib.rs:17-19`、`249-260` |
| payload 是 RocketMQ 4.9.x 风格整消息（TOTALSIZE/MAGIC/BODYCRC/QUEUEID/FLAG/QUEUEOFFSET/PHYSICALOFFSET/SYSFLAG/BORNTIMESTAMP/BORNHOST/STORETIMESTAMP/STOREHOST/RECONSUMETIMES/PreparedTransactionOffset/BODYLEN/BODY/TOPICLEN/TOPIC/PROPERTIESLEN/PROPERTIES） | `crates/mq-protocol/src/message.rs:120-171` |
| 默认段 1GB（`DEFAULT_COMMITLOG_SEGMENT_BYTES`），但段文件**不预分配**：新建空文件后按实际写入增长，`len + record_len > segment_bytes` 才轮转 | `lib.rs:53`、`272-296` |
| 目录布局：首段 `<dir>/00000000000000000000`，轮转段 `<dir>/{:020 base}`；旧 `<base>`/`<base>.N` 自动迁移 | `lib.rs:68-83`、`86-108`、`135-147` |
| 写：Windows 走 `seek_write`，其它平台 `seek + write_all`（positioned IO，**不是** mmap 写）；写后把该段 `map` 置 `None` | `lib.rs:217-236`、`263` |
| 读：按需 `Mmap` 映射后切片读，校验 magic/len/crc32c；映射长度不够时重建映射 | `lib.rs:576-630` |
| 恢复：逐段顺序扫描，遇非法 magic/长度/CRC/不完整记录即 `set_len(pos)` 截断并删除后续段 | `lib.rs:661-730` |
| 段级回收：`trim_prefix(cutoff)` 可整段删除；cutoff 落在段内时**把尾段内容拷到临时文件再 rename**，并把后续段重命名为新 base，同时把新 base 写入 `<first>.meta` | `lib.rs:362-473`、`352-358` |
| 组提交线程（可选）：`run_commit_writer` 把最多 64 个 job / `MQ_COMMIT_COALESCE_MAX`（默认 4096）条合并成一次 `append_batch` | `crates/mq-broker/src/store.rs:303-376`、`378-392` |
| **trim 之后首段文件名恒为 `00000000000000000000`**，其真实 base 不等于文件名（RocketMQ 恒等），因此必须依赖 `.meta` | `lib.rs:421-443`（`target = self.path`）、`352-358` |

### 1.2 ConsumeQueue

| 事实 | 本地证据 |
|---|---|
| 条目 20B：`commitlog_offset i64 / msg_size i32 / tag_hash i64`，大端 | `lib.rs:733-740`、`884-888` |
| 段容量 300,000 条（可配），即 6,000,000B = 5.72MiB（与 RocketMQ 默认一致） | `lib.rs:752`、`crates/mq-broker/src/main.rs:131-132`、`store.rs:724` |
| **段文件名 = `index * segment_entries`（entry 序号）**：`0, 300000, 600000…`；RocketMQ 为字节偏移 `0, 6000000, 12000000…` | `lib.rs:754-761` |
| 目录：`<root>/cq/<topic>/<queueId>/<20位>`（RocketMQ 为 `<root>/consumequeue/...`） | `store.rs:1793-1802` |
| 写：`seek(End(0)) + write_all`，写后 `maps[segment]=None`（mmap 写已在 R361 回退） | `lib.rs:868-925`、`docs/rounds/R361-cq-mmap-revert.md:41-44` |
| 读：若该段有有效映射则用 `Mmap`，否则 positioned read | `lib.rs:1030-1084` |
| `tag_hash` 在 broker 的所有写入点恒为 0 | `store.rs:1906-1910`、`1981-1989`、`1255-1259` |
| 非对齐 `drop_prefix` 会 `read(count, MAX)` 读全部剩余条目 → `truncate()` → 逐条重写（O(N)） | `lib.rs:957-994` |
| 对齐 `drop_prefix` 删除前 N 段并把后续段**改名为更小的序号**（首段恒为 0） | `lib.rs:972-992` |
| CQ 从不显式 fsync：`BrokerStore::sync()` 只覆盖 commitlog/half/retry/delay，`ConsumeQueue::sync()` 无调用点 | `store.rs:2270-2292`、`lib.rs:927-932` |

### 1.3 IndexFile

| 事实 | 本地证据 |
|---|---|
| Header 40B：begin/end timestamp(8+8)、begin/end phyOffset(8+8)、第 5 字段 u32、indexCount u32 | `crates/mq-store/src/index.rs:31-49`、`319-347` |
| 默认 5,000,000 slot × 4B + 20,000,000 entry × 20B，文件 = 420,000,040B；打开时 `set_len(total)` **预分配** | `index.rs:47-49`、`87-96`、`449-452` |
| hash = Java `String.hashCode`（31 进制 UTF-16），slot = `unsigned_abs(hash) % slot_count` | `index.rs:38-46` |
| 写入：头插链表；`entry.phyOffset`、`timeDiff`（毫秒）、`next`；slot 存 `index_count + 1` | `index.rs:187-212` |
| 打开校验：header 第 5 字段 != 配置 slot 数 → 报错 `index slot capacity mismatch` | `index.rs:107-114` |
| 按 key 查：走 slot 链，`stored_hash == hash` 即命中（不校验时间窗） | `index.rs:228-258` |
| 按时间查：对 entry 数组做时间戳二分 + 去重（假设 entry 按 store time 单调） | `index.rs:260-301` |
| Broker 只在 `root/indexfile` 开**一个**文件，无轮转 | `store.rs:710-718` |
| 写路径同步 `put_many`；`IndexFile::sync()`（`index.rs:313-316`）**生产代码无调用点**（仅单测 `index.rs:381`） | `store.rs:1476-1500` |
| 索引 key = `KEYS` 按空白切分 + `msg_id`（UNIQ_KEY）；**无 TAGS 索引** | `store.rs:2849-2858` |

### 1.4 Broker 写入 / 保留 / 恢复

| 事实 | 本地证据 |
|---|---|
| `append_batch` 五阶段：persist → register → dedup → index(msg_index/physical_index/index_log/IndexFile) → cq，阶段耗时进 `apply_phase_stats` | `store.rs:1307-1509` |
| 单条 `append` 在 sync 模式下“写后即 fsync 再返回” | `store.rs:1511-1569`、`1536-1557` |
| 启动：逐 shard `log.scan()` 全量读出 → `append_internal(msg,false)` 全量重建内存队列、msg_index、physical_index；随后 `compact_metadata()` 重写 index/offsets 日志、`repair_cq()` | `store.rs:651-667`、`760-774`、`812-824`、`827` |
| `repair_cq`：条数不一致就 `truncate()` + 用**内存里的 message** 全量重写 CQ（offset 取 `msg.physical_offset`，tag 0） | `store.rs:1212-1265` |
| `retain(max_messages, max_bytes, max_age_ms)`：drain 内存队列 → `base_offset += drop` → 先尝试按段删 CQ（失败则 `repair_cq` 全量重写）→ 写 `retention.json` → `trim_commitlogs()` | `store.rs:955-1016`、`1018-1046`、`1121-1152` |
| `retention.json` 存每队列 `(topic, queueId, base_offset)`，重启时 `load_retention` 用它前移 `queue_offset` | `store.rs:1048-1115` |
| 进程默认参数：`--flush-interval-ms 1000`、`--metadata-compact-ms 60000`、`--retain-*=0`、`--retain-interval-ms 60000`、`--flush-disk-type async`、`--commitlog-shards 1`、`--commitlog-segment-bytes 1073741824`、`--cq-segment-entries 300000`、`--group-commit` 默认 false | `main.rs:62-73`、`119-134` |
| 后台任务：flush 每 1000ms 调 `store.sync()`；metadata compact 每 60s 全量重写 index/offsets 日志；retention 仅在三个参数任一 >0 时启动 | `main.rs:416-453` |
| 拉取：优先 `read_from_cq`（每次**重新 open** CQ 并 mmap），失败回落到内存队列 | `store.rs:2428-2512` |
| 批量发送 `SEND_BATCH_MESSAGE` 实际是**逐条** `store.append` | `server.rs:824-897` |

---

## 2. 能力矩阵

> 判定口径：**一致**=字段/默认值/时序都对得上；**近似**=能得到相同语义但实现或默认值不同；**差异**=语义或格式不同、不可互换；**缺失**=没有该能力。  
> 证据列中的路径均相对仓库根。

### 2.1 CommitLog

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 段文件大小 | `mappedFileSizeCommitLog=1GB`，`MappedFile` 定长预映射（写完/未写完都占 1GB） | 上限 1GB（默认），文件按实际写入增长，不预分配、不写 mmap | 差异 | `crates/mq-store/src/lib.rs:53,272-296`；`crates/mq-broker/src/main.rs:129-130` |
| 文件命名 | 20 位、值=文件起始物理偏移（`0,1073741824,…`） | 首段 `…0000`，轮转段 `{:020}(实际累计长度)`；**trim 后首段固定 `…0000`**，真实 base 在 `.meta` | 近似 | `lib.rs:68-83,135-147,352-358,421-443` |
| 记录格式 | `TOTALSIZE(4)+MAGIC(4)+BODYCRC(4)+QUEUEID(4)+FLAG(4)+QUEUEOFFSET(8)+PHYSICALOFFSET(8)+SYSFLAG(4)+…+PROPERTIES`，**无外层头** | 外层 `MQR1+len+crc32c`(12B) 再包一层同构消息体 | 差异 | `lib.rs:17-19,249-260`；`crates/mq-protocol/src/message.rs:120-171` |
| 文件尾部填充 | 末尾不足一条时写 `TOTALSIZE=maxBlank + BLANK_MAGIC_CODE`（8B），恢复时据此换段 | 无填充；段内剩余空间直接丢弃，靠“下一条放不下就新建段” | 差异 | `lib.rs:272-296`（无 BLANK）；对照上游 `CommitLog.DefaultAppendMessageCallback#doAppend` |
| CRC | BODYCRC 覆盖 body | body 用 crc32fast 计算并写入 BODYCRC，另加外层 crc32c(payload) | 近似（多一层） | `message.rs:124,149`；`lib.rs:259` |
| 单条大小上限 | `maxMessageSize=4MB` | store 层 64MB（`MAX_RECORD_LEN`），无 4MB 校验 | 差异 | `lib.rs:19` |
| 写路径 | mmap 写（`MappedByteBuffer.appendMessage`），可选 `writeWithoutMmap` | positioned IO（`seek_write`/`seek+write_all`） | 差异（行为近似） | `lib.rs:217-236` |
| 读路径 | mmap `selectMappedBuffer` 零拷贝返回 | `Mmap` 映射后 `to_vec()` 拷贝返回 | 近似 | `lib.rs:576-630` |
| 并发写 | 单 `PutMessageLock` + 组提交 flush 服务 | 默认多 shard `Mutex<CommitLog>`；可选单写线程 + 批量合并 | 近似 | `store.rs:303-376,654-667`；`main.rs:127-134` |
| 批量消息落盘 | 一次 `SEND_BATCH` 编码成**一条** CommitLog 记录（含 messageNum） | 服务端循环单条 append；`append_batch` 仅 Raft apply 使用 | 差异 | `server.rs:824-897`；`store.rs:1307-1336` |
| 段内精确回收 | 不支持（只按文件年龄整文件删） | `trim_prefix` 支持段内 copy+rename 重写 | 差异（超集） | `lib.rs:374-416` |
| 恢复 | `abort` 文件判断异常启动；normal recovery 从最后一个文件向前回退（最多 `commitLogRecoverMaxNum=10` 个文件），不全量扫 | 每次都从第 0 段全量扫 + 全量 decode 回放 | 差异 | `lib.rs:661-730`；`store.rs:651-667,812-824` |

### 2.2 ConsumeQueue

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 条目格式 | 20B：phyOffset(8)+size(4)+tagsCode(8) | 20B 同布局 | 一致 | `lib.rs:733-740,884-888` |
| 段容量 | `mappedFileSizeConsumeQueue=300000*20=6,000,000B` | 300,000 条/段（可配 `--cq-segment-entries`） | 一致（默认） | `lib.rs:752`；`main.rs:131-132` |
| 文件命名 | 20 位、值=段起始**字节偏移**（`0,6000000,…`） | 20 位、值=段起始**entry 序号**（`0,300000,…`） | 差异 | `lib.rs:754-761` |
| 目录名 | `consumequeue/<topic>/<queueId>` | `cq/<topic>/<queueId>` | 近似 | `store.rs:1793-1802` |
| 段内空白/最小有效位点 | `fillPreBlank` + `minLogicOffset` + `correctMinOffset` | 无 preblank；无 minLogicOffset，删除即改文件名 | 差异 | `lib.rs:957-994` |
| tagsCode | 写 `tagsString2tagsCode`（供 broker 侧 tag 预过滤；可扩 ConsumeQueueExt 位图） | 恒 0；tag/SQL92 过滤在解码消息后做 | 差异 | `store.rs:1906-1910,1981-1989`；`server.rs:1036-1048` |
| 构建时机 | reput 异步（ReputMessageService），有可见性延迟 | 写路径同步 append（producer ACK 前完成） | 差异 | `store.rs:1504-1506,1900-1953` |
| 写方式 | mmap 写（或 FileChannel） | `write_all` + 失效映射 | 差异 | `lib.rs:868-925` |
| 恢复 | 扫描条目、`truncateDirtyLogicFiles`、`correctMinOffset` | 无条目级恢复；只比条数，不一致整体重写 | 差异 | `store.rs:1212-1265` |
| 删除 | `minLogicOffset` 前移 + 按 offset 删文件，不重写有效数据 | 对齐删段（并改名）；非对齐整段重写 | 差异 | `lib.rs:957-994`；`store.rs:1018-1046` |
| 读 | `getIndexBuffer` → mmap 切片，按 20B 解析 | mmap（有映射时）或 positioned read | 近似 | `lib.rs:1030-1084` |
| 与 CommitLog 的一致性 | CQ 可重建，允许暂时落后 CommitLog | CQ 由内存队列驱动，`repair_cq` 全量对齐 | 近似 | `store.rs:1212-1265` |

### 2.3 IndexFile

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 文件总长 | `40 + 5,000,000*4 + 20,000,000*20 = 420,000,040` | 同 | 一致 | `index.rs:47-49,449-452` |
| Header 40B 字段顺序 | beginTs/endTs/beginPhy/endPhy/hashSlotCount/indexCount | 同顺序、同宽度 | 一致（字节布局） | `index.rs:31-49,319-347` |
| Header 第 5 字段语义 | `hashSlotCount`（**已用槽数**） | 写 slot **容量** 5,000,000，且 open 时强校验 | 差异 | `index.rs:107-114,214-226` |
| indexCount 起始 | `1`（0 表示空槽；首 entry 位置不用） | `0` 起；slot 存 `position+1` | 差异 | `index.rs:187-212,228-258` |
| 条目 timeDiff 单位 | **秒**（`(storeTs-beginTs)/1000`） | **毫秒** | 差异 | `index.rs:202,251,310` |
| keyHash / slot | `String.hashCode` + `abs % hashSlotNum` | 同（`unsigned_abs`） | 一致 | `index.rs:38-46` |
| 写入方式 | 头插链表（slot→nextIndex→…） | 同结构 | 一致（结构）/差异（基准值） | `index.rs:195-208` |
| 文件轮转 | 写满新建（文件名=时间戳），按 `endPhyOffset` 删过期文件 | 单文件 `root/indexfile`，满 20M 后 `put` 返回 Err | 差异 | `store.rs:710-718`；`index.rs:187-190` |
| 写入时机 | dispatch 异步构建 + 定期 flush | 写路径同步 `put_many`；`IndexFile::sync()` 生产代码无调用点 | 差异 | `store.rs:1476-1500`；`index.rs:313-316` |
| 索引内容 | UNIQ_KEY、每个 KEY、以及 TAGS（`topic#TA#tag`） | UNIQ_KEY + KEYS | 近似 | `store.rs:2849-2858` |
| 按 key 查询 | `selectPhyOffset`（带 begin/end 时间窗，多文件倒序） | 链遍历（无时间窗）+ 属性复核 | 近似 | `index.rs:228-258`；`store.rs:1737-1757` |
| 按时间查询 | 多文件 `isTimeMatched` + 逐条时间过滤 | 单文件二分 + 去重（假设时间单调） | 近似 | `index.rs:260-301` |

### 2.4 生命周期 / 恢复 / 查询 / 观测

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 保留策略 | `deleteWhen=04`（每日 4 点）+ `fileReservedTime=72h`，按**文件年龄**删 | `retain(条数/字节/TTL)`，默认三参 0 = 永不删除；周期 60s | 差异 | `main.rs:66-73,438-453`；`store.rs:955-1016` |
| 磁盘满保护 | `diskMaxUsedSpaceRatio=75`、`diskSpaceCleanForciblyRatio=85` 强制清理 | 无（仅 IO 错误透传） | 缺失 | 全仓库无磁盘水位/可用空间判定（`grep` `diskMaxUsed`/`disk_space`/`available_space`/`statvfs` 均无命中） |
| checkpoint 文件 | 记录 commitlog flush / CQ flush / index flush / 主从位点 | 无 | 缺失 | 全仓库无 `checkpoint`（唯一命中是 `server.rs:412 writer.abort()`，无关） |
| abort 文件 | 启动创建、正常退出删除；存在即异常恢复 | 无 | 缺失 | 同上 |
| 正常/异常恢复区分 | 有 | 无（每次都全量扫 + 全量回放内存） | 缺失 | `lib.rs:661-730`；`store.rs:651-667,812-824` |
| 内存占用模型 | 只保留 offset map 与位点，消息体在 PageCache | **每条消息常驻内存**（`Vec<StoredMessage>` 含 body） | 差异 | `store.rs:41-50,812-824,1191-1210` |
| 消费位点存储 | `config/consumerOffset.json` + 定时持久化 | `offsets` CommitLog（JSON 记录）+ 启动重放；每 60s 全量 compact | 近似 | `store.rs:678-679,760-773,1267-1300` |
| 物理偏移语义 | 由文件位置决定，永不重写 | 由记录起址决定；trim 后靠 `.meta` base 保持全局偏移 | 近似 | `lib.rs:352-358,412-413` |
| `VIEW_MESSAGE_BY_ID(33)` | 有 | **无**（未定义该 code，落到 `REQUEST_CODE_NOT_SUPPORTED=3`） | 缺失 | `crates/mq-protocol/src/lib.rs:339-367`；`server.rs:1783-1786` |
| `SEARCH_OFFSET_BY_TIMESTAMP(32)` | 有（CQ 二分） | 常量已定义但**无 handler** | 缺失 | `crates/mq-protocol/src/lib.rs:350`；`server.rs:1783-1786` |
| `QUERY_MESSAGE(12)` 按 key | IndexFile → CommitLog | IndexFile → `physical_index` → 内存消息；属性复核 | 近似 | `server.rs:918-937`；`store.rs:1737-1757` |
| `QUERY_MESSAGE` 按时间 | CQ `getOffsetInQueueByTime` 二分 | **key 为空时从每队列头部扫 ≤max(≤1024) 条**，再按 store_timestamp 过滤（大队列会漏） | 差异（正确性） | `server.rs:938-969` |
| 拉取（`PULL_MESSAGE`） | CQ 条目 → CommitLog 零拷贝；offset 越界回 `PULL_OFFSET_MOVED` | CQ 条目 → CommitLog 解码拷贝；offset < base 静默夹取，不返回 `PULL_OFFSET_MOVED` | 近似 | `store.rs:2428-2512`；`server.rs:1005-1100` |
| Tag 过滤 | CQ tagsCode 预过滤 + CommitLog 复核 | 仅 CommitLog 解码后过滤（100% 读放大） | 差异 | `server.rs:1036-1048` |
| 存储指标 | append/flush/dispatch/PageCache 指标齐全 | 仅 `mq_broker_store_*`、`commitlog_bytes`、retained_dropped | 缺失 | `crates/mq-broker/src/metrics.rs:13-31,70-105` |
| 多路径 CommitLog | `storePathCommitLog` 逗号分隔 + 只读路径 | 单 root + `commitlog-{shard}`（shard 是“拆分”，不是多盘） | 缺失 | `main.rs:127-130`；`store.rs:661-666` |

---

## 3. 明确差异清单（按影响排序）

| # | 差异 | 影响（兼容性/正确性/性能/运维） | 修复建议 | 工作量 |
|---|---|---|---|---|
| D1 | **CommitLog 记录多一层 12B 头**（`MQR1`），且无 `BLANK_MAGIC` 填充；文件不预分配 | 兼容性：与 RocketMQ 存储目录**完全不可互操作**（Java 侧读 `TOTALSIZE` 会得到 0x4D515231） | 二选一并写进 README：①明确“自研格式，不承诺文件级互操作”；②做 v2 记录格式（去掉外层头、CRC 内嵌、尾部 BLANK、段预分配 1GB）并保留 v1 读取迁移 | L |
| D2 | **无 Reput/异步构建**：CQ 与 IndexFile 在写路径内同步完成，producer ACK 包含 CQ+Index 成本；无可见性延迟 | 性能：写延迟耦合 CQ/Index；架构：无 dispatch lag 可观测，无法限流/降级 | 引入 dispatch 队列（单线程或按 queue 分片），CommitLog 落盘即 ACK，CQ/Index 异步构建 + `reput_from_offset` 指标 | L |
| D3 | **刷盘只有一个布尔**：sync=每条写后 fsync（无组提交）；async=1000ms 全量 fsync（无 leastPages）；CQ/Index 无 fsync；`FLUSH_DISK_TIMEOUT` 从不返回 | 正确性/性能：sync 模式吞吐远低于上游组提交；掉电时 CQ/Index 可能落后（虽可重建）；协议上客户端无法区分刷盘失败 | 实现 `FlushManager`（async 500ms + leastPages 语义，合并 fdatasync）；sync 走组提交队列 + 超时映射 `FLUSH_DISK_TIMEOUT`；把 CQ 纳入 flush | M |
| D4 | **无 checkpoint/abort**，启动全量扫 CommitLog 且每条消息 decode 后常驻内存；`compact_metadata()` 每次启动全量重写 index/offsets 日志 | 可靠性/性能/运维：启动 O(全量字节)，内存 O(全部消息)，大库不可用（1M 条已吃满内存）；无法判断上次是否异常退出 | 增加 `checkpoint`（flush 位点）与 `abort` 文件；normal recovery 只扫末段；内存侧改“只留 offset→physical 摘要”，消息体回读 CommitLog | L |
| D5 | **保留策略默认关闭**（三个 `--retain-*` 默认 0），且按“条数/字节/TTL”而非“文件年龄”；无 `deleteWhen=04`、无磁盘水位保护 | 运维/正确性：默认部署磁盘无限增长；无法按 RocketMQ 运维习惯（72h）治理；磁盘满时无保护性清理 | 默认 `retain-max-age-ms=72h` 等价语义；新增按文件 mtime 的删除器（04:00 触发）；加磁盘使用率阈值与强制清理开关 | M |
| D6 | **查询面缺失/退化**：无 code 33/32；Remoting `QUERY_MESSAGE` 时间区间从队头扫 ≤1024 条；IndexFile 单文件写满后 `put` 失败被忽略（`let _ = index.put_many(...)`） | 正确性/兼容性：`mqadmin queryMsgById`、`getOffsetByTime` 不可用；时间范围查询在大队列上返回不完整；跑满 20M 条后 key 查询静默失效 | 实现 33（`message_by_id`+`offsetMsgId` 解析）与 32（CQ 二分）；时间查询改走 CQ 二分；IndexFile 满时轮转 + 显式告警/切换 | M |
| D7 | **批量路径不回填 physical_offset**：`append_msgs_batch` 在 `encode()` 前未写 `msg.physical_offset`（`store.rs:446-471`），Raft 批处理传入的 `physical_offset=0`（`main.rs:805-806`）→ 盘上 `PHYSICALOFFSET` 字段为 0 | 正确性：重启回放后内存 `physical_offset=0`（`store.rs:812-824,1614-1618`），`physical_index` 全部塌缩到 key 0；`trim_commitlogs` 因 `physical_offset > 0` 判定跳过（`1132-1136`）→ 无法回收；CQ 一旦需要 repair 会写入 offset 0 | 在 `append_msgs_batch` 内按 `log.len() + 累计` 逐条预写 physical_offset；或在 `register_message` 落盘前统一回填并重编码 | S |
| D8 | **tagsCode 恒 0**，无 CQ 级 tag 预过滤，无 ConsumeQueueExt | 性能：所有订阅都要把消息从 CommitLog 读出来解码再过滤（tag 不匹配也付 IO/解码）；无法支持位图/高级过滤 | 按上游 `tagsString2tagsCode` 写入 tagsCode；Broker 拉取先用 tagsCode 过滤；需要时再上 CQ Ext | M |
| D9 | **CQ 删除需要重写/改名**：非对齐 drop 会全量重写；对齐 drop 会把后续段改名（首段恒 0）；RocketMQ 用 `minLogicOffset` 只前移逻辑起点 | 性能/正确性：大队列保留触发时出现 O(N) 停顿；CQ 文件名与绝对起点不再对应，外部工具/诊断无法按名对位 | 引入 `minLogicOffset`（每队列首条有效位点，可持久化在 retention.json）；删除只丢文件不重写不重命名 | M |
| D10 | **拉取路径每次重开 CQ 并 mmap**（`read_from_cq` 内 `ConsumeQueue::open_with_segment`），且 CommitLog 每次 append 后把段映射置 None（读时重建映射） | 性能：每次 pull 至少 open+mmap 一次，热路径系统调用放大；高并发拉取时 mmap/munmap 抖动（R361 已证明 CQ mmap 抖动会击穿 p99） | 拉取复用 `self.cq` 缓存句柄（写路径已经缓存），只读打开用 `MappedFile` 复用 + 引用计数；CommitLog 段保留映射，靠 wrote/flushed 位点区分可读区 | S |
| D11 | **trim 后文件命名不再等于起始偏移**，依赖 `.meta`；崩溃在 rename 序列中间会留下半迁移状态 | 兼容性/可靠性：外部按文件名推断 base 的工具会错；`.meta` 丢失即偏移错乱（运维手册也承认） | 要么保持“文件名=base”不变（删整段不重命名），要么把 `.meta` 做成原子写（tmp+rename）并加校验和/双备份 | S |
| D12 | **精确压缩固定 256MB 段**（`compact_commitlogs_exact` 里 `open_dir(&tmp, 256MB)`），与配置的 1GB 不一致；writer 路径 `rebuild()` 原地 `truncate()` 后追加，崩溃窗口会丢全部消息 | 正确性/运维：压缩后段大小不符合配置；在线压缩崩溃 = 数据全失 | 压缩统一用配置段大小；writer 路径改为“写 tmp 目录 + rename”（非 writer 路径已经这么做了，`store.rs:910-933`） | S/M |
| D13 | **CQ/Index 没有自身校验与条目级恢复**：CQ 条目无 CRC，损坏靠“条数不符 → 全量重写”；IndexFile 无重建路径（损坏 = 手工删文件） | 可靠性：断电后 CQ 可能整体重写（大库长时间不可用）；索引损坏无自动修复 | CQ 恢复按条目扫描（offset>=0 && size>0）截断；IndexFile 增加“从 CommitLog 重建”启动选项 | M |
| D14 | **store 层无 4MB 上限**（64MB），且无 `maxMessageSize` 校验 | 兼容性/稳定性：超大消息可写入并放大 mmap/解码内存 | 在 `SEND`/`append` 入口校验 4MB 并可配 | S |
| D15 | **无多路径 CommitLog**（多盘/只读盘） | 运维/容量：不能按 RocketMQ 的 `storePathCommitLog=a,b,c` 扩展 IO 带宽 | 用 `MultiPath` 抽象包裹现有 `CommitLog`，按磁盘水位轮转写入 | L |

---

## 4. “文档声称 vs 代码实际”偏差

> 原则：`docs/` 里有大量轮次文档（R01–R570），**部分已被后续轮次或回退覆盖**。下表只列与存储层直接相关、且以当前代码为准已不成立的条目。

| # | 文档声称 | 代码实际 | 判定 |
|---|---|---|---|
| 1 | `docs/17-运维手册.md:38`：`--commitlog-segment-bytes` 段大小默认 **256MiB** | 默认 `1073741824`（1GB） | 文档过时（默认值） |
| 2 | `docs/17-运维手册.md:39`：`--cq-segment-entries` 默认 **100000** | 默认 `300000` | 文档过时（默认值） |
| 3 | `docs/17-运维手册.md:54-56`：布局为 `commitlog-0, .1, ... .meta`、`cq/<topic>/<queue>.cq, .cq.1...` | CommitLog 为目录 + `000…`/20 位段；CQ 为 `cq/<topic>/<queue>/000…` | 文档过时（布局） |
| 4 | `docs/17-运维手册.md:93`：“CommitLog 删除整段，最后一段保留”（即不支持段内回收） | `trim_prefix` 已支持段内 copy+rename 精确回收 | 文档过时（能力被低估） |
| 5 | `docs/research/rocketmq-implementation-status.md:37-38`：“CommitLog/CQ 20 位文件名未完成” | 已完成：`open_dir` + `{:020}`（R302/R303） | 文档过时 |
| 6 | `docs/research/rocketmq-implementation-status.md:82`：“IndexFile 哈希为 CRC32C，不与 Java `UtilAll.hash` 互操作” | 已改为 Java `String.hashCode` 等价实现（R313） | 文档过时 |
| 7 | `docs/research/rocketmq-implementation-status.md:40`：“CQ 写 mmap 未完成” | 确实未完成（R360 实现后被 R361 回退，现为 `write_all`） | 一致（但 R360 文档单看会误判） |
| 8 | `docs/rounds/R360-cq-mmap-write.md:4-17`：CQ 已改为 `MmapMut` 写入 | 已回退为 `seek+write_all`，写后 `maps[segment]=None` | 文档与代码冲突（R361 已撤销 R360） |
| 9 | `docs/rounds/R278-layout-defaults.md:15-16`：CommitLog/CQ 文件名仍为 `<base>.N` / `<queueId>.cq` | 已改 20 位 + queue 目录（R296/R302/R303/R304） | 文档过时 |
| 10 | `docs/rounds/R296-cq-20digit.md:37`：“首次启动不会自动把旧 `cq/orders/0.cq` 迁移到新目录” | `ConsumeQueue::open_with_segment` 内已调用 `migrate_legacy_cq` 自动迁移（R304） | 文档过时 |
| 11 | `README.md:704`：“Retention 已有…但丢弃时**全量重写 CQ**；无分段/增量清理” | 已支持“对齐删段”“非对齐重写”（R76/R93/R361 后的现状） | 文档过时（能力被低估） |
| 12 | `docs/12-可观测性与监控图谱.md:81-88`：存在 `mq_store_commitlog_append_tps`、`mq_store_commitlog_flush_latency_seconds`、`mq_store_consumequeue_entries`、`mq_store_page_cache_hit_ratio` | 实际只有 `mq_broker_store_*`、`mq_broker_commitlog_bytes`、`mq_broker_retained_dropped_total`；无 flush/dispatch/PageCache/CQ 指标 | 文档与代码冲突（指标不存在） |
| 13 | `docs/03-功能图谱.md:147`：CQ 要求“**dispatch 落后可观测**” | 无 dispatch 概念、无该指标 | 文档与代码冲突（D2） |
| 14 | `docs/research/rocketmq-alignment-plan.md:72`：“封装 `MappedFile`（1GB CommitLog、CQ 5.72MB、IndexFile 400MB）” | 无 `MappedFile` 抽象：IndexFile 用 `MmapMut` 读写；CommitLog 只读 `Mmap`（写走 pwrite）；CQ 无 mmap 写 | 文档与代码冲突 |
| 15 | `docs/rounds/R42-retention.md:12`：retain 后由 `repair_cq` 重写 CQ | 现在是“先尝试按段删（对齐）/非对齐才重写”，失败才 `repair_cq` | 文档过时（实现更优，但文档会误导性能判断） |
| 16 | `docs/rounds/R276-flush-mode.md:20-21`：`--flush-disk-type sync` 为“每次写入后 `sync_data` 再 ACK” | 与代码一致（`store.rs:1536-1557`），但**未说明没有组提交** | 一致但表述易被误读为上游组提交 |

---

## 5. 建议下一步（按优先级，≤8 条）

| 优先级 | 动作 | 理由 / 验收 |
|---|---|---|
| P0-1 | **先定“存储互操作”边界并落到文档与工具**：README + `docs/` 明确“CommitLog/IndexFile 文件级不互操作”；同时给出目录/文件命名对照表 | 当前文档（R278/R296/R360/status）自相矛盾，外部会误以为可挂载 RocketMQ 数据目录。验收：`docs` 一致性检查 + 一条“反向迁移不可能”的说明 |
| P0-2 | **修 D7（批量 physical_offset 回填）并补回归**：`append_msgs_batch` 写入前逐条设置 physical_offset；启动回放时优先从 CQ 恢复 physical_offset | 当前最严重的**正确性**缺陷（重启后 physical_index 塌缩、commitlog 不可 trim、CQ repair 写 0），且现有测试只覆盖单条 append。验收：`append_batch`→重开→断言 physical offsets 一致，且 `trim_commitlogs` 生效 |
| P0-3 | **checkpoint + abort + 增量恢复**（D4）：落 flush 位点；正常退出删 abort；启动只扫末段，异常才全量扫；内存模型改为“摘要常驻、消息体回读” | 决定大库能否用（当前 O(全量) 启动 + O(全量) 内存）。验收：100 万条重启 < 10s，RSS 不随消息数线性增长 |
| P1-4 | **刷盘子系统对齐**（D3）：`FlushManager`（async 500ms + leastPages）、sync 组提交 + `FLUSH_DISK_TIMEOUT`、CQ 纳入 flush | 影响吞吐与掉电语义，也是客户端错误码兼容的一部分。验收：sync 模式 p99 与 async 比值、kill -9 丢消息边界测试 |
| P1-5 | **查询面补齐**（D6）：code 33/32；`QUERY_MESSAGE` 时间区间走 CQ 二分；IndexFile 满时轮转 + 定期 flush + 显式告警 | 直接决定 `mqadmin`/SDK 的可用性（`queryMsgById`、`getOffsetByTime` 现在返回 3）。验收：Java `mqadmin` 三命令 + 时间范围查询不丢 |
| P1-6 | **保留策略对齐**（D5）+ **CQ minLogicOffset**（D9）：默认 72h 语义、04:00 删除、磁盘水位保护；CQ 删除只前移逻辑起点不重写 | 运维默认可用（现在默认永不删）+ 去掉大队列 O(N) 停顿。验收：写入 30 万条 + 保留 1 万条时 p99 无尖峰；磁盘水位触发清理 |
| P2-7 | **tagCode 落盘 + CQ 级过滤**（D8），并把拉取路径的 CQ 句柄改为复用（D10） | 性价比最高的读路径优化：省掉不匹配消息的 CommitLog 读。验收：tag 订阅场景 IO 量下降、pull p99 不退化 |
| P2-8 | **观测补齐**：dispatch/reput 落后、flush 位点差、CQ 条目数、IndexFile 使用率（20M 容量）、每 shard commitlog 段数/trim 次数 | 当前存储几乎不可观测（只有 `commitlog_bytes`）。验收：Grafana 面板能看出“写阻塞在 Index 还是 CQ 还是磁盘” |

---

## 6. 附：本次核对的 RocketMQ 上游事实（URL）

| 事实 | 来源 |
|---|---|
| `mappedFileSizeCommitLog=1GB`、`mappedFileSizeConsumeQueue=300000*20`、`flushIntervalCommitLog=500`、`flushCommitLogLeastPages=4`、`flushIntervalConsumeQueue=1000`、`deleteWhen="04"`、`fileReservedTime=72`、`diskMaxUsedSpaceRatio=75`、`maxHashSlotNum=5,000,000`、`maxIndexNum=20,000,000`、`maxMessageSize=4MB`、`flushDiskType=ASYNC_FLUSH` | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/config/MessageStoreConfig.java |
| CQ 条目 20B；段 `MappedFileQueue` 按字节偏移命名；`putMessagePositionInfo` 用 `expectLogicOffset = cqOffset*20`；`fillPreBlank`/`minLogicOffset`/`correctMinOffset`；`getOffsetInQueueByTime` 二分 | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/ConsumeQueue.java |
| IndexFile 40B header + 5,000,000×4 + 20,000,000×20；`indexKeyHashMethod = abs(key.hashCode())`；`timeDiff/1000`（秒）；slot 存 `indexCount`（0=invalid） | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/index/IndexFile.java |
| IndexHeader 第 5 字段 `hashSlotCount`、`indexCount` 初值 1 | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/index/IndexHeader.java |
| IndexService：满即新建（名=时间戳）、按 `endPhyOffset` 删过期、索引 UNIQ_KEY+KEYS+TAGS、dispatch 异步构建 | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/index/IndexService.java |
| CommitLog：`BLANK_MAGIC_CODE=-875286124`、尾部 8B 填充、`GroupCommitService`（sync flush 组提交，wait 10ms）、`FlushRealTimeService`（leastPages/thoroughInterval） | https://raw.githubusercontent.com/apache/rocketmq/develop/store/src/main/java/org/apache/rocketmq/store/CommitLog.java |

> 说明：以上仅用于核对“RocketMQ 怎么做”；**MQ-rust 现状一律以本地代码为准**（§1、§2 的证据列）。

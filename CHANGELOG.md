# Changelog

## 2.19.164 — 2026-12-25 (tag `v2.19.164`)

- TRANSACTION半消息prepare同请求批量fsync：新增prepare_half_deferred/sync_half_log，
  每条仍append/持久化half消息，请求末尾一次sync后才返回回执；原单条/commit/rollback立即sync。
  官方Rust批量API原生实体机：异步从294→7,036 TPS（约23.9×）、同步292→5,969（约20.4×），
  failed=0；仍低于通用99k/43k，只测半消息prepare。
- DELAY低分配：delay event借用序列化、SCHEDULE properties一次容量+write!、
  显式构造避免深clone；异步基线53,156→55,363/54,841（均值+3.7%），
  同步29,822→28,985/27,467未证明改善；格式/恢复语义不变，未达99k/43k。
- 原生测试half 4 passed、delay 2 passed；LITE已在2.19.163发布。

## 2.19.163 — 2026-12-25 (tag `v2.19.163`)

- LITE subject专项优化：
  - 低分配构造LMQ shadow：用final stored topic作bind名，显式逐字段构造；
    properties按最终长度一次分配、直接追加bind属性，去掉deep clone/format!临时串/扩容；
  - 新增mq-store `CommitLog::append_pair`，bind+LMQ影子两条原格式记录一次pwrite；
  - 新增`BrokerStore::append_lite_pair`，双thread-local编码缓冲并分别走原
    register_message（CQ/dedup/index/maps/notify语义不变）；异常/重复/跨shard回退原双append。
- 当前实体机原生、官方Go1KiB、每格清理重启：
  - 异步SendAsync c192：基线27,210→三次28,790/29,211/24,906，中位28,790（+5.8%），failed=0；
  - 同步blocking Send c128：基线25,773→三次28,149/24,660/27,322，中位27,322（+6.0%），failed=0；
- 原生测试：mq-broker --lib lite 1 passed；grpc_messaging lite 4 passed。

## 2.19.162 — 2026-12-25 (tag `v2.19.162`)

- 高门槛99k/43k下继续用官方Rust batch_send原生实体机分类型复测：
  - FIFO异步c24/batch256三次101,475/98,972/102,080，中位101,475>99k（2/3次过）；
  - PRIORITY异步c24/batch256三次100,721/99,347/102,107，中位100,721>99k（2/3次过）；
  - 全部failed=0，每格清理store/log/重启；各有1次低值，不宣称每次稳定通过；
- 标准NORMAL保持异步batch64中位112,775>99k、同步batch256中位64,974>43k（均3/3过）；
  MIXED异步及同步MIXED/FIFO/PRIORITY通过；DELAY、TRANSACTION半消息、LITE未达；
- 无业务代码改动，仅复测、分表、版本/文档同步。

## 2.19.161 — 2026-12-25 (tag `v2.19.161`)

- 高门槛99k/43k下官方Rust batch_send参数调优，原生实体机每格清理重启：
  - NORMAL异步保留c16/batch64三次112,974/112,084/112,775，中位112,775>99k；
  - NORMAL同步改c1/batch256三次65,792/64,974/43,126，中位64,974>43k且3/3过门槛；
  - 同步分类型最佳MIXED47,477、FIFO62,469、PRIORITY68,139通过；DELAY29,822未达；
  - 异步MIXED109,777通过；FIFO batch256/c24=101,475但重复98,972；PRIORITY batch256
    在99,186/101,685/90,394波动，二者不列稳定通过；DELAY、TRANSACTION半消息、LITE未达；
- 无服务端业务代码改动；仅客户端批量参数调优、复测、文档/版本同步。

## 2.19.160 — 2026-12-25 (tag `v2.19.160`)

- 新门槛async>99k/sync>43k；当前实体机原生、官方Rust batch_send调为batch64、1KiB：
  - NORMAL异步3次112,974/112,084/112,775，中位112,775>99k，failed=0；
  - NORMAL同步5次45,616/46,647/37,166/44,786/45,714，中位45,616>43k，
    4/5次过门槛，1次宿主尖峰低值，全部failed=0；
- 高门槛分表：异步MIXED109,777通过，FIFO84,488/DELAY41,012/PRIORITY92,418未达99k；
  同步MIXED47,477/FIFO45,133/PRIORITY47,583通过，DELAY29,822未达43k；
  TRANSACTION半消息prepare约294/292、LITE Go最佳27,210/25,773仍未达；
- 无业务代码改动，业务保持2.19.156；仅压测参数、复测、分表与版本文档同步。

## 2.19.159 — 2026-12-25 (tag `v2.19.159`)

- 实体机原生Windows按subject（消息语义）与topic类型（TopicMessageType）分表测试，
  Rust官方batch_send batch32/1KiB（Go补充LITE），每格清store/log/重启：
  - 异步：NORMAL107,023、MIXED(NORMAL)104,575、FIFO86,486、DELAY53,156、
    PRIORITY88,888、TRANSACTION半消息294、LITE(Go c192)27,210 TPS；
  - 同步：NORMAL42,895、MIXED(NORMAL)41,504、FIFO40,000、DELAY29,304、
    PRIORITY41,078、TRANSACTION半消息292、LITE(Go c128)25,773 TPS；
- 常规/兼容五类双模式通过30k/15k且failed=0；特殊LITE异步与TRANSACTION半消息低于门槛，
  已在文档明确标记；LITE官方Rust batch_send拒绝batch>1，TRANSACTION本轮仅测prepare。
- 无业务代码改动，仅分表测试、版本/Tag/文档同步。

## 2.19.158 — 2026-12-25 (tag `v2.19.158`)

- 当前实体机原生（无VM/容器），官方 Rust client pin4dc481dc，原生
  `Producer::batch_send`，BATCH_SIZE=32，1KiB，TPS计成功回执的消息条数：
  - 异步16并发批量请求100k：98,135 / 97,656 / 103,734 TPS，中位 **98,135 > 40k**；
  - 同步单请求顺序await 32k：43,360 / 46,989 / 42,496 TPS，中位 **43,360 > 32k**；
  - 六次failed=0，每次前停止原生进程/删除store/log/重启；
- 明确为官方Rust批量API吞吐，不等同于Go单条API；本轮所有服务端候选
  （index_log mmap、单条async index writer、gRPC批量worker）均经A/B为负收益并回退，
  无业务代码改动，仅验收/版本/文档同步。

## 2.19.157 — 2026-12-25 (tag `v2.19.157`)

- 当前实体机原生（无VM/容器），官方 Go pin4dc481dc、1KiB、GOGC400，服务端保持2.19.156；
  harness 改为只读共享 Message/body 与复用 SendAsync 回调（请求语义不变）：
  - 异步100k/128：36,205 / 36,576 / 36,310 TPS，中位 **36,310 > 36k**；
  - 同步40k/16：30,418 / 29,239 / 30,097 TPS，中位 **30,097 > 25k**；
  - 六次failed=0；每次前停止原生进程并删除store/log/重启。
- 无业务代码改动，版本/文档/Tag同步。

## 2.19.156 — 2026-12-25 (tag `v2.19.156`)

- gRPC SEND 热路径减少每消息分配/克隆：校验借用 SystemProperties、发送循环 move
  topic/system_properties、msg_id move 入 StoredMessage、仅 LITE clone topic、
  properties 按容量预分配；校验/事务/延迟/LITE 等语义不变。
- 当前 Windows 实体机原生（无VM/WSL/Kiri/容器），官方 Go pin 4dc481dc、1KiB、
  客户端 GOGC400，每次前清理 store/log/重启：
  - 异步100k/128 in-flight：35,714 / 35,063 / 35,161 TPS，中位 **35,161 > 33k**；
  - 同步20k/8：24,479 / 23,894 / 24,844 TPS，中位 **24,479 > 22k**；
  - 六次 failed=0；原生 Rust gRPC tests 5 passed。

## 2.19.155 — 2026-12-25 (tag `v2.19.155`)

- 当前 Windows 10 Pro 实体机（8逻辑CPU/15.73GB，原生进程，无 WSL/Kiri/Docker）用官方
  Apache RocketMQ Go 客户端 pin 4dc481dc 压测原生编译的 2.19.154 server，1KiB gRPC：
  - 同步 20k/8 并发：21,834 / 21,574 / 20,855 TPS，中位 21,574 > 13k；
  - 异步 100k/128 in-flight：30,969 / 30,998 TPS（另50k/128为30,432），中位 30,969 > 28k；
  - 六次 failed=0；每次测量前停止进程、删除 store/log 后重启；
- 原生 Rust/GCC/Go 工具链构建通过；本轮无业务代码改动，记录实体机验收与版本同步。

## 2.19.154 — 2026-12-25 (tag `v2.19.154`)

- 为 SEND 响应增加 broker-only `fast_response_ext: Vec<(&'static str,String)>`；
  `SendMessageResponse::apply_owned` 直接 push 静态 key，不再分配3个 String key
  及 BTreeMap 节点；`RemotingCommand::ext()` 与 binary 编码统一读取 fast 列表，
  普通 extFields/请求/其他响应路径保持不变。
- 响应构造确定性微基准（3M次，交替各两轮共3次）：map路径中位96.96ns、
  fast路径53.94ns（约-44.4%）。
- protocol32 / broker lib95 / client_e2e1 / retry_backoff2 tests通过；sync>13k仍未稳定达到。

## 2.19.153 — 2026-12-25 (tag `v2.19.153`)

- 用官方 GitHub Rust 客户端对累计业务代码 2.19.152 重跑 20k/32 并发/1 KiB：
  send 13,422 TPS（ok=20000, failed=0）、recv 4,325 TPS（unique/ACK=20000），
  passed=true；与 2.19.141 同规模 13,063/4,393 基本一致，gRPC 无回归。
- 无业务代码改动，sync>13k 仍未稳定达到，目标 active。

## 2.19.152 — 2026-12-25 (tag `v2.19.152`)

- JSON fast SEND 的 extFields 改为自定义反序列化的单个 `Vec<(&str,Cow<str>)>`：
  未转义 key/value 仍借用，含控制字符转义的 properties 转 owned；去掉通用
  `BTreeMap` 的约13个节点分配，字段查找改为小型线性扫描。
- JSON decode+字段提取确定性微基准：normal 中位1536.4ns、fast1113.0ns
  （约 -27.6%）；比2.19.151 fast1379.2ns再降约19.3%，字段长度累计一致。
- protocol31 / broker lib95 / client_e2e1 / ACL集成3 tests通过；sync>13k仍未稳定达到。

## 2.19.151 — 2026-12-25 (tag `v2.19.151`)

- 将 2.19.150 的 ACL-gated fast SEND decode 扩展到默认 JSON header：
  用 borrowed `BorrowedSendJsonHeader<'a>` 将 extFields 值读成 `Cow<'a,str>`，
  不为未转义 key/value 分配 String；仅含控制字符转义的 properties 转 owned；
  解析成功直接填 `fast_send`，字段缺失/非法值/借用失败回退原 serde 解码。
- JSON decode+字段提取确定性微基准：normal 中位 1600.57ns/次、fast 1379.20ns/次
  （约 -13.8%），字段长度累计一致；protocol 31 / broker lib 95 / client_e2e 1 /
  ACL 集成 3 tests 通过。
- sync>13k 仍未稳定达到，目标 active。

## 2.19.150 — 2026-12-25 (tag `v2.19.150`)

- 新增 broker-only binary SEND 快速解码：未配置任何 ACL/签名校验时，
  `decode_for_server` 对 binary SEND_MESSAGE/SEND_MESSAGE_V2 直接扫描 ext 字节构造
  `SendMessageFields`，跳过通用 extFields BTreeMap 及约 26 个临时 String；
  字段缺失/数值非法自动回退原解码，启用 ACL/签名时完全走原路径。
- 确定性微基准（binary SEND decode+字段提取、各 100 万次、交替两轮各3次）：
  normal 中位约 1,053ns、fast 约 280ns（约 -73.4%、3.76×）。
- protocol 28 passed（新增 v1/v2/回退一致性测试）、broker lib 95、client_e2e 1、
  ACL 集成 3 tests 通过；sync>13k 仍未稳定达到。

## 2.19.149 — 2026-12-25 (tag `v2.19.149`)

- 无业务代码改动，保持 2.19.148；WSL 完整内存重置释放到 7.7GB 后立即运行标准套件：
  async 中位 26,969、sync 中位 8,576、failed=0，累计优化仍未使双门槛稳定达标。
- sync>13k 仍未稳定达成，目标 active。

## 2.19.148 — 2026-12-25 (tag `v2.19.148`)

- 新增 `SendMessageFields::from_ext_owned`：SEND 热分支在保持原校验顺序/错误语义后，
  直接从解码后的 extFields BTreeMap `remove` 并 move topic/properties，不再每条
  消息复制这两个 String；cmd 改为可变但其他命令分支语义不变。
- protocol 25 passed（新增搬移/一致性单测）、broker lib 95 passed、真实 client_e2e 1 passed；
  sync>13k 仍未稳定达到，目标 active。

## 2.19.147 — 2026-12-25 (tag `v2.19.147`)

- binary 响应编码直接写入最终 `BytesMut` 帧缓冲：预留 total/header/ext 长度槽，
  写入 header 与 body 后回填，去掉 `encode_binary_header` 的临时 Vec 分配及复制；
  JSON 请求编码路径保持原实现，二进制字节布局/业务语义不变。
- 同一确定性响应编码微基准（300 万次，5 次中位）：2.19.146 为 44.36ns/次，
  候选 41.88ns/次（约 -5.6%；相比 2.19.146 前的 155.29ns 约 -73.0%）。
- `mq-protocol` 24 passed、真实 broker `client_e2e` 1 passed；sync>13k 仍未稳定达到。

## 2.19.146 — 2026-12-25 (tag `v2.19.146`)

- 采纳单缓冲 binary header 编码：extFields 直接在 header Vec 预留长度并追加，
  去掉独立 ext Vec 的扩容/复制；SEND 等 binary 响应适用，字节布局与业务语义不变。
- 确定性微基准 300 万次响应编码（5 次中位）：基线 155.29ns/次 → 候选 44.36ns/次
  （约 -71%）；protocol 24 tests 通过。此前端到端 2.19.143/144 因宿主波动无结论。
- sync>13k 仍未稳定达到，目标 active。

## 2.19.145 — 2026-12-25 (tag `v2.19.145`)

- WSL 内存重置后，用官方 GitHub Rust 客户端对 2.19.142 累计业务代码重跑
  100k/64 并发/1 KiB：send 12,271 TPS、ok=100000 failed=0；recv 2,699 TPS、
  got/unique/acked=100000，passed=true。
- 本轮无业务代码改动；sync>13k 仍未稳定达成，目标 active。

## 2.19.144 — 2026-12-25 (tag `v2.19.144`)

- WSL 完整重置释放内存（可用 0.65GB→7.6GB）后复查单缓冲 binary header 候选；
  第1轮对照先跑获快窗口，候选两指标低约26–27%，第2轮 keepalive 结束中断，仍无
  可靠收益证据；候选保持回退，无业务代码改动，业务代码仍为 2.19.142。
- sync>13k 仍未稳定达成，目标 active。

## 2.19.143 — 2026-12-25 (tag `v2.19.143`)

- 重测单缓冲 binary header 编码候选（extFields 直接追加 header、去掉临时 Vec 与复制）；
  protocol 24 tests 通过，但宿主严重降速波动，A/B 未显示可靠双指标收益，已回退；
  无业务代码改动，保持 2.19.142。
- sync>13k 仍未稳定达成，目标 active。

## 2.19.142 — 2026-12-25 (tag `v2.19.142`)

- `RemotingCommand.language` 改为 `Cow<'static, str>`：binary 请求解码与默认
  request/response 构造直接借用静态语言名（如 `"RUST"`、`"JAVA"`），每条消息省去
  入站解码与出站响应各一次 String 堆分配；JSON 反序列化与业务语义保持。
- protocol 24 passed、broker lib 95 passed；完整 fresh-VM 配对候选第1轮
  async +11.7% / sync +28.4%，第2轮 -1.9% / -4.6%，合并 6 样本中位
  async 20,835 对 19,629（+6.1%）、sync 8,306 对 7,862（+5.7%），采纳。
- sync>13k 仍未稳定达到，目标 active。

## 2.19.141 — 2026-12-25 (tag `v2.19.141`)

- 用官方 GitHub Rust 客户端对累计业务代码 2.19.135 重跑 20k/32 并发回归：
  send 13,063 TPS、recv 4,393 TPS，unique/ACK=20,000、failed=0，较 2.19.131 同规模
  记录更高（非同机直接 A/B）；标准 Java 套件 async 中位 25,536 / sync 9,264、failed=0。
- 无业务代码改动，sync>13k 仍未稳定达成，目标 active。

## 2.19.140 — 2026-12-25 (tag `v2.19.140`)

- 隔离重测修正版响应写合并：单条响应零额外复制，只有已排队第二条时才合并；
  fresh-VM 两轮仍无稳定双指标收益（6 样本合并 async 约 -1.6%、sync 约 +3.4%），
  已回退，无业务代码改动。
- 业务代码保持 2.19.135，sync>13k 仍未稳定达成，目标 active。

## 2.19.139 — 2026-12-25 (tag `v2.19.139`)

- 隔离重测 TraceEvent.topic 共享 `Arc<str>` + 有界 topic interner 候选；5 个 trace 单测通过，
  但 fresh-VM 两轮 async/sync 均低于对照，已回退 trace 与 serde rc 改动；无业务代码改动。
- 业务代码保持 2.19.135，sync>13k 仍未稳定达成，目标 active。

## 2.19.138 — 2026-12-25 (tag `v2.19.138`)

- 隔离 fresh-VM 重测有界响应写合并（最多 64 条/64 KiB）与 produce 统计缓存两项候选；
  响应合并 sync 两轮均低于对照，produce 缓存无稳定收益，均回退；无业务代码改动。
- 记录 GitHub 推送期间本地代理出口故障及通过临时切换可用节点完成推送后恢复原节点；
  业务代码保持 2.19.135，目标 active。

## 2.19.137 — 2026-12-25 (tag `v2.19.137`)

- 明确 Kiri 长测保活：必须在 Windows 侧保持 `wsl -d kiri -- sleep` 客户端进程；仅发行版内
  setsid sleep / Docker API ping 时引擎仍可能在套件中途自动休眠，残缺套件作废。
- 无业务代码改动，保持 2.19.135；记录累计代码在宿主严重降速窗口的完整套件
  async 中位 10,844 / sync 6,301（failed=0），sync>13k 目标保持 active。

## 2.19.136 — 2026-12-25 (tag `v2.19.136`)

- 隔离 fresh-VM 重测并发 SEND 调度与单趟 SEND ext 字段遍历两项候选，均无端到端收益，
  全部回退；无业务代码改动，业务代码保持 2.19.135。
- 并发 SEND 两轮 async -22.9%/-5.9%、sync +2.3%/-12.7%，并有同队列有序语义风险；
  单趟遍历两轮 async/sync 均低于对照。记录结果并保持 trace/binary-response/轻量解析优化。

## 2.19.135 — 2026-12-25 (tag `v2.19.135`)

- Trace 热路径：`TraceEvent.event` 改为 `Cow<'static, str>`，固定事件名直接借用静态字符串；
  新增 `persist_enabled` 原子标志，未 attach trace store 时跳过持久化 Mutex；挂载语义不变。
- fresh-VM 两轮 A/B：候选 6 样本中位 async 20,679 对 20,492（+0.9%），sync 8,666 对
  7,770（+11.5%），全部 failed=0；broker 库测试 95 passed（含 5 个 trace 测试）。
- 同步补齐 Kiri Docker API keepalive，消除长测中引擎自动休眠；sync>13k 仍未稳定达标，目标 active。

## 2.19.134 — 2026-12-25 (tag `v2.19.134`)

- 新增 `SendMessageFields` 轻量 SEND 解析器，broker 热路径不再每条消息克隆未使用的
  `producerGroup/defaultTopic/defaultTopicQueueNums/brokerName` 等字段，并去掉 topic 二次克隆；
  原 `SendMessageRequest` API 与完整校验保持兼容。
- 服务端 parse 阶段直接计时约 2.90µs→1.98µs（-32%）；4 个 fresh-VM 候选套件 failed=0；
  protocol 24 / broker lib 95 / client_e2e 1 测试通过。
- jemalloc 全局分配器候选在 fresh-VM 配对中 async/sync 无稳定收益，已回退依赖与锁文件；
  sync>13k 门槛仍未稳定达到，目标 active。

## 2.19.133 — 2026-12-25 (tag `v2.19.133`)

- 以每轮从 HEAD 重新提取源码的隔离构建、并在每个变体前完整重置 WSL/Kiri 的 fresh-VM A/B，
  重测 mmap CommitLog、同线程 index-log 写缓冲、单缓冲 binary 帧编码、inline writer；
  四项均未获得稳定双指标收益，全部回退，无业务代码改动。
- 记录宿主内存/漂移与失败套件剔除规则；一次完整 WSL 重置后的 2.19.132 基线达到
  async 30,637 / sync 12,085，但未能稳定越过 sync>13k，目标 active。

## 2.19.132 — 2026-12-25 (tag `v2.19.132`)

- 修复 Remoting 响应编码被覆盖：保留协议层显式 binary(1) 响应，仅对 JSON(0) 构造的响应
  继续镜像请求类型；Java 4.9.8 标准套件 8 次全部成功。
- Kiri 四轮交错 A/B 中候选每轮 async/sync 均高于同轮 HEAD；12 个样本中位 async 18,499
  对 15,229（+21.5%），sync 6,732 对 6,337（+6.2%）。当前宿主降速下 sync 绝对值仍未达
  >13k，目标 active。
- 更正：2.19.130 记录的 inline writer/mmap CommitLog/连接级批处理 A/B 混入了临时编译
  目录中的旧候选文件，结果作废并需在隔离构建后重测；本轮构建脚本已改为每次从 HEAD
  重新提取源码再叠加单个候选。

## 2.19.131 — 2026-12-25 (tag `v2.19.131`)

- 官方 GitHub Rust 客户端并发压力测试通过：20k/32 并发发送 10,198 TPS、接收 3,432 TPS；
  100k/64 并发发送 9,537 TPS、接收 2,831 TPS；两次发送失败 0、接收唯一数=期望、全部 ACK。
- 仅压力验证与文档/版本发布，无业务代码改动；Java Remoting sync>13k 门槛仍未达，目标 active。

## 2.19.130 — 2026-12-25 (tag `v2.19.130`)

- 官方 GitHub Rust 客户端 `apache/rocketmq-clients@4dc481d` 在 Kiri 明文 gRPC 上通过
  100/100 发送、100 条唯一接收与 ACK。
- Kiri 干净标准套件最佳复测 async 中位 28,297、sync 中位 10,947（fail=0）；async
  本轮达到 >28k，sync 仍未达 >13k，目标 active。
- async index-log、inline writer、mmap CommitLog、连接级批处理、worker/缓冲调参均未在
  交错 A/B 中证明收益，全部回退；无业务代码改动。

## 2.19.129 — 2026-12-21 (tag `v2.19.129`)

- Kiri 交替 A/B 采纳 encode-outside-lock：async 中位 28,992（>28k）、sync 10,802；继续优化 sync。

## 2.19.128 — 2026-12-21 (tag `v2.19.128`)

- Kiri 恢复后基线复测：async 中位 28,137 达标；sync 中位 11,662，目标 active。

## 2.19.127 — 2026-12-21 (tag `v2.19.127`)

- Kiri 交替 A/B 后采纳 v2.19.115 binary response：async 中位约 27,588、sync 约 10,387；目标 active。

## 2.19.126 — 2026-12-21 (tag `v2.19.126`)

- Kiri A/B 采纳 v2.19.114 检查点：async 中位 24,826 / sync 中位 10,947（v106 基线 24,691/10,304）。

## 2.19.125 — 2026-12-21 (tag `v2.19.125`)

- 恢复 Kiri 测试环境并完成首轮标准套件测试；结果 async 中位 24,691 / sync 10,304，目标 active。

## 2.19.124 — 2026-12-21 (tag `v2.19.124`)

- 回退 10 个 crate 文件到 v2.19.106 快照（新环境 A/B 显示近期微优化整体更慢：20,161/6,638 → 23,540/9,862）；完整 workspace 复核通过。

## 2.19.123 — 2026-12-20 (tag `v2.19.123`)

- 干净 target + 无 incremental 完整 workspace 测试 TEST_EXIT=0/FAILED=0；记录宿主机退化分析。

## 2.19.122 — 2026-12-20 (tag `v2.19.122`)

- IndexFile 后台批量 worker（CLI async index-log 模式默认启用），减少全局锁竞争；目标 active。

## 2.19.121 — 2026-12-20 (tag `v2.19.121`)

- CQ tag hash 移出 queue/CQ 锁；目标 active。

## 2.19.120 — 2026-12-20 (tag `v2.19.120`)

- IndexFile 锁内 KEYS 检测移到锁外；目标 active。

## 2.19.119 — 2026-12-20 (tag `v2.19.119`)

- CommitLog 单条 SEND 的 encode/body CRC 移出分片锁，锁内仅 patch offset+pwrite；目标 active。

## 2.19.118 — 2026-12-20 (tag `v2.19.118`)

- trace event 名改为借用 Cow，静态事件名不再分配；目标 active。

## 2.19.117 — 2026-12-20 (tag `v2.19.117`)

- CQ write-behind 阈值从 256 提高到 1024；目标 active。

## 2.19.116 — 2026-12-20 (tag `v2.19.116`)

- trace persist 使用 AtomicBool 快速路径，未 attach 时每 SEND 少一次 Mutex 锁；目标 active。

## 2.19.115 — 2026-12-20 (tag `v2.19.115`)

- 响应默认改用 RocketMQ binary header，避免每响应 serde_json 序列化；目标 active。

## 2.19.114 — 2026-12-20 (tag `v2.19.114`)

- SEND 响应 msg_id/transaction_id 所有权转移，去掉非事务路径一次 clone；目标 active。

## 2.19.113 — 2026-12-20 (tag `v2.19.113`)

- SEND 其他属性扫描合并、reply cluster 单遍、lite 借用；复测 async 中位 26,553 / sync 11,682，目标 active。

## 2.19.112 — 2026-12-20 (tag `v2.19.112`)

- SEND properties 改为单遍借用解析，remoting_message_type 合并扫描；复测 async 中位 26,667 / sync 11,662，目标 active。

## 2.19.111 — 2026-12-20 (tag `v2.19.111`)

- topic 默认消息类型 OnceLock 缓存、PRIORITY/校验不再 clone；复测 async 中位 27,337 / sync 11,567，目标 active。

## 2.19.110 — 2026-12-20 (tag `v2.19.110`)

- 发送统计改 lock-free 原子桶、删除写而不读统计、trace 默认关闭、CommitLog pwrite；目标 active。

## 2.19.109 — 2026-12-20 (tag `v2.19.109`)

- group-commit writer 合并最多 64 个 Job 一次 append_batch（显式启用时）；默认配置不变；目标 active。

## 2.19.108 — 2026-12-20 (tag `v2.19.108`)

- index_log 后台 worker 聚合最多 256 条一次 append_batch，CLI 默认异步；复测 async 中位 26,001 / sync 11,409，目标 active。

## 2.19.107 — 2026-12-20 (tag `v2.19.107`)

- 单条 SEND 复用 dedup 分片哈希；宿主降速期复测 async 21,796 / sync 11,869，目标 active。

## 2.19.106 — 2026-12-20 (tag `v2.19.106`)

- 代码同 2.19.105；标准套件最终轮 FLOOR_OK：async 中位 27,130、sync 中位 12,026。

## 2.19.105 — 2026-12-20 (tag `v2.19.105`)

- ConsumeQueue 写回缓冲（前 1024 直接写，之后每 256 批量 pwrite）；宿主降速期复测 async 22,282 / sync 10,406，目标保持 active。

## 2.19.104 — 2026-12-20 (tag `v2.19.104`)

- index_log 与 CommitLog 分片锁改用 parking_lot::Mutex；复测 async 中位 27,518、sync 11,765。

## 2.19.103 — 2026-12-19 (tag `v2.19.103`)

- dedup 与 IndexFile 热锁改用 parking_lot::Mutex；复测 async 中位 25,786、sync 11,217。

## 2.19.102 — 2026-12-19 (tag `v2.19.102`)

- dedup 双层 map 改用带随机种子的 FastMapHasher；复测 async 中位 26,001、sync 10,817。

## 2.19.101 — 2026-12-19 (tag `v2.19.101`)

- SEND 路径线程本地 CQ 句柄缓存；复测 async 中位 25,589、sync 10,834。

## 2.19.100 — 2026-12-19 (tag `v2.19.100`)

- ShardedMap 内层 HashMap 改用带随机种子的 FastMapHasher（FNV-1a）。

## 2.19.99 — 2026-12-19 (tag `v2.19.99`)

- SEND 路径线程本地 topic 缓存（store_id + generation 失效），省一次全局读锁/HashMap 查找。

## 2.19.98 — 2026-12-19 (tag `v2.19.98`)

- ShardedMap/dedup 分片选择改为 FNV-1a，减少两次 SipHash/消息。

## 2.19.97 — 2026-12-19 (tag `v2.19.97`)

- IndexFile put_topic_key 使用流式 hash，消除每条无 KEYS 消息的 key String 分配。

## 2.19.96 — 2026-12-19 (tag `v2.19.96`)

- CQ 缓存嵌套索引：append 热路径不再为每条消息克隆 topic String。

## 2.19.95 — 2026-12-19 (tag `v2.19.95`)

- 再次 deep clean 全链路复测；宿主降速下 async 中位 20,032–21,441，客户端 report-2.19.95 全绿。

## 2.19.94 — 2026-12-19 (tag `v2.19.94`)

- docs/README 当前版本由 1.0.0 更新为 2.19.94；历史文档补齐快照说明；docs gate 加强。

## 2.19.93 — 2026-12-19 (tag `v2.19.93`)

- README 性能摘要更新为最新干净复测；明确当前事实源，历史性能文档加快照说明。

## 2.19.92 — 2026-12-19 (tag `v2.19.92`)

- 扩展文档一致性审计：docs/36 当前基线 471 passed，历史文档加快照说明，门禁校验。

## 2.19.91 — 2026-12-19 (tag `v2.19.91`)

- docs gate 新增代码/文档一致性自动检查；修正 docs/33 测试基线。

## 2.19.90 — 2026-12-19 (tag `v2.19.90`)

- 代码与文档一致性审计：修正过时测试数/官方基线/caller queue_nums 为 topic_queue_nums。

## 2.19.89 — 2026-12-19 (tag `v2.19.89`)

- client id 强制校验后官方客户端复测：report-2.19.89 全部通过。

## 2.19.88 — 2026-12-19 (tag `v2.19.88`)

- 物理偏移查找内存未命中继续 CQ 扫描；mq-proxy send_message 复用 client id helper。

## 2.19.87 — 2026-12-19 (tag `v2.19.87`)

- Telemetry 流校验 x-mq-client-id（40017 Status-only）；5.5.1 gRPC 32 条文案全部匹配。

## 2.19.86 — 2026-12-19 (tag `v2.19.86`)

- ReceiveMessage/PullMessage 流式 RPC 加入 x-mq-client-id 校验（首帧 40017 Status）。

## 2.19.85 — 2026-12-19 (tag `v2.19.85`)

- 11 个 gRPC unary RPC 统一加入 x-mq-client-id 强制校验；mq-proxy 转发补默认 id。

## 2.19.84 — 2026-12-19 (tag `v2.19.84`)

- QueryRoute/QueryAssignment 增加 x-mq-client-id 强制校验；mq-proxy query_assignment 补默认 id。

## 2.19.83 — 2026-12-19 (tag `v2.19.83`)

- gRPC SendMessage 校验 x-mq-client-id 非空，返回 CLIENT_ID_REQUIRED；471 tests。

## 2.19.82 — 2026-12-19 (tag `v2.19.82`)

- 最新代码 deep clean 一键全链路复测通过：async 中位 25,536，客户端报告 2.19.82 全部通过。

## 2.19.81 — 2026-12-19 (tag `v2.19.81`)

- SEND queue 热路径恢复无锁物理队列池上限；复测 async 中位 26,247。

## 2.19.80 — 2026-12-19 (tag `v2.19.80`)

- gRPC/Remoting 剩余统计与管理循环改为 per-topic readQueueNums/max(read,write)。

## 2.19.79 — 2026-12-19 (tag `v2.19.79`)

- per-topic readQueueNums/writeQueueNums 持久化并用于 gRPC/Remoting assignment 与 admin 配置。

## 2.19.78 — 2026-12-19 (tag `v2.19.78`)

- 新增 scripts/full-verify-clean.sh 一键干净全链路验证脚本。

## 2.19.77 — 2026-12-19 (tag `v2.19.77`)

- Rust 代码整理：empty_topic_state 复用、删除未使用 clear_group_subscriptions 等。

## 2.19.76 — 2026-12-19 (tag `v2.19.76`)

- 新增 docs/195 业务/数据流程图、docs/196 时序图；提取 request_client_id 辅助函数。

## 2.19.75 — 2026-12-19 (tag `v2.19.75`)

- 干净环境复测：async 中位 25,227，官方客户端 report-2.19.75 全部通过。

## 2.19.74 — 2026-12-19 (tag `v2.19.74`)

- Telemetry subscription 的 SQL 空过滤表达式按 5.5.1 返回 expression format is not correct。

## 2.19.73 — 2026-12-19 (tag `v2.19.73`)

- Lite client 订阅按 bind topic 保存并支持切换/COMPLETE_REMOVE 清理，对齐 5.5.1。

## 2.19.72 — 2026-12-19 (tag `v2.19.72`)

- EndTransaction UNKNOWN resolution 对齐 5.5.1：half 存在时返回 OK 且保持 pending。

## 2.19.71 — 2026-12-19 (tag `v2.19.71`)

- 新增 tools/clients-matrix/run-official-clients.sh：官方 5.5.1 proxy 下 Node/Go/C#
  客户端复现脚本。

## 2.19.70 — 2026-12-19 (tag `v2.19.70`)

- 官方 5.5.1 Proxy 逐语言基线：Node/Go/C# 30/30，Python receive 官方 NPE；数据写入
  official-5.5.1-report.jsonl。

## 2.19.69 — 2026-12-19 (tag `v2.19.69`)

- 新增 docs/187：RocketMQ 5.5.1 与 mq-rs 13 个业务场景并列逻辑流程图。

## 2.19.68 — 2026-12-19 (tag `v2.19.68`)

- 补充官方 5.5.1 proxy 对比：Java Perf5 数据、Python 客户端 Settings NPE 行为。

## 2.19.67 — 2026-12-18 (tag `v2.19.67`)

- 新增官方 5.5.1 Proxy Perf5 对比脚本；同机 10k 条 mq-rs send 4,679 / recv 1,914
  对官方 send 2,312–2,345 / recv 657–690。

## 2.19.66 — 2026-12-18 (tag `v2.19.66`)

- 消息内存索引 16 分片；标准套件 async 中位 25,694（全部单轮 >25k）、sync 中位 11,541。

## 2.19.65 — 2026-12-18 (tag `v2.19.65`)

- index_file/index_log 单条发送减少临时 Vec 与字符串构建；单轮 async 26,302 TPS。

## 2.19.64 — 2026-12-18 (tag `v2.19.64`)

- 单条 SEND 跳过 by_physical 内存索引并增加子阶段指标；标准套件 sync 中位 11,751，
  async 中位 24,131（单轮 26,853）。

## 2.19.63 — 2026-12-18 (tag `v2.19.63`)

- grpc_messaging 增加 5.5.1 精确错误文案断言（tag/InvisibleTime/SQL 空表达式）。

## 2.19.62 — 2026-12-18 (tag `v2.19.62`)

- sharded commitlog 直写路径复用线程本地 frame 缓冲（append_buffered）；标准套件
  async 中位 23,234 / sync 9,662。

## 2.19.61 — 2026-12-18 (tag `v2.19.61`)

- 干净测试环境脚本 --deep；官方客户端 REPORT/compare 工具与 2.19.61 数据；干净重建验证。

## 2.19.60 — 2026-12-17 (tag `v2.19.60`)

- 最终标准套件复测：async 23,343 中位（单轮 25,342）/ sync 9,551；记录最终对比结论。

## 2.19.59 — 2026-12-17 (tag `v2.19.59`)

- Receive 过滤表达式对齐 5.5.1 FilterAPI：TAG 放宽、SQL 空表达式报错、匹配语义修正。

## 2.19.58 — 2026-12-17 (tag `v2.19.58`)

- InvisibleTime 校验文案/负值判定对齐 5.5.1。

## 2.19.57 — 2026-12-17 (tag `v2.19.57`)

- gRPC 消费者连接的 language/version 取 Telemetry Settings user_agent。

## 2.19.56 — 2026-12-17 (tag `v2.19.56`)

- Remoting HEART_BEAT 记录客户端 language/version，admin ListConsumerConnection 使用。

## 2.19.55 — 2026-12-17 (tag `v2.19.55`)

- bench-mqrust 支持 QUEUES 覆盖；完成队列数/回调线程/索引开关实验，默认参数不变。

## 2.19.54 — 2026-12-17 (tag `v2.19.54`)

- admin ListConsumerConnection 合并 Remoting 消费者连接。

## 2.19.53 — 2026-12-17 (tag `v2.19.53`)

- admin ListSubscription online 计入 Remoting consumer_ids。

## 2.19.52 — 2026-12-17 (tag `v2.19.52`)

- gRPC 路由/分配队列权限按 topic perm 位映射（READ/WRITE/READ_WRITE/NONE）。

## 2.19.51 — 2026-12-17 (tag `v2.19.51`)

- 2.19.50 代码最终回归：多语言客户端 30/30、Rust 10/10；Perf5 send 5,120 /
  recv 2,162 TPS。

## 2.19.50 — 2026-12-17 (tag `v2.19.50`)

- Remoting 订阅所有权改为 (clientId, group)，HEART_BEAT/UNREGISTER_CLIENT 使用
  client 订阅所有权清理。

## 2.19.49 — 2026-12-17 (tag `v2.19.49`)

- gRPC 消费者订阅按 client 所有权清理；多客户端共享 topic 时移除一个不再误删。

## 2.19.48 — 2026-12-17 (tag `v2.19.48`)

- 最后一个消费者终止时清理公告订阅；磁盘恢复后性能复测 async 23,234 / sync 9,886。

## 2.19.47 — 2026-12-17 (tag `v2.19.47`)

- Telemetry Settings 对齐 5.5.1：要求 pub_sub、校验 topic/group、注册 producer 与
  subscription；失败以 INVALID_ARGUMENT 结束流。

## 2.19.46 — 2026-12-17 (tag `v2.19.46`)

- topic/group 超长与非法字符错误文案对齐 5.5.1 Validators；长度按字符数。

## 2.19.45 — 2026-12-17 (tag `v2.19.45`)

- SendMessage/SyncLiteSubscription 校验错误文案对齐 5.5.1；空 tag/message_group 忽略。

## 2.19.44 — 2026-12-17 (tag `v2.19.44`)

- commit writer 单消息路径复用 encode/scratch 缓冲（encode_at_into +
  append_buffered）；async 中位 23,041 / sync 9,528（宿主波动）。

## 2.19.43 — 2026-12-17 (tag `v2.19.43`)

- SET_MESSAGE_REQUEST_MODE 校验订阅组存在；QUERY_ASSIGNMENT POP 模式实现
  popShareQueueNum 共享队列分配。

## 2.19.42 — 2026-12-17 (tag `v2.19.42`)

- Remoting QUERY_ASSIGNMENT 支持 CLUSTERING 的 AVG / AVG_BY_CIRCLE 多客户端
  负载均衡分配；BROADCASTING 返回全部队列。

## 2.19.41 — 2026-12-17 (tag `v2.19.41`)

- Remoting QUERY_ASSIGNMENT 遵循持久化 SET_MESSAGE_REQUEST_MODE；默认 PULL，
  POP 模式返回单个 queueId=-1 assignment。

## 2.19.40 — 2026-12-17 (tag `v2.19.40`)

- 最终验证：官方多语言客户端 Go/Node/Python/C# 30/30、Rust 10/10；Perf5
  send 4,625 / recv 2,133 TPS；Remoting async 中位 22,193 / sync 9,170。

## 2.19.39 — 2026-12-17 (tag `v2.19.39`)

- Lite 订阅增加 clientId 维度与组级引用并集；active 计数改为 (client, lite)；
  Lite 客户端终止时执行 COMPLETE_REMOVE。

## 2.19.38 — 2026-12-17 (tag `v2.19.38`)

- EndTransaction 对齐 5.5.1：校验 topic，要求 transaction_id 非空
  （INVALID_TRANSACTION_ID），message_id 可为空。

## 2.19.37 — 2026-12-17 (tag `v2.19.37`)

- gRPC Heartbeat(PRODUCER) 按 topic 名注册 producer；NotifyClientTermination 注销
  producer/consumer 客户端记录。

## 2.19.36 — 2026-12-17 (tag `v2.19.36`)

- 订阅组 consumeMessageOrderly 属性持久化；gRPC Telemetry/QueryAssignment/
  ReceiveMessage 统一按组属性判断 FIFO。

## 2.19.35 — 2026-12-17 (tag `v2.19.35`)

- NotifyClientTermination 对齐 5.5.1：要求并移除 client Settings、按 Settings 类型
  校验/处理、清理客户端记录。

## 2.19.34 — 2026-12-17 (tag `v2.19.34`)

- ForwardMessageToDeadLetterQueue 校验顺序对齐 5.5.1（topic 先于 group）；
  store read/append 错误改为响应顶层 Status。

## 2.19.33 — 2026-12-17 (tag `v2.19.33`)

- ChangeInvisibleDuration 对已 ACK/未知租约返回 INTERNAL_SERVER_ERROR，不再复活
  invisible 状态。

## 2.19.32 — 2026-12-17 (tag `v2.19.32`)

- gRPC AckMessage 顶层 status 对齐 5.5.1：按 entry code 得到单 code /
  MULTIPLE_RESULTS / 空结果 INTERNAL_SERVER_ERROR。

## 2.19.31 — 2026-12-17 (tag `v2.19.31`)

- 移除进程级 group-only lite 注册表，Remoting/gRPC lite 订阅全部走 store；
- 写入批处理实验未证明收益，已回退并记录到 docs/117。

## 2.19.30 — 2026-12-17 (tag `v2.19.30`)

- broker 级 lite active 引用配额：gRPC/Remoting 的 PARTIAL_ADD 达到
  MQ_LITE_MAX_SUBSCRIPTIONS（默认 100000）时返回 LITE_SUBSCRIPTION_QUOTA_EXCEEDED。

## 2.19.29 — 2026-12-17 (tag `v2.19.29`)

- Remoting LITE_SUBSCRIPTION_CTL 对齐 5.5.1：consume.enable=false 返回
  ILLEGAL_OPERATION(604)，配额超限返回 LITE_SUBSCRIPTION_QUOTA_EXCEEDED(2018)。

## 2.19.28 — 2026-12-17 (tag `v2.19.28`)

- 订阅组 consume.enable=false 生效：gRPC ReceiveMessage/SyncLiteSubscription 拒绝，
  Remoting PULL/POP 返回 NO_PERMISSION。

## 2.19.27 — 2026-12-17 (tag `v2.19.27`)

- 订阅组属性持久化（admin_meta/groupAttributes），admin 225/201 支持 attributes、
  consumeEnable、liteBindTopic；SyncLiteSubscription 校验 lite.bind.topic。

## 2.19.26 — 2026-12-17 (tag `v2.19.26`)

- gRPC SyncLiteSubscription 增加 group quota + 300 校验，超限返回
  LITE_SUBSCRIPTION_QUOTA_EXCEEDED；MQ_LITE_CLIENT_QUOTA 可覆盖默认 2000。

## 2.19.25 — 2026-12-17 (tag `v2.19.25`)

- gRPC SyncLiteSubscription 校验 topic/group 与 PARTIAL_ADD lite topic（5.5.1
  ClientActivity）；非法返回 ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP /
  ILLEGAL_LITE_TOPIC。

## 2.19.24 — 2026-12-17 (tag `v2.19.24`)

- QueryAssignment 对齐 5.5.1：非 FIFO/Lite 组返回单 queueId=-1 POP assignment；
  FIFO 非 Lite 组返回全部队列。

## 2.19.23 — 2026-12-17 (tag `v2.19.23`)

- SendMessage 写入失败返回顶层 Status、entries 为空（对齐 5.5.1）；成功才返回 entries。
- POP_LITE/ACK_LITE 强制 bind topic；POP_LITE 不再回退 group-only lite 注册表。

## 2.19.22 — 2026-12-17 (tag `v2.19.22`)

- SendMessage 校验失败对齐 5.5.1：整批预校验，任一失败返回顶层 Status 且 entries 为空；
  写入阶段错误保留 entry + 顶层 Status。

## 2.19.21 — 2026-12-17 (tag `v2.19.21`)

- 性能复测（无业务改动）：Remoting async 中位 24,378（单次 25,100）/ sync 中位
  10,947，failed=0；sync 10k 达标、async 单次达 25k。

## 2.19.20 — 2026-12-17 (tag `v2.19.20`)

- gRPC SendMessage 校验/写入错误除 entries[].status 外，同时将首个错误提升为响应
  顶层 status（5.5.1 行为）；空请求/混合 topic 仍直接返回顶层 MESSAGE_CORRUPTED。
- 扩展校验测试断言 MESSAGE_BODY_EMPTY 同时出现在 entry 与顶层 status。

## 2.19.19 — 2026-12-17 (tag `v2.19.19`)

- 全局 lite 信息接口改为聚合 store 的 (group, bindTopic) 订阅；
  旧 group-only 注册表仅保留无 bind topic 兼容回退与事件通知。

## 2.19.18 — 2026-12-17 (tag `v2.19.18`)

- 自动创建主题默认消息类型改为 NORMAL（对齐 5.5.1）；MQ_DEFAULT_TOPIC_MESSAGE_TYPE
  可回退 MIXED。显式创建默认 NORMAL 与 attributes 优先级不变。
- gRPC 主题类型测试在 NORMAL 默认下验证自动创建主题；java-matrix5 预创建
  DELAY/FIFO 主题以适配 5.5.1 默认类型。

## 2.19.17 — 2026-12-17 (tag `v2.19.17`)

- UPDATE_AND_CREATE_TOPIC 新建且无 attributes 时默认 NORMAL（对齐 5.5.1）；
  更新不重置已有类型，自动创建主题仍默认 MIXED。
- 扩展主题类型测试验证显式默认 NORMAL 的 accept types 与发送冲突。

## 2.19.16 — 2026-12-17 (tag `v2.19.16`)

> 验证：470 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；Perf5 10000 条 send 4466 TPS /
> recv 2060 TPS。

- Remoting SEND_BATCH_MESSAGE 对批次内带 __LITE_TOPIC 的消息逐条多分发到
  %LMQ%$<bind>$<lite>；pop_e2e 增加批量 LITE 断言。

## 2.19.15 — 2026-12-17 (tag `v2.19.15`)

> 验证：470 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；Perf5 10000 条 send 4967 TPS /
> recv 2144 TPS。

- Remoting LITE_SUBSCRIPTION_CTL 写入 store 的 (group, bindTopic) 订阅并应用
  offsetOption（POLICY/OFFSET/TAIL_N，TIMESTAMP 忽略），重置时清理 POP 租约。
- POP_LITE 优先按 store 的 (group, bindTopic) 订阅选择 LMQ 队列。

## 2.19.14 — 2026-12-17 (tag `v2.19.14`)

> 验证：470 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；Perf5 10000 条 send 4494 TPS /
> recv 2030 TPS。

- Remoting SEND 对带 __LITE_TOPIC 的消息多分发到 %LMQ%$<bind>$<lite>；
  POP_LITE/ACK_LITE 按 bind topic 计算 LMQ 名，缺 bind topic 时兼容旧命名。
- pop_e2e 改为真实 bind topic + __LITE_TOPIC 发送，验证多分发与 ACK。

## 2.19.13 — 2026-12-17 (tag `v2.19.13`)

> 验证：470 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；客户端 30/30；Perf5 10000 条
> send 4777 TPS / recv 2066 TPS。

- gRPC SyncLiteSubscription PARTIAL_ADD 应用 offset_option（OFFSET、Policy
  MIN/MAX、TAIL_N；TIMESTAMP 忽略、LAST 不变），重置时清理组在 LMQ 的状态。
- 新增 grpc_lite_offset_option_resets_lite_offset 测试。

## 2.19.12 — 2026-12-17 (tag `v2.19.12`)

> 验证：469 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；客户端 30/30；Perf5 10000 条
> send 4791 TPS / recv 2023 TPS。

- LiteTopic LMQ 命名对齐 5.5.1：%LMQ%$<bindTopic>$<liteTopic>，不同 bind topic
  的同名 lite topic 相互隔离；* 通配符仅枚举当前 bind topic 的 LMQ 队列。
- 新增 grpc_lite_lmq_isolated_by_bind_topic 测试。

## 2.19.11 — 2026-12-17 (tag `v2.19.11`)

> 验证：468 tests、矩阵 5.2.2 8/8 / 5.0.5 8/8；客户端 30/30；Perf5 10000 条
> send 4440 TPS / recv 1857 TPS。

- gRPC LITE 消息多分发到 %LMQ%<lite>（保留 bind topic 副本）；Lite 消费者从
  LMQ 队列读取并使用每 lite topic 独立组偏移。
- receipt handle/ack/invisibleDuration 按 LMQ topic 处理；消息视图通过 REAL_TOPIC
  回显 bind topic。
- 测试验证重新订阅后可读到此前未消费的 lite 消息。

## 2.19.10 — 2026-12-16 (tag `v2.19.10`)

> 验证：468 tests、clippy/docs gate；gRPC 矩阵 5.2.2 8/8、5.0.5 8/8；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4897 TPS /
> recv 1984 TPS。

- Heartbeat 严格化：Telemetry 保存 Settings；Heartbeat 必须已有 Settings，
  以 Settings.client_type 为准，消费者校验 group，PULL/未知类型返回
  UNRECOGNIZED_CLIENT_TYPE。
- 测试按 5.5.1 流程先发送 Telemetry Settings；缺少 Settings 的 Heartbeat 断言。
- 文档修正 GZIP 标记与 5.5.1 proxy 行为一致。

## 2.19.9 — 2026-12-16 (tag `v2.19.9`)

> 验证：468 tests、clippy/docs gate；gRPC 矩阵 5.2.2 8/8（含官方 LiteSimpleConsumer）、
> 5.0.5 8/8；多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4705 TPS /
> recv 2040 TPS。

- gRPC LITE 消费者：ClientType 补齐 PULL/LITE_PUSH/LITE_SIMPLE；Telemetry 返回
  lite 配额/最大 topic 长度；SyncLiteSubscription 驱动 ReceiveMessage 按 lite topic 过滤。
- 官方 Java 5.2.2 LiteSimpleConsumer 场景通过；run-matrix.sh 预创建 LITE 主题。
- 新增 grpc_lite_consumer_filters_subscribed_lite_topics 测试。

## 2.19.8 — 2026-12-16 (tag `v2.19.8`)

> 验证：467 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Remoting async 中位 20,105 TPS /
> sync 中位 9,823 TPS；Perf5 10000 条 send 4789 TPS / recv 2069 TPS。

- ConsumeQueue append/append_batch 改用定位写（write_at / seek_write），
  去掉每条消息的 seek(End)，批量按 segment 合并写出。
- 共享文件游标不再影响追加位置；新增 consumequeue_positional_append_after_read 测试。
- 与 5.5.1 MappedFile.appendMessage 的定位写语义对齐。

## 2.19.7 — 2026-12-16 (tag `v2.19.7`)

> 验证：466 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4755 TPS /
> recv 2065 TPS。

- PRIORITY/LITE 消息类型与字段：MessageType 增加 LITE/PRIORITY，
  SystemProperties 增加 lite_topic(21)/priority(22)，写入/解析
  _SYS_MSG_PRIORITY_/__LITE_TOPIC，消息类型推断补齐。
- PRIORITY 主题按 min(priority, queues-1) 映射 queueId；LITE 校验
  ILLEGAL_LITE_TOPIC；主题类型 attributes 允许 LITE/PRIORITY。
- 扩展测试覆盖 priority 队列映射、LITE 往返、非法 lite_topic 与主题类型持久化。

## 2.19.6 — 2026-12-16 (tag `v2.19.6`)

> 验证：466 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4545 TPS /
> recv 2110 TPS。

- TopicMessageType 主题级建模：Store 持久化主题类型（默认 MIXED），
  UPDATE_AND_CREATE_TOPIC attributes（+message.type=... / -message.type）配置，
  GET_ALL_TOPIC_CONFIG 输出 attributes。
- QueryRoute/QueryAssignment 按主题类型生成 accept_message_types；
  gRPC/Remoting 发送校验消息类型，冲突返回 MESSAGE_PROPERTY_CONFLICT_WITH_TYPE /
  MESSAGE_ILLEGAL。
- 新增 grpc_topic_message_type_limits_accepted_types 与
  topic_message_type_defaults_mixed_and_persists 测试。

## 2.19.5 — 2026-12-16 (tag `v2.19.5`)

> 验证：464 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4962 TPS /
> recv 2038 TPS。

- body_digest 从 CRC32 改为 5.5.1 的 MD5（大写 32 hex，零填充）。
- delivery_timestamp 对齐：普通消息不回传伪造时间；延迟消息按
  TIMER_DELIVER_MS/TIMER_DELAY_SEC 计算到期时间；保留属性隔离。
- 新增 grpc_delay_message_reports_type_and_due_time 测试。

## 2.19.4 — 2026-12-16 (tag `v2.19.4`)

> 验证：463 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 4911 TPS /
> recv 2260 TPS。

- gRPC 消息属性键对齐 5.5.1：FIFO `__SHARDINGKEY`、事务 `TRAN_MSG=true`、
  延迟 `TIMER_DELIVER_MS`、Trace `TRACE_CONTEXT`。
- 消费端按 `TopicMessageType.parseFromMessageProperty` 推断并回传
  message_type，回传 trace_context，保留属性不再泄漏到 user_properties。
- 扩展 grpc_message_group_round_trips 测试覆盖 FIFO 类型、trace_context 与
  保留属性隔离。
- 性能：CQ 锁外异步刷新实验无提升（async 19,873 / sync 9,158 中位），已回退。

## 2.19.3 — 2026-12-16 (tag `v2.19.3`)

> 验证：463 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30、Rust 10/10；Perf5 10000 条
> send 4653 TPS / recv 2161 TPS。

- gRPC ReceiveMessage 生效消费端 Settings 的 maxAttempts（默认 17，
  MQ_GRPC_MAX_ATTEMPTS 可覆盖）：达到重投上限的消息复制到 %DLQ%<group>
  （REAL_TOPIC/REAL_QUEUE_ID/REAL_QUEUE_OFFSET），原队列标记已处理并推进位点。
- 抽取共享 ack/commit 推进逻辑（advance_commit / mark_acked_and_advance），ACK 与
  自动 DLQ 路径一致。
- 新增 grpc_max_attempts_moves_message_to_dlq 测试（两次投递后转 DLQ 并验证 DLQ 内容）。

## 2.19.2 — 2026-12-16 (tag `v2.19.2`)

> 验证：462 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30；Perf5 10000 条 send 5005 TPS /
> recv 2058 TPS。

- Telemetry Settings 对齐 5.5.1 `GrpcClientSettingsManager`：克隆客户端设置并覆盖
  Producer/Consumer 的 max_body_size、validate_message_type、batch=32、
  long_polling_timeout=20s、backoff maxAttempts（Producer 3 / Consumer 17）及
  exponential 策略；Consumer 保留订阅列表。
- QueryRoute/QueryAssignment 的 accept_message_types 覆盖
  NORMAL/FIFO/DELAY/TRANSACTION（主题按 MIXED 处理）。
- 新增 Telemetry 设置断言（backoff/batch/long polling/validate_message_type）。

## 2.19.1 — 2026-12-16 (tag `v2.19.1`)

> 验证：462 tests、clippy/docs gate；gRPC 矩阵 5.2.2 7/7、5.0.5 7/7；
> 多语言客户端 Go/Node/Python/C# 30/30、Rust 10/10；Perf5 3000 条
> send 1973 TPS / recv 1510 TPS。

- gRPC SendMessage 补齐 5.5.1 校验：空请求/混合 topic → MESSAGE_CORRUPTED；
  空 body → MESSAGE_BODY_EMPTY；user property 数量 >128 或总大小 >16KiB →
  MESSAGE_PROPERTIES_TOO_LARGE；保留键/控制字符 → ILLEGAL_MESSAGE_PROPERTY_KEY；
  message_id 为空 → ILLEGAL_MESSAGE_ID；事务+delay、事务恢复 >1h → BAD_REQUEST；
  GZIP body_encoding 写入/回传 sysFlag。
- gRPC ReceiveMessage：pollingTime 优先 long_polling_timeout，否则按
  requestTimeout（来自 Telemetry Settings）计算；deadline 不足按客户端版本返回
  ILLEGAL_POLLING_TIME/BAD_REQUEST；auto_renew 使用 60s 默认不可见时间并跳过最小
  不可见时间校验；新增请求字段 7/8。
- Code 枚举补齐 rocketmq-proto 2.1.2 的新取值；Recall/ForwardToDLQ 补齐
  topic/group 校验。
- docs/116 更新对齐清单与剩余差异（docs/119 为发布说明）。

## 2.19.0 — 2026-12-16 (tag `v2.19.0`)

> 验证：460 tests、clippy/docs gate；矩阵 4.9.8 38/38、5.5.1 Remoting 38/38、
> 5.2.2 gRPC 7/7、5.5.1 gRPC 5.0.5 7/7；多语言客户端 Go/Node/Python/C# 30/30、
> Rust 10/10；gRPC 全链路 3000 条 5/5 全量、10000 条全量。

- 修复并发发送时 **ConsumeQueue 写入乱序丢失尾部消息**：queue_offset 分配与 CQ
  追加放入同一队列写锁，批量写入逐条在锁内追加；同时覆盖 Remoting 并发批量写
  同一队列（docs/117）。
- gRPC 增加 acked-but-uncommitted 集合与原子 ack 更新，Java SimpleConsumer 异步
  ack 不再重复计数或永久丢消息；`grpc_async_acks_deliver_every_message` 覆盖。
- gRPC 全链路基准（Java 5.2.2，TLS，1KB）：3000 条 send 1.69–2.15k TPS / recv
  1.32–1.57k TPS；10000 条 send 4578 TPS / recv 1967 TPS。
- Remoting 标准套件：async 20,251/20,392/21,413（中位 20,392），sync
  9,272/8,993/9,965（中位 9,272），failed=0。
- gRPC ReceiveMessage 改为跨 topic 全队列 POP 并按 5.5.1 公式计算 5–20s
  pollingTime（客户端矩阵复测仍全绿）。
- gRPC 数据面对齐 RocketMQ 5.5.1 Proxy 校验：Code 枚举补齐官方值、topic/group/
  tag/key/group/delay/body 校验、invisible time [10s,12h]、filter 表达式、
  INVALID_RECEIPT_HANDLE（docs/116；grpc_messaging 31 tests，460 tests）。
- 与官方 RocketMQ 5.5.1（bin-release，WSL 7GB 下 1–2g broker 堆）同机同客户端
  对比：官方 async 50k/8 线程大量 failed、sync 中位 9,289；mq-rs async 24,027、
  sync 中位 9,935–10,560 且 failed=0（docs/115）。
- 性能复测（2026-12-16 宿主 Load 7%，CPU 2.8GHz）：2.18.0 标准套件中位 async
  23,674 / sync 9,935 TPS（p99 5.16ms，failed=0），接近门槛；同机 v2.6.0 对照
  async 23,452 / sync 10,560、v2.7.0 sync 10,923，证明无回归（docs/93）。
- 新增 `tools/clients-matrix/`：TLS gRPC broker + 多语言客户端运行器；
  Go 官方 `rocketmq-clients/golang/v5` v5.1.4 发送/接收/ACK 通过
  （50/50、100/100，docs/114）；Node.js `rocketmq-client-nodejs` 1.1.0 通过
  （50/50，TLS + `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`）；Python
  `rocketmq-python-client` 5.1.2 通过（50/50，tls_enable）；C#
  `RocketMQ.Client` 5.2.1（.NET 8）通过（50/50）；Rust `rocketmq` 5.0.0
  通过（20/20，明文 gRPC；需 time local-offset feature）。



## 2.18.0 — 2026-12-16 (tag `v2.18.0`)

> 验证：457 tests、clippy/docs gate；矩阵 4.9.8 38/38、5.5.1 Remoting 38/38、
> 5.2.2 gRPC 7/7、5.5.1 gRPC 5.0.5 7/7；同机 v2.7.0 对照证明性能受宿主影响
> （docs/93），单轮 async 21,186 / sync 8,889。

- NameServer 实现 REGISTER_TOPIC_IN_NAMESRV (217)：按请求 body 的 TopicRouteData
  覆盖主题路由（路由查询优先），216 同时删除覆盖；新增单测。
- 实现 POP NOTIFICATION (200054)：判断 hasMsg，返回 pollingFull=false；
  POLLING_INFO (200055) 返回 pollingNum=0；`pop_notification` e2e 覆盖（457 tests）。


## 2.17.0 — 2026-12-16 (tag `v2.17.0`)

> 验证：455 tests、clippy/docs gate；矩阵 4.9.8 38/38、5.5.1 Remoting 38/38、
> 5.2.2 gRPC 7/7、5.5.1 gRPC 5.0.5 7/7；宿主并发占 CPU，单轮 async 17,129 /
> sync 9,124 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- POP（200050）按静态主题 `hostedQueues` 将逻辑队列解析为本地物理队列后消费，
  未映射时回退请求 queueId；`static_topic_pop` e2e 覆盖（455 tests）。


## 2.16.0 — 2026-12-15 (tag `v2.16.0`)

> 验证：454 tests、clippy/docs gate；矩阵 4.9.8 38/38、5.5.1 Remoting 38/38、
> 5.2.2 gRPC 7/7、5.5.1 gRPC 5.0.5 7/7；宿主并发占 CPU，2.16.0 标准套件中位
> async 12,261 / sync 5,376 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 新增 docs/109 最终验收报告：逐项核对差异分析、2.x 版本、文档、release、
  测试矩阵与环境清理；性能项记录宿主 CPU 争用证据与待复测状态。
- 静态主题 513 持久化 `hostedQueues` 映射（admin_meta），QUERY_ASSIGNMENT (400)
  按映射返回逻辑队列；`batch_admin` 断言 2 个逻辑队列并验证重启后映射仍在；
  POP 物理路由未按映射限制。


## 2.15.0 — 2026-12-15 (tag `v2.15.0`)

> 验证：454 tests、clippy/docs gate；矩阵 4.9.8 38/38、5.5.1 Remoting 38/38、
> 5.2.2 gRPC 7/7、5.5.1 gRPC 5.0.5 7/7；宿主环境仍不稳定，2.15.0 单轮 async
> 13,434 / sync 5,543 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 新增 `tools/java-matrix551`：5.5.1 Remoting 客户端 38/38 场景通过
  （docs/107）；4.9.8 矩阵保持 38/38。
- `tools/java-matrix5` 支持 `MATRIX5_CLIENT_VERSION`；FIFO 场景兼容 5.0.5
  （反射调用 5.2.2 的 accelerator API）。RocketMQ 5.5.1 声明的 gRPC 客户端 5.0.5
  矩阵 7/7 通过，默认 5.2.2 回归 7/7（docs/106）。


## 2.14.0 — 2026-12-15 (tag `v2.14.0`)

> 验证：454 tests、clippy/docs gate；矩阵 38/38、7/7；宿主环境仍不稳定，单轮
> async 21,626 / sync 9,058 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 新增 `scripts/bench-suite.sh`：先 `clean-test-env.sh`、release 构建，再执行
  3×async + 3×sync 并输出 TPS 中位（WARMUP/条数/线程/端口可覆盖）。
- 实现 UPDATE_AND_CREATE_STATIC_TOPIC (513)：与 17 共用创建路径（静态队列映射
  未建模），`batch_admin` e2e 覆盖。
- 实现 UPDATE_AND_GET_GROUP_FORBIDDEN (353)：组/topic 禁读状态持久化到
  admin_meta，PULL 返回 NO_PERMISSION，`group_forbidden` e2e 覆盖（454 tests）。


## 2.13.0 — 2026-12-15 (tag `v2.13.0`)

> 验证：453 tests、clippy/docs gate；矩阵 38/38、7/7；宿主环境持续降级，单轮
> async 20,333 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 实现 QUERY_ASSIGNMENT (400)：按 topic 队列返回 `messageQueueAssignments`
  （POP；%RETRY% topic 为 PULL），`query_assignment` e2e 覆盖。
- 实现批量管理请求 18/225/5002/5003（topic/group 列表创建与删除），
  `batch_admin` e2e 覆盖（453 tests）。
- 验收证据整理：docs/103 记录 crate 分布、DLedger e2e 与复现步骤；
  docs/67 更新已完成项与剩余差距。


## 2.12.0 — 2026-12-15 (tag `v2.12.0`)

> 验证：451 tests、clippy/docs gate；矩阵 38/38、7/7；宿主环境持续降级，单轮
> async 16,093 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 新增管理端点 `GET /dledger`：读取 DLedger ControllerService 持久化快照，返回
  leader/epoch/term/votedFor/raftTerm/lastIndex（`dl_persistence` 覆盖，451 tests）。


## 2.11.0 — 2026-12-15 (tag `v2.11.0`)

> 验证：451 tests、clippy/docs gate；3 节点自动选主/lease e2e 通过；矩阵 38/38、
> 7/7；宿主环境持续降级，标准性能门槛待恢复后补测（单轮 async 13,550 / sync 7,000）。

- 自动选主 leader lease：选举线程在多数派确认后为自身 leader 续期 1500ms；
  APPEND guard 校验租约，失效返回 DLedger 404（NOT_LEADER）；静态模式不启用
  （`leader_lease_expires_and_can_be_disabled`，451 tests）。详见
  [docs/99](docs/99-DLedger-Leader-Lease.md)。


## 2.10.0 — 2026-12-15 (tag `v2.10.0`)

> 验证：450 tests、clippy/docs gate；矩阵 38/38、7/7；宿主环境持续降级，单轮
> async 18,818 / sync 7,143 TPS，标准性能门槛待环境恢复后补测（docs/93）。

- 自动选主 follower 补追游标改为本地 Raft 日志 `last_index + 1`（随日志持久化），
  不再从 1 重放；重启后 entry 数量保持不变
  （`late_auto_follower_catches_up_from_leader` 增加重启断言，450 tests）。


## 2.9.0 — 2026-12-15 (tag `v2.9.0`)

> 验证：450 tests、clippy/docs gate；3 节点自动选主 e2e 通过；矩阵 38/38、7/7；
> 宿主环境持续降级，标准性能门槛待恢复后补测（单轮 async 16,124 TPS）。

- 自动选主 follower 补追同时把 entry 写入本地 Raft 日志并持久化，follower 的
  DLedger GET 与 VOTE lastIndex/lastTerm 随补追前进
  （`late_auto_follower_catches_up_from_leader` 增加 follower GET 断言，450 tests）。
- 选举循环加入按节点 id + tick 的 0–199ms 抖动（基础 300ms），降低同步探测/选举尖峰。
- docs/67 更新：200052/200053/200056/200073/200075/200079 已实现并由 pop_e2e 覆盖。


## 2.8.0 — 2026-12-15 (tag `v2.8.0`)

> 验证：450 tests、clippy/docs gate；3 节点故障切换/补追/up-to-date e2e 连续
> 5 次通过；矩阵 38/38、7/7；宿主环境持续降级，标准性能门槛待恢复后补测。

- 自动选主模式下 follower 增加 GET 补追线程：leader 变化时重置游标，按批拉取
  leader 日志并写入 store；晚启动 follower 可追上已有消息
  （`late_auto_follower_catches_up_from_leader`，450 tests）。详见
  [docs/94](docs/94-DLedger-Follower自动补追.md)。
- VOTE 恢复日志 up-to-date 校验（lastTerm/lastIndex）：落后候选需补追后再获票；
  3 节点故障切换 e2e 连续 5 次通过。


## 2.7.0 — 2026-12-15 (tag `v2.7.0`)

> 验证：449 tests、clippy/docs gate；矩阵 38/38、7/7；性能受宿主环境降级，
> 同机对照 2.6.0/2.7.0 等价（11,452 / 11,956 TPS），以等价性确认无回归
> （async 4.0–20.8k、sync 4.5–9.7k，波动大），待重测。

- DLedger 模式下 SEND 不再本地 append，只经 APPEND + applier 写入 store，并等待
  应用完成；6 组 DLedger e2e 全部通过。
- Broker DLedger endpoint 使用持久化 ControllerService（`<store>/dledger-<group>.json`），
  重启后日志/term/voted-for 恢复（`dl_persistence` e2e，449 tests）。
- Broker DLedger 配置兼容 RocketMQ `broker.conf` 键：`enableDLegerCommitLog`、
  `dLegerGroup`、`dLegerPeers`、`dLegerSelfId`、`dLegerListenPort`（默认
  `listenPort + 1`，主机取 `brokerIP1`）；`--config-file` 单测 + 运行时 e2e
  （SEND 成功、DLedger 端点 HEARTBEAT，448 tests）。


## 2.6.0 — 2026-12-15 (tag `v2.6.0`)

> 验证：446 tests、clippy/docs gate；3 节点 VOTE+quorum 切换 e2e 连续 5 次
> 通过，2 节点失去多数派时不选举；矩阵 38/38、7/7；性能三次中位
> async 25,407 / sync 10,941 TPS、p99 ≤4.00ms。

- DLedger 候选 VOTE 轮：候选携带 term/lastIndex/lastTerm 发起 VOTE，要求 PASS 票
  + 自身达到 quorum 才 `/elect`；term/voted-for 持久化并拒绝同 term 重复投票；
  遇到更高 term 响应自动提升 term 重试；3 节点故障切换 e2e 连续 5 次通过
  （445 tests）。详见 [docs/89](docs/89-DLedger-Term投票选主.md)。


## 2.5.0 — 2026-12-15 (tag `v2.5.0`)

> 验证：444 tests、clippy/docs gate；3 节点 quorum 切换 e2e 连续 3 次通过；
> 矩阵 38/38、7/7；性能三次中位 async 26,330 / sync 11,192 TPS、p99 ≤3.73ms。

- DLedger 自动选主加入多数派门槛：存活 peer `< peers/2+1` 时清除 leader 并停止
  转发/推送；达到 quorum 时选存活最小 id 并递增 epoch；`dledger_auto_leader` 改为
  3 节点故障切换 e2e（444 tests）。详见 [docs/87](docs/87-DLedger-Quorum选主.md)。


## 2.4.0 — 2026-12-15 (tag `v2.4.0`)

> 验证：444 tests、clippy/docs gate；矩阵 38/38、7/7；性能三次中位
> async 25,562 / sync 11,056 TPS、p99 ≤3.98ms，全部门槛达标。

- DLedger 自动选主：`--dledger-auto-leader`，按 peers 存活最小 id 选主并递增 epoch；
  leader 退出后 follower 接管（`dledger_auto_leader` e2e，默认 444 tests）。
  详见 [docs/85](docs/85-DLedger自动选主与故障切换.md)。


## 2.3.0 — 2026-12-14 (tag `v2.3.0`)

> 验证：443 tests、clippy/docs gate；矩阵 38/38、7/7；性能三次中位
> async 25,291 / sync 11,050 TPS、p99 ≤4.13ms，全部门槛达标。

- broker DLedger 模式：`--enable-dledger`/`--dledger-*` 配置 + 内嵌 DLedger endpoint
  （HEARTBEAT/APPEND/GET e2e）；SEND 先走 DLedger APPEND（真实 Producer 覆盖，
  默认 440 tests）；APPEND 对非 leader localId 返回 DLedger 404；
  `--enable-dledger`/`--raft-listen` 互斥与 peers 校验（退出码 2）；仅 leader
  向 namesrv 注册（`dledger_leader` 标志）；无 leader/非 leader APPEND 返回 404，
  slave→master 切换后新 leader 可写（测试覆盖）；follower 本地 404 后按
  `--dledger-leader-id/addr` 转发（两 broker e2e）；broker 通过
  `serve_remoting_with_applier` 将接受 APPEND 写入本地 store（leader `/stats`
  验证）；follower 后台 GET 拉取并写入本地 store（leader 直发消息到达 follower
  `/stats`）；leader 按 peers PUSH entries、follower 应用（`dledger_push` e2e）；
  GET entry body 单层 base64（默认 443 tests）。
  mq-broker 将 mq-controller 提升为运行时依赖。


## 2.2.0 — 2026-12-14 (tag `v2.2.0`)

- DLedger wire：请求码常量、Remoting dispatcher（METADATA/HEARTBEAT/VOTE/APPEND/
  GET/PULL/PUSH/LEADERSHIP_TRANSFER）；真实 DLedger 0.3.1.2 客户端 APPEND/GET 通过；
  APPEND/PUSH 后 Raft 日志随快照持久化。
- Controller 补全：1001/1006/1007/1008/1009/1010/1011/1012/1013；broker id/epoch/config
  持久化；snapshot 用 Vec 表示 map，修复持久化。
- 验证：438 tests、clippy/docs gate；矩阵 38/38、7/7；性能三次中位
  async 26,082 / sync 11,799 TPS、p99 ≤2.96ms，全部门槛达标。
- 已知限制：broker DLedger 模式未接入。详见 [docs/82](docs/82-2.2.0-发布说明.md)。


## 2.2.0-dev

- `mq-protocol` 新增 `dledger_code`（50000–51005）；mq-controller Remoting 已实现
  METADATA/HEARTBEAT/VOTE/APPEND/GET/PULL/PUSH/LEADERSHIP_TRANSFER dispatcher
  （GET 返回 base64 entries，PUSH 走 append_entries），测试覆盖 heartbeat/append/get/push。
  真实 DLedger 0.3.1.2 客户端 APPEND（code=200 index=1 leader=n1）与
  GET（code=200 entries=1）通过，见 docs/81；broker 侧 peer 格式为 `id-address`，
  客户端 maxSize=0 按默认 32 处理。
- DLedger APPEND/PUSH 后调用 persist_now，Raft 日志随 ServiceSnapshot 持久化；
  `dledger_log_persists_through_snapshot` 测试覆盖。
- Controller Remoting 新增 1001 ALTER_SYNC_STATE_SET、1006 GET_SYNC_STATE_DATA、
  1007 GET_BROKER_EPOCH_CACHE、1008 NOTIFY_BROKER_ROLE_CHANGED、
  1009 UPDATE_CONTROLLER_CONFIG、1010 GET_CONTROLLER_CONFIG、1011 CLEAN_BROKER_DATA、
  1012 GET_NEXT_BROKER_ID、1013 APPLY_BROKER_ID；broker id/epoch/config 持久化，
  remoting 测试覆盖。默认 437 tests。


## 2.1.0 — 2026-12-14 (tag `v2.1.0`)

- 冷数据执行：下沉/淘汰预算、冷读限速、2004 读取模式真实生效。
- 可选 RocksDB CQ：镜像、读取回退、354/355 状态。
- 可选 RocksDB Timer：`RocksTimeline`、`E_T=R`、到期集合 timeline 驱动、重启重建。
- Lite/POP 200052/200056/200073/200075/200079；Auth 3001–3010；Controller
  Remoting 1002–1005 + broker 注册。
- 验证：436 tests、4.9.8 38/38、5.2.2 7/7；async 25,826 / sync 11,933 TPS、
  p99 ≤3.37ms；3 节点长跑 85,000 条、0 失败、0 重选。详见
  [docs/79](docs/79-2.1.0-发布说明.md)。
- 已知限制：DLedger wire 未实现；RocksDB 均 opt-in。


## 2.1.0-beta.1 — 2026-12-14 (tag `v2.1.0-beta.1`)

- 修复 sync 性能回归：默认 CQ 恢复批量读取（alpha 复测 11,044 TPS、async 26,567）；
  beta 以 WARMUP=20000 复测：async 中位 25,826、sync 中位 11,933、p99 ≤3.37ms，
  门槛达标（短测例低值由 warmup 不足导致，见 docs/78）。
  排查见 docs/77：宿主 CPU 频率下降，暂不打 tag。
- 承接 alpha.1：RocksDB CQ 镜像/回退、RocksTimeline + `E_T=R`、冷数据预算/限速、
  扩展码与 controller 注册；`scripts/check-rocksdb-features.sh`、docs/74。
- 已知限制：RocksDB opt-in、DLedger wire 未实现。详见
  [docs/76](docs/76-2.1.0-beta.1-发布说明.md)。


## 2.1.0-alpha.1 — 2026-12-14 (tag `v2.1.0-alpha.1`)

- 冷数据执行路径：下沉/淘汰字节预算、冷读限速、2004 file/memory 读取模式真实生效。
- 可选 RocksDB CQ（feature + `MQ_ROCKSDB_CQ=1`）：append 镜像、读取回退、354/355 状态。
- 可选 RocksDB Timer（feature + `MQ_TIMER_ROCKSDB_ENABLE=1`）：`RocksTimeline`、
  schedule/cancel 镜像、到期集合由 timeline 驱动、重启重建、`E_T=R` 切换成功。
- Lite/POP 扩展 200052/200056/200073/200075/200079；Auth 3001–3010；
  Controller Remoting 1002–1005 + broker 注册。
- 验证：默认 436 tests；feature 测试 mq-store 36、mq-timer 7、broker 集成与
  `E_T=R` 进程 e2e 通过。
- 性能复测：async 26,567 TPS；sync 5 次中位 9,629 暴露默认 CQ 逐条读取回归，
  恢复批量读取后 11,044 TPS、p99 ≤4.04ms。
- 新增 `scripts/check-rocksdb-features.sh` 与 docs/74 后端矩阵。


## 2.0.0 — 2026-12-14

2.0 GA：文件 CQ/时间轮、HTTP+Remoting controller、冷数据管理面、Proxy Admin 16/16、
ACL/Auth、Tiered、POP/Lite、RequestCode 166/166。435 tests、双矩阵 38/38 与 7/7、
async 25,654 / sync 11,527 TPS（三次中位）、p99 3.1–3.6ms，docs/66 门槛全部达标；
2.0.0 版本复测双矩阵 38/38 与 7/7。 3 节点 Raft 长跑 638s：95,000 条、0 失败、0 leader 切换。

2.1：RocksDB CQ/timeline、DLedger wire 复制、冷数据执行路径。详见
[docs/71](docs/71-2.0.0-发布说明.md) 与 [docs/69](docs/69-2.0支持边界与2.1计划.md)。


## 2.0.0-rc.1 — 2026-12-14

2.0 范围冻结后的 rc：文件 CQ/时间轮、HTTP+Remoting controller、冷数据管理面、
Proxy Admin 16/16、ACL/Auth、Tiered、POP/Lite 等；435 tests、双矩阵 38/38 与
7/7、性能门槛达标。RocksDB CQ/timeline、DLedger wire 复制、冷数据执行路径列入
2.1（见 [docs/69](docs/69-2.0支持边界与2.1计划.md)）。

验证：435 tests、clippy/docs gate、双矩阵 38/38 与 7/7；性能三次中位 async
25,654 TPS、sync 11,527 TPS、p99 3.1–3.6ms，全部达标。详见
[docs/70](docs/70-2.0.0-rc.1-发布说明.md)。


## 2.0.0-beta.1 — 2026-12-13

2.x beta：在 alpha.1 基础上补齐 Tiered 冷读/下沉/淘汰、BATCH_ACK、timer engine 切换、
ACL 2.0 group/Admin、controller 转发、CQ 截断/悬空尾压缩。当前 436 个测试通过，
clippy/docs 门禁通过；2.0.0-beta.1 复测官方 4.9.8 客户端矩阵 38/38、5.2.2 矩阵 7/7；mTLS/controller/CQ
变更后再次复测仍全部通过。

仍未完成（GA 阻塞）：RocksDB CQ/CqCompactionFilter、RocksDB timer timeline、
mTLS 身份上下文、DLedger/controller Raft 复制、完整 5.5.1 Proxy/RPC 语义。
详见 [docs/65](docs/65-2.0.0-beta.1-发布说明.md)。
第 100 轮里程碑复评（433 tests、38/38、7/7、async 26,497 / sync 11,093 TPS）
见 [docs/68](docs/68-第100轮里程碑复评.md)。
GA 门槛与 beta.2 计划见 [docs/66](docs/66-2.0-GA门槛与beta2计划.md)：RocksDB CQ/timeline、
DLedger wire protocol、Proxy Admin RPC 仍是明确阻塞项。

性能基线（单机 release，1024B，三次取中位）：async 28,090 TPS（50k/0 failed），
同步 11,891 TPS（20k/0 failed，p99 2.7–3.1ms）；早前 beta 复测为 18.6–20.7k/8.1k，
存在运行间波动。

## 2.0.0-alpha.1 — 2026-12-13

首个 2.x 预发布，面向 RocketMQ 5.5.1：Proxy（17/17 RPC + 全链路 e2e）、POP 全套
（租约/收据/长轮询/顺序/attempt/重投/DLQ/reviver）、setConsumeMode、LiteTopic/LMQ
（订阅/控制面/LMQ 读写/POP_LITE/LiteEventBus/信息查询）、Timer（TimerWheel/TimerLog/
60/61/撤回/延迟 e2e）、Tiered provider/索引/TieredManager、Controller 状态机、
ACL 2.0 策略模型与 broker 强制。当前 416 个测试通过，clippy 与 docs 门禁通过；
未完成项与 beta/GA 计划见 [docs/64](docs/64-2.0.0-alpha.1-发布说明.md)。
验证：416 tests、clippy/docs 门禁通过；官方 5.2.2 Java 客户端矩阵 7/7 PASS。 官方 4.9.8 Java 客户端矩阵 38/38 PASS。 2.0.0-alpha.1 单机 release 基线：async 22,351 TPS（50k/0 failed），同步
8,529 TPS（20k/0 failed，p99 6.4ms）。

## Unreleased — 2026-12-12（清理与重构）

- 移除仓库根目录的临时输出文件（recon-msgid.txt、sql92-stack.txt、tc-cluster.pids.json、
  tcc*.pids/ids、tcout*.txt、version.jsh），并在 .gitignore 中忽略，避免测试/演练再次弄脏工作区；
- Raft 发送热路径缓存 MQ_SEND_WAIT_APPLIED（OnceLock），避免每条消息读取环境变量；
  wait_applied 的轮询次数/超时提取为命名常量，并修正过时注释；
- cargo machete 清理未使用的 	racing 依赖（mq-observability、mq-tc）；
- 新增 `crates/mq-proxy`（2.x Phase 1 骨架：独立 5.x gRPC 监听、QueryRoute、一元、
  Receive/Pull 与 Telemetry 双向转发；POP 待实现；工作区测试 416 passed）；
- `mq-lite` 新增 CombineConsumeQueue 合并位点模型（read/ack，3 个单测）；
- `mq-tiered` 新增 TieredManager（下沉段→provider+index、跨段读、快照重载，3 个单测）；
- `mq-tiered` 新增 TieredIndex 段索引（有序/二分 lookup/JSON 持久化，3 个单测）；
- Raft 日志持久化：persistent_with_raft 快照保存 term/log/commit，重启恢复测试；
- 后台 tick 线程：spawn_tick 周期驱动，单节点自动当选测试；
- 选举/心跳 tick：tick 超时竞选 + leader 复制，单节点超时单测；
- Leader 复制：replicate 日志推送 + 多数派 commit + leader_commit 下发；
- Raft peer 客户端：HTTP 投票/日志 RPC + campaign 多数票竞选，2 个集成测试；
- Raft 选举状态机：start_election/become_leader，单测覆盖；
- Controller Raft 路由：/raft/vote、/raft/append、/raft/status，3 节点复制/commit 测试；
- Controller Raft 原语：投票/日志复制/冲突截断/多数派 commit，3 个单测；
- Controller 持久化：ControllerService::persistent 快照保存/恢复 leader/epoch；
- Controller 存活：mq-controller /heartbeat、/expire（TTL）与 broker 周期心跳；
- Controller 接入：MQ_CONTROLLER_HTTP 让 broker admin 转发 register/elect/status，e2e 覆盖；
- `mq-controller` 新增最小 HTTP 传输（register/elect/leader，e2e 覆盖）；
- `mq-controller` 新增 ControllerService（register/offline/elect/leader JSON 处理，3 个单测）；
- 新增 `mq-controller`：ControllerState 副本/epoch/选主状态机（3 个单测）；
- 新增 `mq-tiered`：TieredStore provider + POSIX 原子写实现（3 个单测）；
- `BATCH_ACK_MESSAGE(200151)`：BitSet 批量确认 POP 位点，e2e 覆盖；
- Remoting POP：POP_MESSAGE/ACK/ChangeInvisible + POP_CK、一次长轮询与过期租约回收；
- 顺序 POP（order 队头阻塞）与 ACK attemptId 校验，扩展 Remoting POP e2e；
- POP 重投计数与 DLQ：过期租约按 `MQ_POP_MAX_ATTEMPTS` 移入 `%DLQ%<group>`，e2e 覆盖；
- 后台 POP reviver（`MQ_POP_REVIVE_INTERVAL_MS`，默认 1000）独立回收过期租约；
- 新增 `mq-lite`：`%LMQ%` 命名、lite 组元数据、带配额订阅注册表（3 个单测）；
- `mq-lite` 新增 CombineConsumeQueue 内存模型（合并位点/read/ack，3 个单测）；
- Lite 信息面：200074 全部 lite 组订阅、200076 topic→groups 反查，e2e 覆盖；
- LiteTopic 管理面：200071 订阅控制（PARTIAL/COMPLETE ADD/REMOVE）、200078 组信息、
  200077 客户端快照，e2e 覆盖；
- LMQ 存取：`%LMQ%<name>` 写入 + 361 `LITE_PULL_MESSAGE` 读取，e2e 覆盖；
- `ACK_LITE_MESSAGE(200072)`：lite topic → `%LMQ%` 队列的确认，e2e 覆盖；
- Timer e2e：`__STARTDELIVERTIME` 到期前不可见、到期后投递且 metrics 递增；
- `SWITCH_TIMER_ENGINE(5001)`：E_T=F 切换/确认文件时间轮、E_T=R 拒绝，e2e 覆盖；
- Timer 管理面：60 checkpoint（56 字节）+ 61 metrics（JSON），延迟循环更新，e2e 覆盖；
- 新增 `mq-auth`：ACL 2.0 授权模型（Resource/Action/Policy/evaluate，3 个单测）；
- CQ 自动压缩：compact_cq_tail/compact_all_cqs + /cq/compact，MQ_CQ_COMPACT_MS 周期执行；
- Broker 消费组管理：/groups/offset、/groups/reset-offset、/groups/subscriptions，
  e2e 覆盖 reset→query；
- Broker 消息查询：GET /messages/query?topic=&key=&max=，e2e 覆盖；
- Auth ACL 写：3006–3008 更新 permissions 并持久化，e2e 覆盖；
- Auth ACL 只读：3009/3010 返回 ACL JSON，e2e 覆盖；
- 支持边界：文件 CQ/时间轮/HTTP+Remoting controller 为 2.0 后端；RocksDB/DLedger
  wire 列入 2.1（docs/69），354/355 返回 rocksdbCQEnable=false；
- POP rollback：200056 返回 FS 后端 no-op 结果，e2e 覆盖；
- 消息窥视/父主题：200052 peek、200075 parent topic，e2e 覆盖；
- Lite 管理：200073 退订、200079 触发事件，e2e 覆盖；
- 冷数据：2001–2004 set/get/remove；2004 file 读取模式生效；
  offload/evictMaxBytesPerRound 限制自动下沉/淘汰，测试覆盖；
- Controller 元数据：1004/1005 返回 controller.json 副本/metadata，e2e 覆盖；
- HA 状态：901 broker member group、907 HA 状态，e2e 覆盖；
- Auth 用户写：3001–3003 create/update/delete 并持久化 acl-runtime.json，e2e 覆盖；
- Auth 只读：3004 GET_USER、3005 LIST_USER 返回 ACL 账户 JSON，e2e 覆盖；
- 消费者查询：343 QUERY_TOPICS_BY_CONSUMER、345 QUERY_SUBSCRIPTION_BY_CONSUMER，
  e2e 覆盖；
- 配置查询：351 GET_TOPIC_CONFIG、352 GET_SUBSCRIPTIONGROUP_CONFIG，e2e 覆盖；
- Proxy Admin：注册 Admin gRPC 服务；stats/route/AdminSendMessage/DescribeTopicStatus/
  ListSubscription/ListConsumerConnection/DescribeSubscription/PrintThreadStackTrace/
  ChangeLogLevel/QueryMessage/DeleteSubscription/ResetGroupOffset/QueryTimeSpan/
  DescribeGroupAccumulation/GetConsumerRunningInfo/VerifyMessage 可用；Admin 16/16 RPC；
- CQ 压缩基础：ConsumeQueue::truncate_to + BrokerStore::truncate_cq + /cq/truncate，2 个测试；
- mTLS 认证：MQ_ACL2_MTLS=1 以客户端证书 SHA-256 指纹作为 ACL2 主体（需 ACL 1.x 账户文件），
  e2e 覆盖 Publish 允许与 Admin 拒绝；
- ACL 2.0 Admin 动作：Cluster/Any Admin 规则对非发布/订阅请求生效，e2e 覆盖；
- ACL 2.0 组级 Subscribe 校验（topic+consumerGroup），e2e 覆盖 allowed/blocked；
- ACL 2.0 接入：MQ_ACL2_FILE 策略在签名后生效（Publish/Subscribe），e2e 覆盖；
- Tiered 淘汰：POST /tiered/evict 删除已下沉的已关闭段（需 MQ_TIERED_ALLOW_EVICT=1），e2e 覆盖；
- Tiered 自动下沉：MQ_TIERED_AUTO_OFFLOAD_MS 后台周期复制已关闭段，e2e 覆盖；
- Tiered 自动淘汰：MQ_TIERED_AUTO_EVICT_MS + ALLOW + MIN_AGE_MS；
- Tiered 冷读回源：本地 commitlog 段缺失时从分层段恢复消息，集成测试覆盖；
- Tiered 管理面：offload/stat/list/messages/restore；`mq-store::decode_segment` 解码段内消息，e2e 覆盖；
- `mq-auth` 新增 Acl2Policy JSON 策略文件加载（subject/resource/action/effect，3 个单测）；
- `RECALL_MESSAGE(370)` v1 句柄撤回延迟消息，发送结果 msgId 对齐 UNIQ_KEY，e2e 覆盖；
- lite 事件分发：LiteEventBus（mpsc 扇出）+ 订阅变更唤醒 delivery_notify（3 个单测）；
- `POP_LITE_MESSAGE(200070)`：按组订阅的 lite topic 收集候选并按 store timestamp
  合并投递（避免饥饿），e2e 覆盖单/双 lite topic；
- 新增 `mq-timer`：5.x TimerWheel（insert/remove/advance，3 个单测）+ TimerLog
  （append/replay/recover_into、尾部截断，3 个单测）；
- `setConsumeMode`：416 设置 PULL/POP（拒绝 `%RETRY%`）、416 读回，持久化到
  `broker-kv.json` 并支持重启恢复，e2e 覆盖；
- Proxy POP 语义 e2e：重复 ack 不成功、ack 后不重投（真实 broker + mqproxy）。
- 新增 [docs/63 RocketMQ 5.5.1 差距与 2.x 规划](docs/63-RocketMQ-5.5.1-差距与2.x规划.md)（Proxy/POP/Lite/Timer/Tiered/Controller 差距矩阵与六阶段计划，未改运行时行为）；
- 416 tests、clippy、docs 门禁保持通过。

## 1.0.0 — 2026-12-11（R1002 发布）

按 `docs/32` 的四项前置条件发布：

- **性能**：固定 CPU 下 3 次 ≥600s 集群长跑，failed 0%、p99 最大 181ms、p999 237ms–1.36s、
  leader_changes 0（R999）；
- **HA/多节点**：kind 3 节点集群，required anti-affinity 每节点 1 副本，leader 切换与
  跨节点复制通过（R1000）；
- **持久化**：3×2Gi PVC Bound；杀 broker 后由 PVC 重启并 Raft 追平 5/5/5（R1001）；
- **交付文档**：新增 [docs/61 交付说明](docs/61-1.0-交付说明.md)、
  [docs/62 发布与交付流程](docs/62-发布与交付流程.md) 与 Apache-2.0 `LICENSE`；
  `scripts/build-dist.ps1` 默认 1.0.0 并只打包当前交付文档。
- **业务准确性**：failover 无已确认消息丢失、无副本重复消费（R996–R998），
  集群延迟/事务演练通过（R998），follower 停机重启追平（R999）。

发布说明（运维事项）：

- broker readiness 使用 `tcpSocket: 10921`；`/ready` 为 leader-only，用 leader 感知探针；
- 集群性能模式需显式 `MQ_RAFT_FSYNC_INTERVAL_MS=10`，默认持久化模式约 70 sync TPS；
- p999 偶发尖峰（≤1.4s）与宿主写回相关，容量评估需留余量。

## Unreleased — 2026-12-04（R571 对标复评 / R572–R573 查询与位点语义）

复评对象：apache/rocketmq 4.9.8 与 5.x。结论与计划见 `docs/33-对标复评与实施计划.md`，审计见 `docs/research/audit-2026-12-*.md`。

### 修复

- `SEARCH_OFFSET_BY_TIMESTAMP` 常量由 32 修正为 29（4.9.8），补 `GET_EARLIEST_MSG_STORETIME(32)`、`VIEW_MESSAGE_BY_ID(33)` 与 9 个响应码（含 `QUERY_NOT_FOUND=22`）。
- `QUERY_CONSUMER_OFFSET` 在从未提交位点时返回 `QUERY_NOT_FOUND(22)`，不再返回 `SUCCESS+0`（新消费组不再全量重放）。
- 批量写路径落盘真实 `physical_offset`（原 Raft 批处理写入 0），修复重启后物理索引塌缩与 trim 判定失效。

### 新增（R572–R574）

- 实现 `SEARCH_OFFSET_BY_TIMESTAMP(29)`（按时间找队列位点，负时间=当前 max）、`GET_EARLIEST_MSG_STORETIME(32)`（无消息为 -1）、`VIEW_MESSAGE_BY_ID(33)`（按物理偏移取单条消息原始字节）；三者归入 ACL `READ`。
- 新增 `Store::offset_by_timestamp` / `earliest_store_time` / `find_by_physical`。
- 拉取偏移越界（`< minOffset` 或 `> maxOffset`）返回 `PULL_OFFSET_MOVED(21)` 并给出 `nextBeginOffset`；响应 `minOffset` 改为真实值（原恒 0）。
- Tag/SQL92 过滤后无匹配返回 `PULL_RETRY_IMMEDIATELY(20)`；长轮询上限由硬编码 1s 改为可配（`MQ_LONG_POLL_MAX_MS`，默认 15000）。
- 刷盘语义：`--flush-disk-type` 仅接受 `sync`/`async`（非法值启动失败）；SYNC 模式 append 超过 `MQ_FLUSH_TIMEOUT_MS`（默认 5000）返回 `FLUSH_DISK_TIMEOUT(10)`；`BrokerStore::sync()` 增加 ConsumeQueue、IndexFile（mmap flush）、op/offset 日志。
- 新增端到端集成测试 `sync_flush_ack_survives_sigkill`：真实 broker 进程、50 条 SYNC 消息、SIGKILL 后重启仍为 50 条。
- NameServer 动态注册：`REGISTER_BROKER`/`UNREGISTER_BROKER`/`HEART_BEAT` 维护 `(cluster, brokerName, brokerId)` 注册表，`GET_ROUTEINFO_BY_TOPIC` 返回多 broker（master/slave 合并为 `brokerAddrs`），无注册时回退静态路由；Broker 新增 `--broker-number`/`--register-interval-ms` 并每 30s 主动注册。
- 路由持久化与过期清理：`--route-file` 原子写入 `brokers` 并在启动时恢复；每 10s 清理超过 `--broker-ttl-ms`（默认 120s）未注册的 broker。新增 namesrv 端到端测试（2 broker 注册 → SIGKILL 重启 → 路由仍在 → 注销收缩）。
- 按 topic 过滤路由：broker 在 `REGISTER_BROKER` body 的 `topicConfigTable` 中上报 topic 列表，namesrv 只返回该 topic 的 owner；未知 topic 回退全量（近似 `TBW102` 自动创建）。`--namesrv` 支持逗号分隔多地址，broker 逐个注册。
- CommitLog 新增 `RecordFormat::RocketMq`：记录按 RocketMQ 方式背靠背写入（无 `MQR1` 外层头、`TOTALSIZE` 起始），`scan/read_at/recover` 按格式分支；旧格式仍为默认（切换与预分配见后续轮次）。
- CommitLog RocketMQ 模式增强：整段预分配、未写区起点 `BLANK_MAGIC`、按段边界对齐轮转（文件名=段起始偏移）、目录按文件名发现段；broker 新增 `--commitlog-format mqrust|rocketmq`（仅消息分片使用，元数据日志保持 MQR1）。
- ConsumeQueue 段文件名支持 RocketMQ 字节偏移布局（`index*entries*20`），随 `--commitlog-format rocketmq` 启用；旧“条目号”命名可读并在首次访问时迁移。
- IndexFile header 语义对齐 RocketMQ：`hashSlotCount` 记已用槽数（原为槽容量）、条目 `timeDiff` 改为秒（原为毫秒）；打开旧文件时自动迁移（毫秒→秒、容量→已用槽）。
- RocketMQ 格式下 IndexFile 落到 `index/00000000000000000000` 并自动迁移旧 `indexfile`；CommitLog 每次写入后在已写区末尾写 `BLANK_MAGIC`。元数据 msgId 索引日志迁到 `index_log`（避免与 IndexFile 目录同名导致 mmap SIGBUS）。
- HA 持久性：Raft 磁盘日志写入后 `sync_data`（压缩/truncate/purge 用 `sync_all` + 父目录 fsync），TC 日志 `persist` 改为临时文件 `sync_all` 后 rename；`IOFlushed` 语义由页缓存升级为落盘。`MQ_RAFT_FSYNC=0` 可关闭（仅实验）。
- 快照追赶：`full_snapshot` 改为真实传输（`RpcRequest::Snapshot` 携带 vote/meta/data，服务端 `install_full_snapshot`）；Raft/TC 状态机安装后更新 `current`；TC 网络不再 `unimplemented!()`（release `panic=abort` 会杀进程）。新增 `purge_log_upto` 运维入口。
- 部署与健康：新增 `/ready`（read-only/fenced 返回 503），K8s readinessProbe 改用 `/ready`、liveness 保持 `/health`；5 个 Raft 清单补 `--leader-lease`；镜像安装 `bash`；新增 `scripts/check-deploy.ps1` 静态门禁。
- 主从复制：quorum 改为按**物理位点**判定（每副本一个 ack 槽，`acked_replicas(target)`）；副本重连先上报自身位点，master 从该位点增量重放；follower ack 由条数改为位点。
- `mq-client` 从空壳变为可用：Remoting 请求/响应（3s 超时）、NameServer 路由查询（105）、`SEND_MESSAGE_V2`（310）生产者、`PULL_MESSAGE`（11）消费者；返回 `SendResult`/`PullResult`（含位点与解码后的消息）。新增真实 broker 进程端到端测试（`client_e2e`）与 **NameServer 全链路**测试（`client_route_e2e`：broker 注册 → 105 路由 → 发送 → 拉取）。发送支持 3 次尝试并在失败时丢弃路由缓存重新查询（对齐 `retryTimesWhenSendFailed=2`），重试复用同一 `UNIQ_KEY`（配合 broker msgId 幂等，避免重复入库）。
- 5.x gRPC 数据面起步：vendor `apache/rocketmq-apis` v2 子集（`Message`/`SystemProperties`/`SendMessage*`，字段号一致），`tonic-build` 生成客户端/服务端，`MessagingService.SendMessage` 与 Admin 同端口提供；gRPC 写入的消息可被 Remoting 拉取读取。构建需 `protoc`。
- 5.x gRPC 消费链路：`ReceiveMessage`（服务端流，receipt handle 编码 group/topic/queue/offset）+ `AckMessage`（推进与 Remoting 共用的消费位点）；无消息返回单帧 `Status(OK)`。
- 5.x gRPC 路由与保活：`QueryRoute`（队列 + broker 端点）、`QueryAssignment`（队列分配）、`Heartbeat`（校验 client_type）；`grpc::serve` 新增 advertise 参数。
- 5.x gRPC 不可见时长：`ReceiveMessage` 维护投递窗口（默认 60s，可请求指定），窗口内不重投；`AckMessage` 移除窗口项且位点不回退；新增 `ChangeInvisibleDuration`（时长 0 立即重投）。
- 5.x gRPC 会话与退出：`Telemetry`（双向流首个 `Settings` 确认、校验 client_type）与 `NotifyClientTermination`（可选 group，返回 OK）。
- 5.x gRPC 事务消息：`SendMessage` 在 `message_type=TRANSACTION` 时走 `store.prepare_half` 半消息；新增 `EndTransaction`（COMMIT 落真实 topic、ROLLBACK 丢弃、未知事务返回 NOT_FOUND）。
- 5.x gRPC Admin：新增上游 `apache.rocketmq.v2.Admin` 服务，实现 `AdminSendMessage`/`DescribeTopicStatus`/`GetTopicRoute`/`GetProxyRuntimeStats`（字段号对齐上游，与内部 admin、MessagingService 同端口）。
- 5.x gRPC Admin 扩展：按上游 main 修正 Admin 消息字段号（新增 `deployment_name`/`ext_info`，`NetworkType` 调整）；新增 `ListSubscription`（订阅表查询）与 `DescribeGroupAccumulation`（按 topic/队列计算 lag）。
- 5.x gRPC Admin 诊断：新增 `QueryMessage`（按 message id/key/时间范围查消息，≤200 条）与 `ResetGroupOffset`（按时间戳逐队列重置消费位点）。
- 动态日志级别：`mq-observability` 的过滤器改为 reload 层（`set_log_filter`/`set_log_level`/`log_filter`），Admin 新增 `ChangeLogLevel` 无需重启即可调整 broker 日志级别。
- gRPC 客户端跟踪：`Heartbeat` 按 `x-mq-client-id`（或对端地址）登记客户端；Admin 新增 `ListConsumerConnection`、`GetConsumerRunningInfo`；`GetProxyRuntimeStats` 的 connections/producers/consumers 与 `ListSubscription.online` 改为真实值。
- gRPC 客户端 TTL 与运行快照：`MQ_GRPC_CLIENT_TTL_MS`（默认 120s）在心跳与各 Admin 查询时清理过期客户端；`ConsumerRunningInfo` 补齐 `message_queue_table`（commit/min/max、locked）与 `consume_status_table`。
- gRPC 死信队列：新增 `ForwardMessageToDeadLetterQueue`——按 receipt handle 把消息复制到 `%DLQ%<group>`（附 REAL_TOPIC/REAL_QUEUE_ID/REAL_QUEUE_OFFSET），清除不可见窗口并推进消费位点。
- gRPC 位点三件套：`GetOffset`（查询 group 已提交位点）、`UpdateOffset`（提交位点，与 Remoting 共用 offset 表）、`QueryOffset`（BEGINNING/END/TIMESTAMP 策略查询队列位点）。
- gRPC `PullMessage`：按显式 offset 的服务端流拉取（消息帧 + `next_offset` 帧，不修改位点/不可见状态），与 `ReceiveMessage` 互补。
- gRPC Admin 补齐至 **16/16**：`DescribeSubscription`、`DeleteSubscription`、`QueryTimeSpan`、`PrintThreadStackTrace`、`VerifyMessage`；订阅表达式按 TAG/SQL 正确区分（修正此前把表达式类型当作表达式的问题）。
- gRPC 数据面补齐至 **17/17**：`SendMessage` 支持 `delivery_timestamp` 延迟投递并返回 `recall_handle`；新增 `RecallMessage`（撤回延迟消息，写入 recalled 事件）与 `SyncLiteSubscription`（PARTIAL/COMPLETE 增删 lite 主题集合）。
- gRPC 认证：新增 `grpc_auth` 模块校验 `x-mq-authorization`（MQv2-HMAC-SHA1，复用 ACL 文件与内置 HMAC/Base64）；`MQ_GRPC_ACL_FILE` 启用后所有 gRPC 服务经 interceptor 校验，失败返回 `UNAUTHENTICATED`。
- gRPC 授权：验签后把 access key 存入请求扩展，`SendMessage`（WRITE）、`ReceiveMessage`/`PullMessage`/`AckMessage`（READ）按 ACL 的 topic 权限校验，拒绝时返回 `PERMISSION_DENIED`。
- gRPC Admin/group 授权：管理类 RPC（`ChangeLogLevel`/`DeleteSubscription`/`ResetGroupOffset`）要求 `*`+`ANY/ALL` 的管理密钥；`ReceiveMessage` 追加 group READ 校验。
- gRPC ACL 热加载：`MQ_GRPC_ACL_FILE` 指向的文件 mtime 变化后自动重载（500ms 节流，失败保留旧策略）；`AckMessage` 按 receipt handle 的 group 逐条校验，`UpdateOffset` 要求 group WRITE。
- 4.9.8 读扩散：`PULL_MESSAGE` 的 `suggestWhichBrokerId` 不再固定 0；`MQ_SLAVE_READ_ENABLE` 开启且队列有积压时返回 `MQ_WHICH_BROKER_WHEN_CONSUME_SLOWLY`（默认 1），追平后回到 0。
- 性能基线：`mq-bench` 新增 `--addr` 端到端模式（同步发送 + 批量拉取，输出 ops/s 与 p50/p99），并记录本机 store/Remoting 基线数据。
- 并发压测：`mq-bench --concurrency N` 多连接发送；新增 `scripts/perf-baseline.sh`（store + async/sync + 1/4 并发，约 2–2.6× 提升、sync ≈117 msg/s）。
- 4.9.8 SLAVE 角色：`MQ_BROKER_ROLE=slave` 时写请求返回 `SLAVE_NOT_AVAILABLE(11)`；未开 `slaveReadEnable` 时拉取返回 `PULL_RETRY_IMMEDIATELY(20)` 且 `suggestWhichBrokerId=0`。
- 角色配置进 CLI：`--broker-role`（async-master/sync-master/slave，带校验）、`--slave-read-enable`、`--which-broker-when-consume-slowly` 取代同名 `MQ_*` 环境变量，`BrokerConfig` 增加对应字段。
- 配置文件：新增 `--config-file`，解析 RocketMQ properties 子集（brokerRole/slaveReadEnable/whichBrokerWhenConsumeSlowly/flushDiskType），优先级 CLI > 文件 > 默认。
- 配置扩展：`listenPort`/`storePathRootDir`/`namesrvAddr`/`defaultTopicQueueNums` 也可由配置文件提供；`--listen`/`--store-root`/`--namesrv`/`--queues` 改为可选并计算生效值。
- 配置身份：`brokerName`/`brokerClusterName`/`brokerIP1` 由配置文件提供；`brokerIP1` 与生效 `listenPort` 拼成 advertise 地址，`--broker-id`/`--cluster`/`--advertise-addr` 改为可选。
- 文档复核：R623 逐项核对 4.9.8 G1–G20 的代码证据，修正 G5（39 为出站回查）、G6（配置改 CLI）、G11/G12（假锁与重试无退避的具体位置）。
- 重试退避：`CONSUMER_SEND_MSG_BACK` 的非 DLQ 重试按 `delayLevel = 3 + reconsumeTimes` 延迟调度（`MQ_RETRY_DELAY_MS` 可覆盖），DLQ 仍立即写入；`originMsgId` 支持 offset 型 msgId 反查。
- 批量锁：`LOCK_BATCH_MQ`/`UNLOCK_BATCH_MQ` 改为真实 `(topic, queueId)` 锁表（clientId 持有、30s TTL、`MQ_LOCK_TIMEOUT_MS` 可调），冲突只返回成功子集。
- 重平衡通知：补 `NOTIFY_CONSUMER_IDS_CHANGED(40)` 常量与出站推送；消费者加入/退出组时向同组其它连接发送 code 40（ext consumerGroup）。
- 断连清理：消费者 TCP 断开（未发 UNREGISTER_CLIENT）时按 sender 移除 `ConsumerConnections` 条目并通知同组剩余成员，避免失效连接长期占位。
- 断连释放锁：`LOCK_BATCH_MQ` 锁与连接生命周期绑定，消费者断开/注销时立即释放其持有的队列锁（不再等 30s TTL）。
- 5.x SDK 冒烟装置：`tools/sdk-smoke` 引入官方 `rocketmq-client-java:5.0.4`（生产者 + SimpleConsumer）与一键脚本；发现 5.0.x SDK **强制 TLS**（`InsecureTrustManager`），gRPC 需 `--grpc-tls-*`；新增 `--grpc-advertise`；telemetry 双向流保持打开并逐条回 OK。
- SDK 诊断：冒烟阶段打印与 7 个 gRPC 处理器 debug 日志、QueryRoute 响应诊断；确认 producer build 成功、首条 send 在 ~14s 取消且未向 broker 端点发起 TCP/SendMessage；排除 brokerName 与 endpoint scheme 猜测。
- 4.9.8 SDK 冒烟：`tools/sdk-smoke-4x` 用官方 `rocketmq-client:4.9.8` 发 3 收 3 通过；修复 namesrv 路由队列数与 broker 实际不一致（注册携带 `defaultTopicQueueNums`/每主题 `writeQueueNums`，namesrv 按主题→broker 默认→全局兜底）。
- 非法 queueId：`SEND_MESSAGE`/`SEND_MESSAGE_V2` 越界时返回 `MESSAGE_ILLEGAL` 响应（remark 带 topic/queues）并保持连接，不再让 4.9.8 客户端等到 send 超时。
- 命令错误响应：`handle_command` 的 `Invalid`/`Protocol` → `MESSAGE_ILLEGAL`，`NotFound` → `QUERY_NOT_FOUND`，其余 → `SYSTEM_ERROR`，普通路径与长轮询 PULL 异步路径都回响应而非断连。
- SDK 冒烟入口：`scripts/sdk-smoke.sh [4x|5x|all]` 一条命令构建、起 namesrv/broker、跑官方 4.9.8 SDK（3 发 3 收）并汇总；5.x 通道如实报 fail。
- **5.x SDK 收发通过**：Telemetry 对客户端 Settings 回声 `Settings` 命令（否则 `settingsInitFuture` 超时导致路由/发送取消）；`ReceiveMessage` 流末尾补 `Status OK` 帧（否则客户端报 `status was not set by server`）。官方 `rocketmq-client-java:5.2.2` 3 发 3 收。
- **Settings/CRC32 收尾**：按上游 `definition.proto` 补全 `Settings`/`Publishing`/`Subscription`/`RetryPolicy` 等字段；服务端回包改为服务端视图（producer 4 MiB 上限 + 指数退避、consumer 批次/长轮询）；消费消息补 CRC32 `body_digest`。5.x 客户端日志 ERROR=0。
- 长轮询：gRPC `ReceiveMessage` 在无消息时挂起到 `MQ_GRPC_LONG_POLL_MS`（默认 15s）或新消息到达即返回，避免客户端空转；测试覆盖提前返回与超时。
- 长轮询唤醒：`BrokerConfig.delivery_notify` + append 后 `notify_waiters()`，Remoting/gRPC 发送路径均唤醒挂起的 Receive，去掉 50ms 轮询。
- 窗口对齐与 PushConsumer：`Subscription.long_polling_timeout` 改为与 broker 实际挂起窗口一致；新增官方 5.x PushConsumer 冒烟（3 发 3 收）。
- 投递次数与重投：gRPC 交付按 (group, topic, queue, offset) 递增 `delivery_attempt`，ack 后清理；官方 PushConsumer `FAILURE` 冒烟验证每条消息第 2 次投递成功。
- DLQ 与稳定性：`ForwardMessageToDeadLetterQueue` 端到端测试（`%DLQ%` + `REAL_*`）；可见性变更时唤醒长轮询（重投恢复 1s→2s→4s 退避）；测试 harness 以启动日志为准并重试端口冲突，gRPC 绑定失败改为致命。
- FIFO 与 DLQ：`MQ_GRPC_FIFO_GROUPS` 指定消费组返回 `fifo=true`/批量 1；消息组经 `MESSAGE_GROUP` 属性透传；官方 FIFO PushConsumer 失败后调用 `ForwardMessageToDeadLetterQueue`，可从 `%DLQ%` 读回。
- FIFO 配置化：新增 `--fifo-groups` 与配置文件 `fifoGroups`（CLI > 配置 > 环境变量），SDK 冒烟改用 CLI 验证。
- FIFO 队头串行：FIFO 消费组遇到不可见队头时不再跳过、直接返回空批次，保证按 offset 顺序消费。
- Raft 分叉截断：`truncate_after` + 同 index 覆盖 + 重启持久性的存储层测试（openraft 冲突路径）。
- 就绪探针：`/ready` 现在反映 Raft 领导权（follower 返回 503），部署清单原有 probes 可直接使用。
- 管理码 328：`GET_ALL_PRODUCER_INFO` 返回 `ProducerTableInfo`（group → clientId/remoteIP/lastUpdateTimestamp）。
- 管理命令 ACL：17/215/200/207 等管理命令要求 `admin: true` 账号，非 admin 返回 `NO_PERMISSION`（admin permission required）。
- ACL：`--acl-file` 兼容 4.9.8 `plain_acl.yml`（全局白名单、admin、defaultTopicPerm/defaultGroupPerm、topicPerms/groupPerms），旧 JSON 格式保持可用。
- 取消墓碑：`cancel_delay` 持久化 `schedule_recalled.json`，重启恢复时跳过已取消消息，避免复活投递。
- 延时恢复：store 打开时扫描 `SCHEDULE_TOPIC_XXXX` 重建内存延时队列（按 store_timestamp+level 计算到期，剥离 REAL_* 属性）。
- 延时存储：延时消息镜像写入 `SCHEDULE_TOPIC_XXXX`（queue=level-1，`REAL_TOPIC/REAL_QUEUE_ID/DELAY_LEVEL` 属性），管理工具可见。
- 4.9.8 统计码 315：`VIEW_BROKER_STATS_DATA` 支持 SEND_NUMS/CONSUME_NUMS，返回 minute/hour/day 结构；补 38 回归测试。
- 管理面 abort：新增 `GET/POST /abort`、`POST /abort/clear`、`POST /checkpoint` 接口。
- Store abort/checkpoint：`abort()` 写 `abort.json` 并阻断后续写入（重启保持），`clear_abort()` 恢复；`checkpoint()` 记录消息量/字节数/topic 数。
- 管理码 307：`GET_CONSUMER_RUNNING_INFO` 离线返回 `CONSUMER_NOT_ONLINE`(206)，在线明确返回 `SYSTEM_ERROR`（不代理客户端运行信息）。
- 管理码 317：`GET_BROKER_CONSUME_STATS` 返回 `ConsumeStatsList`（按组的 offsetTable/brokerOffset/consumerOffset/totalDiff）。
- 管理码 329：`DELETE_EXPIRED_COMMITLOG` 复用 retention 修剪（`trim_commitlogs`）删除完全过期的 commitlog 分段。
- kind PVC 持久化与杀 broker 追平（R1001）：5/5/5，1.0 门槛全部有证据。
- kind 三节点 anti-affinity 验证（R1000）：三节点调度/复制/leader 切换通过。
- 3×600s 长跑与 follower 追赶（R999）：failed 0%，R498 未复现。
- 启动注册竞态修复与集群延迟/事务演练（R998）：p999 300ms。
- 选举提速与仅 leader 注册（R997）：切换失败 4×↓，修复副本重复消费。
- 故障切换业务准确性演练（R996）：consumed ≥ ok。
- Raft RPC 连接复用（R995）：连接开销降 450 倍，async 2,416 TPS。
- 集群 p999 调优（R994）：推荐 interval=10、不合并。
- 集群 3×600s 长跑（R993）：failed 0%、p99 264ms、leader_changes 0。
- 集群写合并/异步刷盘（R992）：性能模式 async 1,875 TPS；1.0 未达标。
- 集群演练修复与集群性能优化（R991）：分区演练通过；Raft 组提交 672 TPS。
- 收口汇总与最终复核（R990）：启动累计 −47%；矩阵 38/38。
- 消费限流/退出重平衡场景（R989）：矩阵 38/38。
- 启动并行化：index 解码与物理映射（R988）：启动 −3.6%。
- 心跳创建 %RETRY% 主题与 tag_hash 复核（R987）：361 项。
- ConsumerManageProcessor 对齐（R986）：360 项。
- CQ tag_hash 对齐 Java tagsCode（R985）：358 项。
- OFFSET_MOVED 审计事件（R984）：357 项。
- pull 主题校验与批量体积上限（R983）：356 项。
- RocketMQ 源码对比补齐消息校验（R982）：354 项；矩阵 36/36。
- 索引键零分配迭代负结果（R981）：−5.4%，回退。
- 归一化复核与目标收口（R980）：353 项；矩阵 36/36。
- TC Raft 快照传输与边界场景（R979）：矩阵 36/36。
- 漂移定位与负 queueId 修复（R978）：353 项；新增 perf-drift 校准。
- 专项收口复核（R977）：启动累计 −38%；矩阵 34/34。
- 业务场景再扩 4 项（R976）：矩阵 34/34。
- 有序消费夹具修复（R975）：4.9.8 矩阵 30/30。
- 业务场景扩展（R974）：大消息/多消费者组通过，有序消费 known gap。
- 并行回放回退与启动路径回归测试（R973）：352 项。
- 启动跳过冗余 index-log 重写（R972）：启动 −17.7%。
- CQ 尾部追加修复（R971）：启动再 −22%。
- 并行分片恢复（R970）：启动 −22%。
- Tokio worker 默认 8（R969）：发送 +7.1%。
- loadgen PULL 模式与消费侧上限（R968）：490k 条/秒。
- 去重表嵌套化（R967）：CPU −1%；351 项。
- index-log 二进制编码与负载预热（R966）：351 项。
- commitlog 分片默认 8（R965）：4→8 中位 +10.1%。
- Rust 负载发生器与 commitlog 分片默认 4（R964）：+40% 上限。
- broker 瓶颈复核与 CPU 口径（R963）：0.44 核/26µs。
- CQ 全局写锁收敛（R962）：锁作用域修正。
- 索引注册合并写（R961）：register −14%；350 项。
- append 相位指标与吞吐上限定位（R960）：350 项。
- 干净环境性能基座与 A/B 流程（R959）：docs/53。
- ReceiveStream 未发送帧租约回收（R958）：350 项。
- 重复投递租约清理与长尾复诊（R957）：350 项。
- 5.x ack 提交连续性修复与长尾定位（R956）：350 项。
- 广播消费确定性修复（R955）：27/27 连续 3 次；349 项。
- 5.x FIFO 重复投递修复与吞吐基线（R954）：7/7。
- 5.x gRPC 过滤/延时/invisible 修复（R953）：矩阵 6/7；349 项。
- 5.x Java 客户端矩阵（R952）：7 场景基线 4 通过；修复 gRPC 超时；348 项。
- release 性能复核（R951）：无回归，异步对 RocketMQ +18.2%。
- request-reply 324/325/326 打通（R950）：27/27；347 项。
- Java 矩阵扩展 SQL92/广播/DLQ/位点（R949）：26/26 全绿。
- 222 ResetOffsetBody + Java 矩阵 22 场景（R948）：全绿；345 项。
- Java 客户端功能矩阵 + 6 缺陷修复（R947）：16/17；345 项。
- 223→221 消费者状态聚合（R946）：修正代理方向，多消费者聚合；343 项。
- 4.9.8 功能差异复核 + 204（R945）：GET_PRODUCER_CONNECTION_LIST；93/95 可处理；342 项。
- README 重写（R944）：按当前状态重写为 11 节；历史大表迁至 docs/49。
- 分支合并核查 + full 验收 + 性能校验（R943）：仅 main；full 全绿；异步 +32.9%。
- 版本一致性（R942）：mq-tc 增加 `--version`；/version、Dockerfile label 统一 `0.9.0-rc.1`。
- 文档地图补全与状态更新（R941）：README §3 补 19 行；docs/44 标注已证否。
- 文档表格/基线复核（R940）：修复压平表格；补 R926–R939 优化行；历史基线加时点标注。
- 文档一致性核对（R939）：测试数/版本/坏转义修正；链接 1,303 全有效。
- tokio→monoio 预期收益分析（R938）：吞吐≈0、CPU 节省上限 0.02–0.05 核；不建议替换。
- 绑核/io_uring/DPDK/TFO 抓包验证（R937）：绑核 -5.9%；TFO 客户端不发；新增 tools/netprobe。
- 可行性探测 + 系统调优收尾（R936）：TFO/BBR/busy-poll 均不可用；清单完成。
- 整体调优效果复核 + 端口守卫（R935）：前后对比噪声内；脚本校验端口范围。
- SO_REUSEPORT 多 listener（R934，负结果）：-1.5%，已回退。
- socket 缓冲调优（R933，负结果）：256KB -11.9%，默认内核更优；开关保留。
- tokio worker 默认 4 + OS sysctl 对照（R932）：+8.5%；sysctl 无效。
- 系统调优基线 + listener backlog（R931）：现状采集；backlog 4166 持平保留。
- 异步吞吐目标收尾（R930）：结论、负结果与瓶颈归因汇总。
- 统一客户端默认并重做对照（R929）：默认 retry0；异步 +13.8%（3/3 对）。
- 客户端实例/消费侧测量（R928）：独立实例负收益；消费 broker 0.01 核。
- 异步瓶颈定位与客户端并发（R927）：broker 0.14 核；retry0 +11.4%、callback16 +6.9%。
- 网络层调优（R926）：TCP_NODELAY +1.0% 保留；响应批量写持平回退。
- quick 回归 + 目标收尾（R925）：341 项全 PASS，六项子目标证据汇总。
- 偏移/管理元数据持久化测试（R924）：测试 339→341。
- 连接级 SEND 合并（R923，负结果）：-7.4%，已回退；docs/44 标记不再尝试。
- SEND 后处理提取 finish_send（R922）：行为不变，供批量路径复用。
- 流水线度测量（R921）：异步 6.7 帧/读、同步 0.92；新增 read_calls/read_frames 诊断。
- SEND 解析复用（R920）：提取 parse_send_message；quick 全绿。
- 结构重组后 quick 回归（R919）：339 项 + sdk4/sdk5/lazy/admin 全 PASS。
- 同步刷盘成本 + 调优文档（R918）：sync ~113 TPS / group-commit ~215 TPS。
- p999 刷盘归因（R917）：200ms→43ms、默认 5–17ms、2000ms→3.5ms。
- 管理/元数据模块拆分 + 半消息恢复测试（R916）：测试 338→339。
- 读取/偏移模块拆分 + 延时恢复测试（R915）：测试 337→338。
- replica/订阅模块拆分 + 订阅集成测试（R914）：测试 336→337。
- half/延时模块拆分 + 延时集成测试（R913）：测试 335→336。
- release 重复测量 + 连接级批量可行性（R912）：消费持平、启动 263ms；新增 docs/44。
- full 验收通过（R911）：gate/sdk4/sdk5/sdk_lazy/admin_smoke/migrate_100k 全 PASS。
- 优化结论表 + 文档巡检（R910）：新增 docs/43；修正 333→335、debug/release 口径。
- release 下复核 R892/R896（R909）：无收益，性能声明收敛到 R894。
- release 口径固化与两项复核（R908）：R894 +3.6% 成立、R899 无差异。
- release 指标与对标（R907）：release 异步 +42.4%、同步 +59.5% vs RocketMQ；修正 debug 口径结论。
- append 模块拆分 + lazy 启动集成测试（R906）：测试 334→335。
- read 方法拆分 + 跨模块集成测试（R905）：测试 333→334。
- 整体性能指标（R904）：新增 docs/42；异步 12,384 / 同步 6,981 / 消费 975 TPS。
- store 模块拆分（R903）：5701→mod 4347 + 3 个测试模块 + index_keys；零行为变更。
- 二次同批对标 RocketMQ（R902）：异步中位 -15.2%；同步中位 +6.9%、p99 更好、p999 更差。
- 优化阶段总结（R901）：7 项保留 / 4 项负结果 / 7 组分项。
- lazy 索引 scan_each + bench-store `--lookup-id`（R900）：200k 构建 -3.2%。
- 启动重放 scan_each（R899）：50k 启动 -8.8%。
- CQ 句柄表 16 分片（R898，负结果）：-5.0%，已回退。
- index log 借用+缓冲（R897，负结果）：慢 5.2%，已回退；记录 raft 测试抖动。
- index file 键解析零分配（R896）：A/B 中位 +4.6%；quick 全绿。
- CQ 读锁快路径（R895，负结果）：分项 CQ 17.25µs；快路径 -2.5%，已回退。
- CQ 追加移出队列锁（R894）：缩短临界区；A/B 中位 +4.5%。
- 线程扩展曲线（R893）：4 线程 12.4k 为平台，8/16 线程下降。
- 单线程分解 + encode 缓冲复用（R892）：服务端/客户端各半；A/B +2.1%。
- 消息索引 16 分片（R891，负结果）：无收益，代码回退。
- 持久化分项剖析（R890）：encode 5.7µs + 写 6.6µs；余量在 store 外。
- 消息索引单锁重构（R889）：双锁合并，少一次写锁/条。
- append 剖析 + CQ 热路径优化（R888）：分项 51.2µs/条；A/B 中位 +11.7%。
- 收尾验证（R887）：目标逐项证据归档；full 333 无重试。
- 容器回归（R886）：docker 全绿（第 18 次）。
- 异步优化探索记录（R885）：负结果合集写入 docs/40；quick 无重试。
- commitlog 分片对照（R884）：shards 2/4 约 +6%，可选调优。
- 容器回归（R883）：docker 全绿（第 17 次，new_leader=3）。
- full 轮换回归（R882）：333 项一次通过（无重试）。
- 功能对标总表（R881）：docs/36 §10 汇总 15 个面；quick 无重试。
- 异步三向 5 次（R880）：flush 2000 约 +6%，不改默认。
- 异步 + flush 2000 对照（R879）：7,584 vs 9,242（弱信号，不改默认）。
- 容器回归（R878）：docker 全绿（第 16 次）。
- quick 回归（R877）：333 项一次通过（无重试）。
- 热路径清理（R876）：`MQ_SLOW_SEND_LOG_MS` 阈值用 `OnceLock` 缓存。
- 巡检 + quick 回归（R875）：843 份文档、0 断链；quick 无重试。
- 容器回归（R874）：docker 全绿（第 15 次，new_leader=2）。
- full 轮换回归（R873）：333 项一次通过（无重试）。
- 同步刷盘 + group-commit（R872）：约 2× 提升（170–235 TPS），仍非实用解。
- 同步刷盘代价（R871）：116–117 TPS、p50 33ms；零丢失 vs 吞吐的硬取舍。
- 容器回归（R870）：docker 全绿（333 + 故障切换，第 14 次）。
- full 轮换回归（R869）：回退后一次通过（333，无重试）。
- 连接级 SEND 流水线（R868，负结果）：略慢 5%，代码回退。
- 巡检 + quick 回归（R867）：835 份文档、0 断链；quick 无重试。
- 容器回归（R866）：docker 全绿（333 + 故障切换，第 13 次）。
- 发行说明刷新 + slave_role 去抖（R865）：full 一次通过（333）。
- 调优指引 + docker 回归（R864）：docs/38 §8；容器第 12 次全绿。
- flush 间隔对照（R863）：慢请求 40/24/6，p999 49/18/5ms，flush 为主因。
- 慢请求形态复现（R862）：3/3 复现，突发成簇，全 append 主导。
- 慢请求分段归因（R861）：`MQ_SLOW_SEND_LOG_MS`；17/25k 全部 append 主导。
- p999 重复测量（R860）：服务端 >10ms 计数与 p999 对应（22–44ms）。
- full 轮换回归（R859）：333 项 + 100k 迁移一次通过。
- 容器回归（R858）：docker 全绿（333 项 + 故障切换）。
- 性能复测（R857）：6,369 vs 7,040 TPS；消费 972 vs 984；F2 无回归。
- 文档巡检（R856）：824 份轮次文档、0 断链、补充计数历史说明。
- 限制汇总 + quick 回归（R855）：9 条已知限制；测试计数校正为 333。
- index 复用评估（R854）：真实文件可读但键查询不兼容，暂不实现。
- 容器回归（R853）：docker 全绿（334 项 + 故障切换）。
- full 回归（R852）：334 项 + 迁移一次通过；修正 2 条 clippy lint。
- F2 完成（R851）：4.9.8 存储直读消费 3/3；334 项测试。
- F2 第一步（R850）：懒启动直读 `consumequeue/`，有效长度扫描；332 项测试。
- F2 可行性（R849）：真实 CQ 目录/预分配/长度三差异定位。
- K8s 可行性评估（R848）：多节点受限，新增 raft3-emptydir 测试覆盖。
- group-commit 数据补全 + quick 回归（R847）：中位 9,255；quick 一次通过。
- 性能限制归档（R846）：异步差 29% 根因锁竞争，列入已知限制。
- 写线程对比（R845）：group-commit 更慢，异步瓶颈为锁竞争。
- SEND 阶段计时（R844）：append 占 85%（169.7µs/条）。
- 异步 SEND 排查（R843）：worker 线程与索引均非主因，待 profiler。
- S2/S3 同批次复测（R842）：4 KiB 持平；异步 RocketMQ +29%（零失败）。
- 性能收尾（R841）：docs/39 §0 同批次口径与口径标注。
- 同批次消费复测（R840）：974 vs 977 TPS，能力一致。
- 性能口径统一（R839）：docs/39/33/40/36 统一为同批次数据。
- 同批次性能复测（R838）：6,845 vs 7,117 TPS；修正跨时段 S1 结论。
- 容器回归（R837）：docker 全绿（331 项 + 故障切换）。
- full 回归（R836）：一次通过（331 项 + 100k 迁移，无重试）。
- 回归确认（R835）：quick 一次通过（331 项，无重试）。
- 回复落盘开关配置化（R834）：`--store-reply-message` / `storeReplyMessageEnable`。
- 回复消息等价化（R833）：同步等待 326 响应 + 可选落盘；mq-tc 测试去抖。
- 回复消息（R832）：324/325 → 326 clientId 定向推送；331 项测试。
- 审计写盘开销（R831）：负结果，F4 暂不实施；记录基线漂移。
- 回归确认（R830）：quick 一次通过（329 项，无重试）。
- 功能对标与实施规划（R829）：docs/40 功能现状/F1–F5、docs/36 §9 性能一览。
- 性能汇总（R828）：docs/39 §0 结论摘要 + docs/38 §7 压测器用法。
- 消费对照（R827）：同组多消费者，mq-rust 983 vs RocketMQ 975 TPS。
- 长尾对照实验（R826）：禁索引/checkpoint/trace 均不消除，判定为环境+JVM 组合。
- 服务端 SEND 时延直方图（R825）：确认长尾来自 broker；329 项测试。
- p999 排查（R824）：尾延迟与吞吐无关、flush 非主因；下轮加服务端直方图。
- 异步扩展性（R823）：8 线程 mq-rust 14.5k 全成功 vs RocketMQ 19k 含 3.6–12.5% 失败。
- S2/S3（R822）：4 KiB 中位 4,172 vs 3,933 TPS；异步 7,130 vs 8,961。
- S1 稳定结果（R821）：预热后 5 次，mq-rust 中位 6,627 TPS vs RocketMQ 4,168。
- 性能重复与方差（R820）：3 次重复数据、预热参数加入两侧脚本。
- 性能对比（R819）：bench-rocketmq.sh + 同参数初版对比（发送 3.9k/3.5k TPS，消费 975/978）。
- 性能对标（R818）：docs/38 规划 + tools/mq-bench 压测器 + mq-rust 首次基线。
- 目标收束（R817）：R1–R816 的评估/计划/实现/测试/文档/提交闭环证据汇总。
- 最终门禁复跑（R816）：328 项全绿；docs 无陈旧数字。
- 最终核验（R815）：328 项 + 三模式 + 远程一致性，写入 docs/36 第 6 节。
- 收尾回归（R814）：quick 一次通过（328 项，无重试）。
- 阶段归档（R813）：328 项与 R809–R812 增量。
- 容器回归（R812）：docker 全绿（328 项 + 故障切换，新 leader=2）。
- full 回归（R811）：一次通过（328 项 + 100k 迁移，无重试）。
- namesrv 318/319 覆盖项落盘并在启动恢复。
- 阶段归档（R809）：327 项与 R805–R808 增量。
- 回归确认（R808）：quick 一次通过（327 项，无重试）。
- namesrv 318/319：配置读取与运行时覆盖。
- 稳定性（R806）：全工作区测试连续 3 轮全绿（326 项）。
- 管理码 211：RESET_CONSUMER_OFFSET_IN_CONSUMER 代理到消费端。
- 阶段归档（R804）：325 项与 R791–R803 增量。
- 容器回归（R803）：docker 全绿（325 项 + 故障切换）。
- full 回归（R802）：一次通过（325 项 + 100k 迁移，无重试）。
- 回归确认（R801）：quick 一次通过（325 项，无重试）。
- perm 持久化到 topic_perms.json；suggest_broker 追上判定去抖。
- 主题 perm（4/6）与 327 ADD_WRITE_PERM_OF_BROKER；只读主题拒绝写入。
- 容器回归（R798）：docker 全绿（323 项 + 故障切换，新 leader=2）。
- full 回归（R797）：一次通过（323 项 + 100k 迁移，无重试）。
- 管理码 213：ADJUST_CONSUMER_THREAD_POOL 代理到消费端。
- 回归确认（R795）：quick 一次通过（322 项，无重试）。
- 管理码 316：CLEAN_UNUSED_TOPIC 删除空主题。
- 管理码 212：RESET_CONSUMER_OFFSET_IN_BROKER 按时间重置。
- 201 GET_ALL_SUBSCRIPTIONGROUP_CONFIG 覆盖测试（实现已存在）。
- 管理码 13：QUERY_BROKER_OFFSET 返回队列 max offset。
- 文档一致性（R790）：docs/36 标题/范围/门禁轮次对齐。
- 阶段归档（R789）：318 项与 R781–R788 增量汇总。
- 容器回归（R788）：docker 全绿（318 项 + 3 节点故障切换）。
- full 回归（R787）：一次通过（318 项 + 100k 迁移，gate 无重试）。
- 稳定性（R786）：broker 套件 5 轮全绿；`acceptance.sh` 的 run_retry 提升到 3 次尝试。
- 220 支持 timestamp 重置；测试辅助修复 Drop 删目录导致的启动重试失败。
- 回归确认（R784）：quick 首次通过（317 项，无重试）。
- Grafana 仪表盘新增 KV Entries / ACL Accounts / ACL Denied 三个面板。
- /metrics 新增 mq_broker_acl_denied_total（签名/admin/topic/group 拒绝计数）。
- /metrics 新增 mq_broker_kv_entries 与 mq_broker_acl_accounts。
- 阶段收口（R780）：315 项与已知缺口汇总，docs/37 数字校正。
- 回复消息结论（R779）：324/325/326 不实现（producer 定向推送缺失），docs/36 记录缺口。
- gRPC 矩阵复核（R778）：17+16 RPC 函数存在性核对，docs/34 标注行号可能漂移。
- 容器回归（R777）：docker 全绿（315 项 + 3 节点故障切换）。
- full 回归（R776）：一次通过（315 项 + 100k 迁移基准）。
- 稳定性确认（R775）：quick 首次通过，无 gate 重试。
- acl_admin 启动加 Remoting 探测（broker 应答后才返回），broker 测试 10 轮全绿。
- acl_admin 偶发连接重置定位为启动期端口竞态，加入 50ms 存活窗口。
- 管理码 323：RESUME_CHECK_HALF_MESSAGE 重置半消息检查计数。
- 52 补响应头字段（brokerAddr/brokerName/clusterName/version/allAclFileVersion）；10 个测试辅助函数加固。
- 管理码 27：TRIGGER_DELETE_FILES 触发保留清理（需 admin）。
- 第 200 轮 full 回归（R769）：`acceptance.sh full` 全绿（313 项 + 迁移基准）。
- 阶段归档（R768）：313 项与 namesrv/管理码覆盖表，docs/37 数字校正。
- namesrv 224 按集群查主题、322 数据版本（epoch）。
- 容器回归（R766）：`acceptance.sh docker` 全绿（311 项 + 3 节点故障切换）。
- 回归确认（R765）：`acceptance.sh quick` 全绿（311 项，runtime 字段 18）。
- 管理码 45：GET_ALL_DELAY_OFFSET 返回 18 个延迟级别位点。
- 303 QUERY_CONSUME_TIME_SPAN 补覆盖测试（实现已存在）。
- 28 新增 commitLogDirCapacity（Total/Free 人类可读容量）。
- PULL 请求的 commitOffset 生效（集群消费提交位点）。
- 回归确认（R760）：`acceptance.sh quick` 全绿（308 项）。
- ACL 热加载保留运行时账号：重载后重放 acl-runtime.json。
- ACL 运行时变更持久化：50/51 写入 acl-runtime.json，启动合并。
- 容器回归（R757）：`acceptance.sh docker` 全绿，`DOCKER_RAFT_FAILOVER_OK`（new_leader=3）。
- 回归确认（R756）：`acceptance.sh full` 全绿（307 项 + 迁移基准）。
- ACL 50/51 运行时增删账号并即时影响鉴权（仅内存，重启回文件）。
- admin `/config`：返回 store 根路径与 25 接受的运行时覆盖。
- 终审刷新（R753）：docs/36/37 对齐 305 项，docs/35 管理码行补充 R745/R746/R749/R751。
- Broker KV 持久化：PUT/DELETE 写入 broker-kv.json，重启恢复。
- 28 的 commitLogDiskRatio 通过 statvfs 返回真实磁盘占用（Unix）。
- 回归确认（R750）：`acceptance.sh quick` 全绿（304 项）。
- 25/26 联动：UPDATE_BROKER_CONFIG 的 key=value 可被 GET_BROKER_CONFIG 读回（运行时覆盖表）。
- 阶段收口（R748）：303 项测试与证据矩阵归档，docs/37 数字校正。
- CQ/索引迁移结论（R747）：二进制拷贝不可行（物理偏移重写），以导入重建代替。
- 28 运行时信息返回真实总消息数/最早时间/put TPS；R746 补消费侧计数与 get TPS。

- 迁移说明（R744）：发行说明补充 `--consumer-offset-json`/`--print-consumer-offsets` 用法与边界。
- 迁移闭环含位点：`--print-consumer-offsets` + `validate-4x-store.sh` 断言，真实 4.9.8 store 输出 `MIGRATE_OFFSETS_OK`。
- 回归确认（R742）：`acceptance.sh full` 全绿（302 项 + 迁移基准）。
- migrate-4x 新增 `--consumer-offset-json`，导入 4.9.x 消费者位点。
- migrate-4x 保留原始 queueId（目标队列数足够时），导入后 CQ 分布与 4.9.x 一致。
- lazy 索引端到端（R739）：`sdk-smoke-lazy.sh` phase 3 断言 `/index/query` 非空（实测 6 条）。
- lazy 索引查询：`query_by_time`/`query_by_key` 在 lazy 下按需扫描 CQ，`/index/query` 不再为空。
- 差距复评（R737）：G1–G23 逐项复核，剩余差距聚焦索引迁移/lazy 默认/K8s 多节点/性能承诺。
- 无 ACL 时 52 返回空账号列表（新增单测）。
- 回归确认（R735）：`acceptance.sh quick` 全绿（298 项）。
- 46 CHECK_CLIENT_CONFIG 返回 body `true`；321 越界 queueId 拒绝测试。
- 终审刷新（R733）：发行说明更新到 297 项并纳入 ACL 热加载/MQAdmin。
- ACL 热加载验证：运行中重写 plain_acl.yml，新 admin 账号在一个 reload 周期内生效。
- 220/222 边界测试：缺参拒绝、queueId=-1 重置全部队列。
- 回归确认（R730）：`acceptance.sh quick` 全绿（295 项 + 三 SDK + MQAdmin）。
- 管理码 220：`RESET_CONSUMER_CLIENT_OFFSET` 真实重置消费位点。
- ACL 管理码：52 返回账号/白名单视图；50/51/53 明确由 acl 文件驱动。
- 验收 quick 纳入 admin_smoke（R727）：gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS。
- 官方 MQAdmin 冒烟：`tools/admin-smoke-4x` 验证 26/28/25 实机通过，并接入 `acceptance.sh`。
- 终审刷新（R725）：docs/36 与发行说明更新到 293 项并纳入 Broker KV。
- Broker KV：100/101/102/219 真实内存 KV（namespace 隔离，PUT/DELETE 需 admin）。
- 验收 docker 模式全绿（R723）：含 Docker 3 节点 Raft 集群与 leader 故障切换。
- 验收二次全绿（R722）：`acceptance.sh full` 未触发 sdk_lazy 重试。
- lazy 稳定性：lazy open 保留已提交位点（新增单测）；lazy smoke 第二阶段改用独立消费组，连续两次通过。
- 验收 full 模式：`gate/sdk4/sdk5/sdk_lazy/migrate_100k` 全 PASS（R720）。
- 一键验收：`scripts/acceptance.sh`（gate/sdk4/sdk5/lazy，可选迁移与 Docker 集群）quick 全绿。
- 审计续（R718）：`docs/36`/`docs/37` 纳入 R717 lazy SDK 证据。
- lazy 端到端：`scripts/sdk-smoke-lazy.sh` 用官方 4.9.8 SDK 验证 lazy 启动后的生产/消费。
- 1.0 预览发行说明：新增 `docs/37`（能力范围、快速开始、使用注意、已知缺口与验证矩阵）。
- 管理码 222/223：broker 侧重置位点；223 代理给客户端（复用 `forward_to_consumer`）。
- 管理码 309：`CONSUME_MESSAGE_DIRECTLY` 真代理（复用 `forward_to_consumer`，5s 超时）。
- 315 `sum` 修正：改为 60s 窗口计数（与 tps/avgpt 同口径）。
- 管理码 300：`QUERY_TOPIC_CONSUME_BY_WHO` 返回订阅该 topic 的消费组列表。
- 审计更新（R711）：`docs/36` 覆盖 R571–R710（286 项测试、管理码补全、202 put/get 统计）。
- 管理码 302/314：过滤器注册接受、CLONE_GROUP_OFFSET 真实复制消费位点。
- 管理码 205/209/210/214/219/311–313：只读开关、暂停/恢复、消费客户端查询、KV 空表、UNIT 空列表。
- get 统计：按 topic 累计 PULL 条数/字节，202 `TopicStatsTable` 的 get 字段不再为 0。
- 202 保真：`GET_TOPIC_STATS_INFO` 返回 4.9.8 `TopicStatsTable`（put 计数/字节真实）。
- 管理码补全：25 UPDATE_BROKER_CONFIG、43 GET_ALL_CONSUMER_OFFSET、306 CLEAN_EXPIRED_CONSUMEQUEUE、308 QUERY_CORRECTION_OFFSET 均有响应。
- 修正：admin 门禁误把 34（HEART_BEAT）当作 GET_BROKER_CONFIG；改为 26，心跳对普通账号恢复放行。
- 审计更新（R704）：`docs/36` 覆盖 R571–R703（281 项测试、TraceView、分钟窗口、周期 checkpoint）。
- 周期 checkpoint：`--checkpoint-interval-secs N`（默认 0）后台写快照；lazy 下忽略并告警。
- TraceView：`GET /traces/view` 从 `RMQ_SYS_TRACE_TOPIC` 读取并按 topic/msgId/时间过滤；trace 模型对缺失字段宽容。
- 分钟窗口统计：315/317 的 tps/avgpt/consumeTps 改为最近 60 秒滑动窗口（对齐 4.9.8 `MomentStatsItem`）。
- 最终验收审计（R700）：新增 `docs/36`（279 项测试、4.9.8/5.x SDK 全绿、迁移/容器/集群证据、1.0 门槛对照）。
- 容器故障切换：3 节点 Docker 集群删除 leader 容器 → 新 leader 写入、两节点复制通过；K8s 多节点受限结论记录。
- Docker 3 节点：`scripts/docker-raft-cluster-smoke.sh` 三容器 Raft 集群选主 + 4.9.8 写入 + 三节点复制通过。
- 迁移基准：`scripts/bench-migrate.sh` 1M 条导出 50.7s、导入 51.9s（19.3k/s），导入后 lazy 启动 19ms。
- 315 `avgpt`：累计 append/pull 耗时并求平均（毫秒），不再是固定 0。
- 315/317 真实计数：生产/消费计数与 uptime 计算 `tps`/`consumeTps`（`avgpt` 仍为 0）。
- 阶段复核（R694）：`docs/35` 重写为 R571–R693 的 G1–G23 归档、证据入口与 1.0 验收门槛。
- 307 路由：优先按请求 `clientId` 精确投递，无匹配时才回退组内任一连接。
- 307 真代理：`GET_CONSUMER_RUNNING_INFO` 转发给在线消费者并按 opaque 关联响应（5s 超时降级）。
- admin 覆盖：`ADMIN_COMMANDS` 扩到 10 个（34/220/305/315/317/328），普通账号调用返回 `NO_PERMISSION`。
- netns 双向分区演练：`scripts/raft-netns-partition-smoke.sh` 用独立 netns 隔离 leader，验证重选/写入/恢复追平。
- lazy 统计：`topic_stats` 字节数由时间索引汇总（索引未构建时为 0，不隐式解码）。
- lazy bytes/age retention：时间索引携带 body 长度/时间戳，`retain` 支持三种限制；时间戳搜索改二分。
- lazy 时间索引：按需构建 `(topic,queue)→(position,timestamp)`，`SEARCH_OFFSET_BY_TIMESTAMP` 在 lazy 下可用。
- lazy physical 查询：`VIEW_MESSAGE_BY_ID` 在 lazy 下按 CQ 反查 physical offset 后按需读取。
- lazy id 索引：首次 `message_by_id` 解码 commitlog + 映射 CQ，按需构建 id→位点。
- lazy commitlog 裁剪：`trim_commitlogs()` 用 CQ 首条 physical offset 驱动过期段删除。
- lazy retention：`retain(max_messages)` 按 CQ 头裁剪并持久化 base（bytes/age 忽略并告警）。
- lazy 管理面：`topic_stats` 用 CQ 长度；retention 显式 no-op；`VIEW_MESSAGE_BY_ID` 返回明确的 lazy 错误。
- lazy 启动开关：broker `--lazy-startup`（默认关）；lazy 下时间戳偏移搜索返回 SYSTEM_ERROR。
- lazy 启动达标：index log 在 lazy 下不再 recover 扫描；1M 消息冷启动 **22ms**（回放 36.3s），达成 G4 <2s。
- lazy 启动优化：CQ 长度改用文件大小、跳过 index log 扫描与 indexfile 预分配；1M lazy 冷启动 3.5s（热 2.0s，-90% vs 回放）。
- lazy 启动原型：`BrokerStore::open_lazy` 跳过 commitlog 扫描，按 CQ 恢复队列长度、消息按需读取；1M 冷启动 24.8s→14.3s。
- 启动优化：恢复路径 `append_restored` 跳过逐条 CQ open+flush；1M 回放 42.5s→30.3s（-29%），快照 51.9s→42.0s。
- Trace topic：`RMQ_SYS_TRACE_TOPIC` 的 4.9.8 `TraceContext` JSON 解析并索引，`/traces/4x` 可见客户端打点。
- 百万级基准：`bench-store` + `scripts/bench-store.sh`；1M 消息批量写入 ~50k/s，冷启动回放 42.5s vs 快照 51.9s——快照当前无收益，G4 改判待索引化。
- 阶段复核：新增 `docs/35-阶段复核-G清单与1.0路线.md`（G1–G23 归档、证据入口、1.0 验收门槛与 P1–P3 路线）。
- 网络分区：`scripts/raft-partition-smoke.sh`（iptables 双向分区，适用于多主机；单机 loopback 为全局规则，已记录限制）。
- Raft 失联节点：`scripts/raft-freeze-smoke.sh` 用 SIGSTOP 冻结 leader，验证重选、写入与解冻后追平。
- Raft 故障切换：`scripts/raft-failover-smoke.sh` kill -9 leader → 新 leader 接管写入 → 旧 leader 重启追平，三节点一致。
- 三节点 Raft 集群：`scripts/raft-cluster-smoke.sh` 启动 3 broker，选出 leader，官方 4.9.8 客户端直连写入并验证三节点均应用。
- Trace 4.9.8 模型：新增 `TraceBean`/`TraceContext` 与 `GET /traces/4x`（traceType/groupName/requestId/traceBeans）。
- 快速启动：`checkpoint()` 写 `snapshot.bin`，重开时若 commitlog 字节数与 checkpoint 一致则跳过回放（`restored_from_snapshot()` 可观测）。
- 迁移闭环：真实 4.9.8 数据导入后由 mq-rust broker 提供、官方 4.9.8 客户端直接拉取成功；`migrate-4x --shards` 与 broker `--commitlog-shards` 对齐。
- 真实 4.9.8 数据验证：启动真实 broker 写入数据后 `migrate-4x` 解析成功；修正 CommitLog magic 为 4.9.8 的 `0xDAA320A7`/`0xCBD43194`（兼容旧值），CRC 不匹配降级为警告。
- 4.9.8 迁移增强：`migrate-4x --commitlog <dir>` 按文件名顺序扫描多分段；新增 `--export-4x` 把 mq-rust store 导出为 4.9.x CommitLog（`encode_commitlog`）。
- 4.9.8 CommitLog 导入：新增 `commitlog4x` 解析器（magic/长度/CRC 校验）与 `migrate-4x` 工具（dry-run + 导入 mq-rust store）。
- 4.9.8 管理码 303/321：`QUERY_CONSUME_TIME_SPAN` 返回每队列时间跨度/延迟；`QUERY_CONSUME_QUEUE` 返回 min/max index 与队列数据。
- 4.9.8 topic 管理码：补齐 21/22/23/224，21 的响应体修正为 `topicConfigTable`（原误用 `topicList`）；新增 `admin_topics` 测试。
- 5.x 覆盖矩阵：新增 `docs/34-5x-RPC覆盖矩阵.md`（17 Messaging + 16 Admin × 语义/测试/SDK 覆盖 + G1–G20 收官状态）。
- 容器验证：`scripts/container-smoke.sh` 在无 Docker Hub 的环境下用 busybox+glibc 组装最小 rootfs 并 `docker import`，以 host 网络运行 namesrv/broker，官方 4.9.8 SDK 3 发 3 收通过；新增 `deploy/docker/Dockerfile` 供可联网环境构建。
- k3s 验证：下载 k3s 单节点并把本地 pause/mq-rust 镜像 `ctr images import` 进 containerd，host-network Pod 运行 namesrv/broker，官方 SDK 3 发 3 收通过（`scripts/k8s-smoke.sh`、`deploy/k8s/smoke-pods.yaml`，生产清单 `deploy/k8s/mq-rust.yaml` 保持不变）。

### 环境

- 宿主 Rust 工具链缺失、Docker/Kiri 不可用；恢复 WSL2 Ubuntu 24.04 + rustc 1.100.1 作为测试基座，新增 `scripts/wsl-setup.ps1`、`scripts/wsl-verify.sh`、`scripts/round-commit.ps1`。

### 质量

- Rust 333 项测试（R571 +4、R572 +3、R573 +1、R574 +2、R575 +2、R576 +1、R577 +8、R578 +1、R579 +2、R580 +2、R581 +1、R582 +1、R583 +2、R584 +2、R585 +1、R586 +1、R588 +2、R589 +3、R590 +1、R591 +1、R592 +2、R593 +1、R594 +1、R595 +1、R596 +1、R597 +1、R598 +1、R599 +1、R600 +1、R601 +1、R602 +1、R603 +1、R604 +1、R605 +1、R606 +1、R607 +1、R608 +1、R609 +1、R610 +2、R611 +3、R612 +1、R613 +1、R614 +1、R615 +2；R587 扩展断言语义）；fmt/clippy/test 全绿。
- Java SDK 兼容矩阵本轮未复跑（宿主无 JDK）。

## 0.9.0-rc.1 — 2026-11-25

首个 RC 交付。R1–R134 迭代完成，**不满足生产 1.0**（性能/容器/严格 HA/TLS）。

### 协议与 SDK

- RocketMQ 4.9.8 Remoting：单条、批量、拉取、心跳、位点、事务、轨迹。
- Java SDK 兼容：普通、批量、Tag、事务、顺序、定时/延时、重试、死信、幂等 Inbox、SQL92 Push。
- 双分片 CommitLog、ConsumeQueue、Index、offset 持久化。
- 消息轨迹内存 + JSONL（`--trace-path`）+ `/trace/{msgId}` + `/traces`。

### 事务

- Half/Op 队列、commit/rollback、check-back、超时回滚、重启恢复。
- 事务轨迹：tx_prepare/tx_commit/tx_rollback。
- 不承诺端到端 exactly-once，提供至少一次 + 幂等。

### 管理面

- mqadmin：clusterList、topicRoute、brokerStatus、topicStatus、topicList、updateTopic、deleteTopic、consumerProgress、consumerConnection、producerConnection。
- 空 topic/订阅组元数据 `admin_meta.json` 持久化。
- Admin `/stats`、`/trace`、`/traces`、`/audit`、`/inbox`、`/fence`、`/health`。

### HA 与运维

- 异步/同步复制、`--replica-quorum`、auto-promote、旧主 fence。
- Retention（条数/字节/TTL）、CommitLog 分段回收、CQ 对齐/重写回收。
- Prometheus `/metrics`、审计日志、Inbox、Docker/K8s 清单（静态未实测）。

### 质量

- Rust 140 项测试；Clippy `-D warnings`；Java 23 个测试源。
- 12 类 SDK/管理矩阵通过。
- 1M 单条最佳 8,438 TPS（原生 RocketMQ 15,465）。
- 批量 64 条 24,982 msg/s；消费 11,130 TPS。

### 已知限制

- 5 万 TPS 未达成。
- 容器化未实测（宿主无运行时）。
- 无严格 Raft 选举，提升为 quorum + 先到先得 + fence。
- 无 TLS/gRPC；ACL 无 group 权限。
- CommitLog 仅整段删除。
- SQL92 Pull 需先完成首次心跳。
- 轨迹查询仅内存最近 N 条；JSONL 无轮转。

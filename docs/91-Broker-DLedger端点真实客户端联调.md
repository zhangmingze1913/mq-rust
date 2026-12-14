# Broker DLedger 端点真实客户端联调（2.6.0）

> 日期：2026-12-15；验证 broker 内嵌 DLedger endpoint 与真实 DLedger 0.3.1.2 客户端互通。

## 1. 环境

- Rust 端：broker 2.6.0，启用
  `--enable-dledger --dledger-group g --dledger-listen 127.0.0.1:41911
  --dledger-self-id n1 --dledger-peers n1@127.0.0.1:41911`；
- Java 端：`tools/dledger-interop`（`dledger 0.3.1.2`），
  `DLedgerClient("g", "n1-127.0.0.1:41911")`。

## 2. 结果

```text
APPEND code=200 index=1 leader=n1 term=1
GET code=200 entries=1
```

- 真实 DLedger 客户端直接向 **broker** 内嵌端点追加成功；
- 首次索引读取返回 1 条 entry；
- 此前（2.2.0）同类联调针对 mq-controller example，本轮验证 broker 侧。

## 3. 复现

```bash
cargo build -p mq-broker --bin mq-broker
./target/debug/mq-broker \
  --listen 127.0.0.1:46999 --advertise-addr 127.0.0.1:46999 \
  --store-root /tmp/dl-broker --queues 1 \
  --admin-listen 127.0.0.1:46998 --metrics-listen 127.0.0.1:46997 \
  --enable-dledger --dledger-group g --dledger-listen 127.0.0.1:41911 \
  --dledger-self-id n1 --dledger-peers n1@127.0.0.1:41911

# 另开终端
cd tools/dledger-interop
java -cp "target/classes:$(cat cp.txt)" Interop
```

## 4. 说明

- 该联调覆盖 broker endpoint 的 APPEND/GET 与 leader 身份；
- GET 返回 entry body 为单层 base64（2.3 修复）；
- 多 broker 自动选主/VOTE/quorum 另见 docs/85、87、89；
- RocketMQ broker 的 `enableDLegerCommitLog` 完整语义（DLedger server 内嵌到
  CommitLog 写入路径）仍按 docs/83 推进。

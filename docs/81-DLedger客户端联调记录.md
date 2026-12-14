# DLedger 0.3.1.2 客户端联调记录

> 日期：2026-12-14；目标：用真实 DLedger 客户端验证 mq-controller 的 Remoting dispatcher。

## 1. 环境

- Rust 端：`crates/mq-controller/examples/remoting_server.rs`，监听 `127.0.0.1:41911`；
  - 注册并选举 `n1`，epoch=1；
  - controller config `peers = n1@127.0.0.1:41911`。
- Java 端：`tools/dledger-interop`（`io.openmessaging.storage.dledger:dledger:0.3.1.2`）；
  - peer 字符串格式为 **`id-address`**（`n1-127.0.0.1:41911`），不是 `id@address`；
  - `DLedgerClient.startup()` → `append("hello")` → `get(1)`。

## 2. 结果

```text
APPEND code=200 index=1 leader=n1 term=1
GET code=200 entries=1
```

- **APPEND 通过真实 DLedger 客户端验证**：code=200、index=1、leader=n1、term=1；
- **GET 通过**：entries=1；修复点为客户端 `GetEntriesRequest.maxSize` 默认 0，
  服务端此前把它当成 0 条；现在 maxSize=0 视为默认 32。
- 单元测试改为 maxSize=0 并断言 entries 非空。

## 3. 复现

```bash
# 1) Rust controller
cargo run -p mq-controller --example remoting_server

# 2) Java client
cd tools/dledger-interop
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=cp.txt
java -cp "target/classes:$(cat cp.txt)" Interop
```

## 4. 后续

1. METADATA peers 映射格式与 leader 刷新；
2. 用 DLedger server 反向验证我们的客户端（可选）；
3. 日志持久化后，broker 以 DLedger 模式接入。

# R629 · 5.x 官方 Java SDK 冒烟装置与环境（进行中）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 / G20（R623 复核确定的 P2）
> 结果：WSL 安装 JDK 17 + Maven，落地 `tools/sdk-smoke`（官方 `rocketmq-client-java:5.0.4` 生产者 + SimpleConsumer 冒烟）；**发现 5.0.x SDK 强制 TLS** 并修复 telemetry 流生命周期；冒烟尚未全绿（见 §4）。测试数不变（228）。

---

## 1. 环境

| 项 | 值 |
|---|---|
| JDK | OpenJDK 17.0.21.1（`apt-get install openjdk-17-jdk-headless`） |
| Maven | 3.8.7（apt） |
| 依赖源 | Maven Central 可达（`repo1.maven.org` 200） |
| SDK | `org.apache.rocketmq:rocketmq-client-java:5.0.4` |

## 2. 装置（`tools/sdk-smoke/`）

- `pom.xml`：引入官方 5.0.4 客户端 + slf4j-simple；
- `Smoke.java`：官方 `Producer` 发送 3 条消息 → 官方 `SimpleConsumer` 接收并 ack，校验 body；异常/失败显式 `SystemExit`（避免 SDK 非守护线程挂住 JVM）；
- `run-smoke.sh`：
  1. 生成一次性自签证书（SAN=127.0.0.1）；
  2. 启动 mq-rust（Remoting + gRPC，gRPC 走 TLS，`--grpc-advertise` 指向 gRPC 端口）；
  3. `mvn package` + `dependency:build-classpath`，直接用 `java -cp` 运行（避开 `exec:java` 的线程 join 问题）；
  4. 退出时清理 broker 与证书。

## 3. 关键发现

### 3.1 5.0.4 Java SDK 强制 TLS

`RpcClientImpl` 构造时无条件：

```java
GrpcSslContexts.forClient()
    .trustManager(InsecureTrustManagerFactory.INSTANCE)
    .build();
...
NettyChannelBuilder.sslContext(context)
```

即：**客户端总是 TLS（信任任意服务端证书）**。明文 gRPC 会得到：

```text
NotSslRecordException: not an SSL/TLS record: 00001204...
```

因此 5.x SDK 接入 mq-rust 必须启用 `--grpc-tls-cert/--grpc-tls-key`（可用自签证书）。`openssl s_client -alpn h2` 验证握手与 ALPN 均正常。

### 3.2 Telemetry 流必须保持打开

原实现读完一条 Settings 就结束流，客户端把会话视为断开。本轮改为：

- 收到每条命令回一个 `Status OK`；
- 保持双向流直到客户端关闭（mpsc + `ReceiverStream`）；
- `client_type=UNSPECIFIED` 仍返回 `BAD_REQUEST`。

### 3.3 冒烟当前状态

开启 TLS 后，broker 侧已能观察到 HTTP/2 交互（QueryRoute 等流被正常响应，随后客户端 `RST_STREAM(CANCEL)`），但官方 SDK 的 `Producer` 构建/首次请求仍以：

```text
java.util.concurrent.CancellationException: Task was cancelled
```

超时结束。slf4j 日志未输出（SDK 使用 shaded 日志），暂无法定位是哪一个 RPC 未满足预期。

## 4. 未完成（R630 继续）

| 项 | 说明 |
|---|---|
| 冒烟未跑通 | Producer 构建阶段超时；需要 SDK 侧日志（绑定 slf4j 或 `rocketmq.client.logLevel`）或服务端 `:path` 级追踪 |
| 消费者路径 | SimpleConsumer 的 Receive/Ack 尚未验证 |
| 容器矩阵 | Kiri/K8s 仍未跑（G20）；本机已具备 JDK/Maven，可先做本机 SDK 冒烟 |
| TLS 信任 | 装置使用 SDK 自带 InsecureTrustManager；生产应配置正式证书 |

## 5. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 228 passed / 0 failed（本轮无新增 Rust 测试）
tools/sdk-smoke/run-smoke.sh → 已执行，当前以 CancellationException 结束（见 §3.3）
```

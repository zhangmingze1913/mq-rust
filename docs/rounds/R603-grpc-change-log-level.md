# R603 · 5.x gRPC Admin：动态日志级别 ChangeLogLevel

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：`mq-observability` 的日志过滤层改为 **reload 层**，`ChangeLogLevel` 可以在运行中调整 broker 日志级别（无需重启）；Admin 覆盖 8/16 → 9/16。测试 193 → 194。

---

## 1. 实现

### 1.1 `mq-observability`（`crates/mq-observability/src/lib.rs`）

之前 `init_tracing` 直接把 `EnvFilter` 交给 fmt 层，无法在运行期修改；现在：

- `init_tracing` 用 `reload::Layer::new(filter)` 包装过滤器，把 `Handle` 存入 `OnceLock`；
- 新增 `set_log_filter(filter: &str) -> Result<(), String>`：解析 `EnvFilter`（如 `"debug"` 或 `"warn,mq_broker=debug"`）并 `handle.reload(...)`；
- 新增 `set_log_level(level)` 与 `log_filter()`（返回当前过滤表达式，便于测试/诊断）；
- workspace 依赖增加 `tracing-subscriber` 的 `reload` feature。

### 1.2 Proto（字段号取自上游 `admin.proto`）

```proto
message ChangeLogLevelRequest {
  enum Level { TRACE = 0; DEBUG = 1; INFO = 2; WARN = 3; ERROR = 4; }
  Level level = 1;
}
message ChangeLogLevelResponse { string remark = 1; }
rpc ChangeLogLevel(ChangeLogLevelRequest) returns (ChangeLogLevelResponse) {}
```

注意上游响应**只有 `remark`**（无 `Status`）：失败信息只能放在 remark 文本里。

### 1.3 处理器（`crates/mq-broker/src/grpc.rs`）

- 枚举映射：`TRACE/DEBUG/WARN/ERROR → "trace"/"debug"/"warn"/"error"`，其余（含 INFO/未指定）→ `"info"`；
- 调用 `mq_observability::set_log_level`，remark 返回 `"log level set to <level>"`；失败返回 `"failed to set log level: <err>"`。

## 2. 测试（+1）

`grpc_admin_change_log_level`（真实 broker 进程）：
1. 依次 `ChangeLogLevel(DEBUG / ERROR / TRACE)`，remark 分别包含 `debug` / `error` / `trace`（验证 reload 可重复生效）；
2. 调整到 TRACE 后再发一条 admin 消息仍成功——过滤器重载不影响服务。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 194 passed / 0 failed
```

## 3. 未覆盖

| 项 | 说明 |
|---|---|
| 日志输出验证 | 只验证了过滤器重载成功，未断言实际出现/消失的日志行 |
| 细粒度过滤 | RPC 只能设全局级别；`mq_broker=debug` 这类表达式仅能通过进程内 API 设置 |
| 其他进程 | 只覆盖 broker；namesrv/tc 未暴露该 RPC |
| 持久化 | 重启后回到 `RUST_LOG`/默认值 |
| 认证 | 任何能连 gRPC 的客户端都能改日志级别 |

## 4. 下一步

- R604：`ListConsumerConnection`/`GetConsumerRunningInfo`（需开始跟踪 gRPC 客户端连接与心跳），或回到 4.9.8 的 `suggestWhichBrokerId` 读扩散（G6）。

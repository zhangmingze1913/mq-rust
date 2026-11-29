# R305 · gRPC IndexQuery

> 日期：2026-11-30  
> 结果：Admin gRPC 新增 `IndexQuery`，支持按 Key 或时间范围查询索引消息。

---

## 1. 接口

```proto
rpc IndexQuery(IndexQueryRequest) returns (IndexQueryResponse);

message IndexQueryRequest {
  string topic = 1;
  string key = 2;
  int64 from_ms = 3;
  int64 to_ms = 4;
  uint32 limit = 5;
}

message IndexMessage {
  string msg_id = 1;
  string topic = 2;
  int32 queue_id = 3;
  int64 queue_offset = 4;
  int64 physical_offset = 5;
  int64 born_timestamp = 6;
  string properties = 7;
}
```

- `key` 非空：`query_by_key(topic,key,limit)`；
- 否则：`query_by_time(from,to,limit)`；
- `limit` clamp 到 1..=1000。

## 2. 实现

- `admin.proto` 新增消息/RPC；
- `grpc_generated.rs` 手工补齐 struct/trait/server match（无 protoc 环境）；
- `grpc.rs` 实现 `index_query`。

## 3. 验证

```text
workspace: 106 项通过
cargo fmt / clippy: 通过
```

无 gRPC 客户端单测；仅编译/现有测试验证。

## 4. 边界

- 仍不是 5.x Proxy/gRPC 数据面（SendMessage/PullMessage）；
- 没有 gRPC 客户端生成代码；
- `IndexQuery` 复用 HTTP `/index/query` 的存储查询。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（106 项）
```

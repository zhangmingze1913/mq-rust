# R430 · Raft RPC LZ4 压缩

> 日期：2026-12-02  
> 结果：Raft RPC 在 bincode 基础上增加 LZ4（`MQB2` magic），≥4KB 且压缩更小时自动启用；解码兼容 `MQB1` 与 JSON。

---

## 1. 变更

```text
encode:
  bincode -> >=4096 && lz4 smaller -> MQB2 + lz4
  otherwise -> MQB1 + bincode
decode:
  MQB2 -> lz4 -> bincode
  MQB1 -> bincode
  else  -> JSON（兼容旧版/调试）
```

## 2. 测试

`rpc_compression_roundtrip`：

```text
20,000 x 0x07 -> MQB2 且长度 < 20,000
decode 还原一致
```

## 3. 验证

```text
mq-raft: 9 项通过
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 滚动升级时旧节点不识别 MQB2（需同步升级）；
- 只压缩 ≥4KB，消息批次小则仍走 MQB1；
- 未测压缩 CPU 代价与吞吐收益。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```

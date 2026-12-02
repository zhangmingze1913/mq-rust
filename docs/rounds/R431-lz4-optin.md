# R431 · LZ4 默认开启反而降到 654k，改为 opt-in

> 日期：2026-12-02  
> 结果：Raft RPC LZ4 默认开启后 600s 仅 654,592、p99 108s；改为 `MQ_RAFT_RPC_LZ4=1` 才启用。

---

## 1. 结果

```text
sent=654,592
failed=33,280
received=691,712
p50=93ms
p99=108,117ms
```

## 2. 对照

| 配置 | 600s sent | p99 |
|---|---|---|
| bincode（默认） | 1.0–1.14M | 13–25s |
| **bincode + LZ4** | **654,592** | 108s |

## 3. 判断

- 256 消息批次本身可压缩，但压缩/解压 CPU 成本高于网络节省；
- 结果也可能受环境波动，但方向明确不适合默认开启；
- 保留 MQB2 解码与编码能力，改成显式 `MQ_RAFT_RPC_LZ4=1`。

## 4. 变更

```text
encode: 仅 MQ_RAFT_RPC_LZ4=1 且 >=4KB 时压缩
decode: 始终支持 MQB1/MQB2/JSON
```

## 5. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 6. 边界

- 未在跨机低带宽环境复测；
- 压缩收益取决于消息可压缩性与网络。

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```

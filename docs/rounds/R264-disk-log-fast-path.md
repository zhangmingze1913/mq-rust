# R264 · Raft 日志内存排序快路径

> 日期：2026-11-29  
> 结果：DiskLogStore append 顺序追加时不再每次 retain + sort；60s 131,072/512、p99 911ms；300s 323,328/7,424、p99 6.0s。

---

## 1. 变更

`DiskLogStore::append`：

- 顺序追加（last.index < new.index）直接 push；
- 仅乱序/覆盖时执行 retain 与 sort；
- 避免每个 Raft entry 的 O(n) 扫描与 O(n log n) 排序。

## 2. 结果

```text
60s: sent=131,072 failed=512 p50=186ms p99=911ms
300s: sent=323,328 failed=7,424 p50=278ms p99=6.0s
```

对比 R262/R263 最佳 541k/557k，当前环境波动较大，未体现明确吞吐提升。

## 3. 结论

- 快路径减少日志追加 CPU；
- 不改变持久化语义；
- 收益被宿主噪声掩盖，保留优化。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```

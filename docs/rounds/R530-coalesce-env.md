# R530 · CommitWriter 合并上限可配置

> 日期：2026-12-03  
> 结果：新增 `MQ_COMMIT_COALESCE_MAX`，默认 4096；便于在 1024/2048/4096/8192 间对比，无需重新编译。

---

## 1. 变更

```rust
fn commit_coalesce_max() -> usize {
    std::env::var("MQ_COMMIT_COALESCE_MAX")
        .ok().and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(4096)
}
```

合并循环：

```rust
while batches.len() < 64 && total_msgs < commit_coalesce_max() { ... }
```

## 2. 用途

- R529 证明 4096 比“64 批（最多 16k 条）”p99 从 301s 降到 19s；
- 下一步可在同一镜像上跑 1024/2048/4096 对比；
- 默认值不变，生产可调。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 后续

- 同镜像对比 1024/2048/4096/8192；
- 记录 p50/p99/sent/failed；
- 选默认值并写文档。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

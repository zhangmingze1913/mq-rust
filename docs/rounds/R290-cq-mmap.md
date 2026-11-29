# R290 · ConsumeQueue mmap 重试成功

> 日期：2026-11-29  
> 结果：在 R289 清理 CQ 缓存后，CQ 读路径 mmap 重试通过；追加后映射失效、重开后可走映射。

---

## 1. 实现

- `ConsumeQueue` 新增 `maps: Vec<Option<Mmap>>`；
- 打开/`reopen_segments` 时对已有文件建立读映射；
- `append` / `append_batch` 写完后 `maps[segment] = None`；
- `read`：
  - 映射覆盖所需范围时直接切片解析；
  - 否则回退文件 IO；
- `truncate` 清空 maps 并 push `None`；
- `repair_cq` 已先清空 CQ 缓存（R289），避免旧映射与 truncate 冲突。

## 2. 测试

新增 `consumequeue_reads_from_mmap_after_reopen`：

```text
写入 10 条 -> 重开
maps[0].is_some()
read(0,10) == 10 条，offset 7 正确
```

```text
workspace: 103 项通过
cargo fmt / clippy: 通过
docs consistency: OK
```

## 3. 边界

- 只 mmap **读**；CQ 追加仍为文件写；
- 追加后映射失效，读取该段会走文件 IO，直到重新打开；
- 没有固定大小预映射 + 逻辑长度元数据；
- CQ repair 前依赖 `self.cq.clear()` 释放 handle。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（103 项）
```

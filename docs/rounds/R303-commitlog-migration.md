# R303 · 旧 CommitLog 布局自动迁移

> 日期：2026-11-30  
> 结果：`CommitLog::open_dir` 检测到旧的 `<base>` 文件时，自动迁移为 `<base>/000...` + 20 位轮转段，并保留 `.meta` base。

---

## 1. 迁移流程

当 `open_dir(dir)` 发现 `dir` 是普通文件（旧布局）：

1. `dir` -> `dir.migrate`；
2. 创建目录 `dir`；
3. `dir.migrate` -> `dir/00000000000000000000`；
4. 依次把 `dir.1`、`dir.2`… 重命名为 `dir/{:020 base}`；
5. 把 `dir.meta` 重命名为 `dir/000...meta`；
6. 按新布局打开。

迁移只做一次；之后 `dir.is_dir()` 直接走现代布局。

## 2. 测试

新增 `commitlog_open_dir_migrates_legacy_layout`：

```text
旧 <base> + .1 写入 6 条 -> open_dir
-> 目录 + 000... 文件
-> scan 结果与迁移前一致
```

```text
workspace: 105 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 只迁移 CommitLog；CQ 旧 `0.cq` 尚未自动迁移；
- 迁移不是崩溃安全的（多步 rename）；
- 掉电/中断可能留下 `dir.migrate`，需要人工恢复。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（105 项）
```

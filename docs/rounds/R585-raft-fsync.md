# R585 · M4.1：Raft / TC 日志 fsync（G7，掉电 RPO）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M4 第 1 项（G7）
> 结果：Raft 磁盘日志 `write_records`/`rewrite` 在 `flush` 之后调用 `sync_data`/`sync_all` 并同步父目录；TC 日志 `persist` 改为「写临时文件 → `sync_all` → rename → 父目录 fsync」。`IOFlushed` 回调现在发生在真正落盘之后。测试 172 → 173。

---

## 1. 问题（复评证据）

审计（`docs/research/audit-2026-12-ha.md`）指出：

- `crates/mq-raft/src/disk.rs` 的 `write_records` 只有 `write_all + flush`，`IOFlushed` 在 `flush` 后立即回调——进程崩溃安全，**宿主掉电不安全**（RPO > 0）；
- `crates/mq-tc/src/log.rs` 的 `persist` 用 `std::fs::write` + `rename`，同样没有 `fsync`；
- `Cargo.toml` release profile 是 `panic = "abort"`，TC 侧 `unimplemented!()` 也会直接杀进程（另见 M4.3）。

## 2. 实现

### 2.1 Raft disk log（`crates/mq-raft/src/disk.rs`）

- `write_records`：`flush()` 后 `file.sync_data()`（仅数据，避免元数据开销）。
- `rewrite`（压缩/truncate/purge 使用）：`flush()` → `sync_all()` → `rename` → `sync_parent_dir()`（Unix 下 fsync 目录项）。
- 新增：
  - `FSYNC_COUNT: AtomicU64` 与 `pub fn fsync_count()`（测试与诊断用）；
  - `fsync_enabled()`：默认开启，`MQ_RAFT_FSYNC=0`/`false` 可关闭（仅用于吞吐实验，代价是 RPO>0）。
- `IOFlushed` 路径不变（先 `write_records` 落盘，再 `inner.append(..., callback)`），因此回调语义由「页缓存」升级为「磁盘」。

### 2.2 TC log（`crates/mq-tc/src/log.rs`）

- `persist`：`File::create(tmp)` → `write_all` → `sync_all` → `drop` → `rename` → Unix 父目录 `sync_all`。
- 行为对上层不变（仍是整文件原子替换），只是落盘顺序正确。

## 3. 测试（+1）

`append_fsyncs_the_log_file`（mq-raft/disk）：
- append 一条 blank entry → `fsync_count()` 增加（证明走的是 fsync 路径而非仅 flush）；
- 关闭后重开 → `try_get_log_entries(0..10)` 有 1 条（持久化内容正确）。

TC 侧的持久化由既有 `persistent_log_survives_restart` / `status_wal_survives_restart` 覆盖（行为不变）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 173 passed / 0 failed
```

## 4. 未覆盖与风险

| 项 | 说明 |
|---|---|
| 真实掉电验证 | 需要 VM/容器断电或 fsync 故障注入；当前只能证明「调用了 fsync」 |
| 性能 | 每条 Raft append 一次 fsync，吞吐会下降；M7 用组提交（批量 write+一次 fsync）优化 |
| `MQ_RAFT_FSYNC=0` | 保留为实验开关，生产不得关闭 |
| 快照文件（Raft/TC snapshot） | 已由既有路径落盘，但未单独 fsync；M4.2 统一处理 |

## 5. 下一步

- R586：M4.2——`full_snapshot` 传输（`mq-raft/src/lib.rs` 目前返回 `Unreachable`）+ TC 侧 `unimplemented!()` 快照安装，落后副本追平。

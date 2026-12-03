# R534 · SIGTERM 优雅关闭时持久化快照

> 日期：2026-12-03  
> 结果：broker 主循环改为 `tokio::select!`，收到 SIGTERM/Ctrl-C 时先 `snapshot_now()`，再退出。

---

## 1. 背景

R520/R522 的重启测试都用 `docker rm -f`（SIGKILL），依赖：
- 每 entry 持久化 `{applied,total}`；
- 快照 60s 一次。

正常 `docker stop`/K8s 驱逐会先发 SIGTERM，原有代码直接终止，没有机会落最后一次快照。

## 2. 变更

```rust
let shutdown_raft = raft.clone();     // 在 raft 移入 config 之前
tokio::select! {
    result = run(config) => result?,
    _ = shutdown_signal() => {
        if let Some(raft) = shutdown_raft {
            let _ = raft.snapshot_now().await;
        }
    }
}
```

`shutdown_signal` 同时监听 Ctrl-C 与 Unix SIGTERM。

## 3. 作用

- 正常停止时把当前 `applied/total/messages` 落入快照；
- 缩短下一次启动回放；
- `kill -9`/`docker rm -f` 仍无法覆盖，这是进程级边界。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- `docker stop` 后重启 total 是否仍一致；
- 快照写入是否拖慢停止（默认 60s 周期，快照可能较大）；
- K8s preStop/terminationGracePeriodSeconds。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```

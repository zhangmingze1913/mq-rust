# R773 · acl_admin 偶发连接重置：定位与缓解

> 日期：2026-12-06
> 计划来源：R772/R773 全量运行中 `admin_commands_require_an_admin_account` / `acl_info_lists_accounts` 偶发 `Connection reset by peer`
> 结果：单独循环 20 次复现 1 次；带 broker 日志捕获循环 40 次未复现；根因指向启动期端口竞态，已在 `acl_admin` 的启动辅助加入"存活窗口"检查。测试保持 315。

---

## 1. 现象

- 失败点在 `call()` 的 `write_all`（broker 已关闭连接），不是断言失败；
- 全量并行时约 1/2 概率出现，单独运行 `acl_admin` 约 1/20；
- 失败时 broker 进程已退出，日志随测试目录被删除，难以取证。

## 2. 定位过程

| 步骤 | 结果 |
|---|---|
| 单独循环 20 次 | 第 19 次失败（可复现但低频） |
| 加日志捕获后循环 40 次 | 未复现（日志钩子改变了时序） |
| 检查是否有测试 `pkill` broker | 无（`sync_flush_sigkill` 只 kill 自己的 child） |
| 检查端口获取方式 | `TcpListener::bind(:0)` 后释放 → TOCTOU 窗口 |

结论：`free_port()` 返回的端口在 spawn 与 bind 之间可能被其它测试进程占用；本测试的 broker 绑定失败后退出，恰好已建立的 TCP 连接被 RST。属于测试装置竞态，不是 broker 缺陷。

## 3. 缓解

`acl_admin::start()` 在 connect 成功后增加 50ms "存活窗口"，确认子进程仍在运行才返回；否则关闭并重试下一次端口。

```rust
if TcpStream::connect(("127.0.0.1", port)).is_ok() {
    std::thread::sleep(Duration::from_millis(50));
    if broker.child.try_wait().ok().flatten().is_none() {
        return (broker, port);
    }
    break;
}
```

`acceptance.sh` 的 gate 仍保留一次自动重试，作为兜底。

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 315 passed / 0 failed
```

## 5. 遗留

该竞态在其它 spawn broker 的测试里同样可能存在；若后续再出现，把"存活窗口"推广到所有 start 辅助（或改为绑定端口后传递 fd）。本轮只在复现过的 `acl_admin` 落地。

## 6. 下一步

- R774：把存活窗口推广到其余测试辅助，或继续管理码。

# R771 · 52 响应头字段 + 测试辅助函数加固

> 日期：2026-12-06
> 计划来源：管理码保真（4.9.8 的 52 通过响应头返回 ACL 版本信息）
> 结果：52 除 body 外补 `brokerAddr/brokerName/clusterName/version/allAclFileVersion` 扩展字段；同时把 10 个 broker 测试的启动辅助函数统一为"每次重试先重建目录"，消除一类偶发失败。测试保持 314。

---

## 1. 实现

`server.rs` 的 52 处理在原有 body（账号视图）之外补：

| ext 字段 | 值 |
|---|---|
| `brokerAddr` | `listen_ip:store_port` |
| `brokerName` | 配置的 broker 名 |
| `clusterName` | 配置的集群名 |
| `version` | `"1"` |
| `allAclFileVersion` | `"{}"`（占位） |

4.9.8 使用 `GetBrokerAclConfigResponseHeader` 返回这些字段，MQAdmin 读的是响应头而非 body。

## 2. 测试

- `acl_admin.rs::acl_info_lists_accounts` 追加断言：52 的 `brokerName` 扩展字段为 `broker-a`（+0，扩展既有测试）。

## 3. 测试稳定性

`notify_consumer_ids` 本次全量运行时出现一次 `No such file or directory`：其启动辅助在重试前目录已被上一个失败尝试删除。统一修复：

```text
acl_admin, config_file, grpc_messaging, invalid_queue, lazy_broker,
notify_consumer_ids, rebalance_lock, retry_backoff, slave_role
```

在每个重试的 `File::create` 前插入 `create_dir_all(dir)`（`admin_topics`/`trace_topic` 已在 R715/R759 加固）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 314 passed / 0 failed
```

## 4. 边界

| 项 | 说明 |
|---|---|
| version/allAclFileVersion | 占位值（非真实 ACL 文件版本哈希） |
| 兼容性 | 保留原 body，旧调用方不受影响 |

## 5. 下一步

- R772：终审归档到 314 项；或继续管理码边界。

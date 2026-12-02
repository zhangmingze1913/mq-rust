# R472 · Raft add/remove 集成测试

> 日期：2026-12-02  
> 结果：新增 `fourth_node_is_added_and_removed`，在进程内启动 3 节点、加入 4 号、再移除，members 正确变化；测试数 136。

---

## 1. 测试

```text
3 节点 start_persistent，peers 1-4，仅 1 号 initialize
4 号以 peers 1-4、不 initialize 启动（idle）
等待 leader
leader.add_node(4, addr4)
  -> members 含 4
leader.remove_node(4)
  -> members 不含 4
```

## 2. 意义

- 覆盖此前只在手工 Docker 环境验证的 `/raft/add` `/raft/remove` 路径；
- 复现 R436（只 1 号建群）与 R437（ReplaceAllVoters）的组合；
- CI 可直接跑，不依赖 K8s/Docker。

## 3. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 进程内单机多端口，不覆盖真实网络分区；
- 不验证 K8s StatefulSet 缩容；
- 测试耗时约 0.8s。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```

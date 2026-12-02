# R471 · K8s 扩缩容脚本 mock 测试

> 日期：2026-12-02  
> 结果：新增 `scripts/test-k8s-scale.sh`，用假 kubectl 跑通 add 4 / remove 3 的调用与解析。

---

## 1. 做法

- 临时目录伪造 `kubectl`；
- `/raft/state` 返回 `leader=1`；
- `/raft/add` 返回 `{"added":4}`；
- `/raft/remove` 返回 `{"removed":4}`；
- 记录每次 kubectl 参数。

## 2. 断言

```text
scale-raft.sh add 4    -> 输出含 "added":4，调用含 /raft/add?node=4
scale-raft.sh remove 3 -> 输出含 "removed":4，调用含 /raft/remove?node=4
```

实测：

```text
scale-raft mock: OK
```

## 3. 意义

- 无 K8s 环境下验证脚本参数、leader 查找、add/remove 拼接；
- 不验证真实 kubectl/PVC/网络。

## 4. 运行

```sh
sh scripts/test-k8s-scale.sh
```

## 5. 质量门禁

```text
workspace: 135 项通过（脚本改动）
```

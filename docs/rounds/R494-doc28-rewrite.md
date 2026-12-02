# R494 · 重写 docs/28 剩余规划（原文件乱码）

> 日期：2026-12-03  
> 结果：`docs/28-剩余规划-排除5万.md` 原为 GBK/UTF-8 乱码，已重写为当前真实状态，并补齐 R381–R492 的完成项。

---

## 1. 更新内容

- 轨迹分页：标记 R381 已完成；
- K8s 动态节点：Docker 实测 ✅，K8s 仅清单 + mock，未真实运行；
- Raft RPC bincode/LZ4：已完成；
- CommitLog 组提交：已完成，需 `--group-commit`；
- CQ/dedup 锁拆分：已完成；
- index_log 异步：可选，默认同步；
- 性能：leader 分流、writer 等待仍受阻于 4 CPU WSL。

## 2. 验证

```text
workspace: 138 项通过（文档改动）
```

## 3. 边界

- 文档状态以已有轮次报告为准；
- 未新增实测。

## 4. 质量门禁

```text
workspace: 138 项通过
```

# R919 · 结构重组后的 quick 回归

> 日期：2026-12-08
> 目标项：3）集成测试
> 结果：7 轮模块拆分（R903–R916）后 `acceptance.sh quick` 全绿：QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=339，所有阶段 PASS。

---

## 1. 执行

```bash
bash scripts/acceptance.sh quick
```

覆盖：gate（fmt/clippy/339 测试）+ sdk4 + sdk5 + sdk_lazy + admin_smoke。

## 2. 结果

| 阶段 | 结果 |
|---|---|
| gate | **PASS** |
| sdk4 | **PASS** |
| sdk5 | **PASS** |
| sdk_lazy | **PASS** |
| admin_smoke | **PASS** |

```text
QUICK_EXIT=0
RETRY_COUNT=0
TOTAL=339
```

## 3. 意义

- 证明 `store/` 模块拆分（append/read/offsets/admin/half/replica/subscriptions/index_keys）与新增的 6 个集成测试没有引入行为回归；
- 覆盖真实 SDK（4.9.8 / 5.x）、lazy 启动与管理面。

## 4. 验证

本轮只改文档；代码为 R916 提交态（339 项测试）。

## 5. 下一步

- R920：开始 docs/44 的"SEND 解析复用"第一步（提取 `parse_send_message`，无行为变化）；
- 或补 release 下异步 group-commit 影响的测量。

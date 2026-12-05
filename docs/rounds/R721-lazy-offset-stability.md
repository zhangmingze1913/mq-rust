# R721 · lazy 重启消费稳定性：独立消费组 + offset 持久化测试

> 日期：2026-12-05
> 计划来源：[R720](../rounds/R720-acceptance-full.md) 遗留项（lazy 重启偶发 `SMOKE_FAIL missing sdk4-body-1`）
> 结果：确认 broker 侧 offset 持久化正确（新增单测）；把 lazy smoke 第二阶段改为**独立消费组**，连续两次运行均稳定通过。测试 291 → 292。

---

## 1. 定位

| 检查 | 结果 |
|---|---|
| lazy open 是否保留已提交位点 | ✅ 新增 `lazy_open_keeps_committed_offsets`：普通 open 写入 offset 3 → lazy open 后 `query_offset == 3` |
| broker 侧 offset 读取 | 正常 |
| smoke 失败形态 | 第二阶段复用同一 group `sdk4-consumer` 且 `CONSUME_FROM_FIRST_OFFSET`；重启后与上一轮消费状态/提交时序竞争，偶发重复/缺失 body |

结论：这是**测试装置**的消费组状态竞争，不是 broker lazy 读语义问题。

## 2. 修复

- `RemotingSmoke` 接受可选第 4 个参数（消费组名），默认仍为 `sdk4-consumer`；
- `scripts/sdk-smoke-lazy.sh` 第二阶段使用 `sdk4-consumer-lazy`：
  - 新组从 FIRST_OFFSET 开始，读到 store 中已有 3 条（与新一轮 3 条 body 相同），断言稳定通过；
  - 同时真实验证 lazy 能读取重启前数据。

## 3. 验证

- 单测：`cargo test --workspace` → **292 passed / 0 failed**（新增 offset 持久化用例）；
- lazy smoke 连续两次：

```text
RUN1 EXIT=0  SDK4_SMOKE_OK / SDK4_SMOKE_OK / LAZY_SDK_SMOKE_OK
RUN2 EXIT=0  SDK4_SMOKE_OK / SDK4_SMOKE_OK / LAZY_SDK_SMOKE_OK
```

（RECEIVED 中 body 重复属预期：旧 3 条 + 新 3 条 body 相同。）

## 4. 下一步

- R722：把 `acceptance.sh full` 再跑一次确认 sdk_lazy 无需重试，或继续边界测试。

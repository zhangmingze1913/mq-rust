# R717 · lazy 启动 + 官方 4.9.8 SDK 端到端验证

> 日期：2026-12-05
> 计划来源：[37-1.0 预览发行说明](../37-1.0预览发行说明.md)（lazy 非默认，需要端到端证据）
> 结果：新增 `scripts/sdk-smoke-lazy.sh`：同一 store 先由普通 broker 写入/消费，再以 `--lazy-startup` 重启，官方 4.9.8 SDK **再次完整生产+消费成功**。Rust 测试保持 291。

---

## 1. 脚本流程（`scripts/sdk-smoke-lazy.sh`）

1. 启动 namesrv + 普通 broker（store `/tmp/lazy-sdk-store`）；
2. `tools/sdk-smoke-4x` 运行 RemotingSmoke（生产 3 条 + 消费 3 条）→ `SDK4_SMOKE_OK`；
3. 停止 broker，**同一 store 以 `--lazy-startup` 重启**；
4. 再次运行 RemotingSmoke → `SDK4_SMOKE_OK`（lazy 下写入继续按 CQ 长度追加、消费走 CQ 按需读取）；
5. 检查 `/health` 返回 `ok`；`/index/query` 在 lazy 下为空（已知限制，仅记录不判定失败）；
6. 输出 `LAZY_SDK_SMOKE_OK`。

## 2. 实测（退出码 0）

```text
== phase 1: normal broker
SDK4_SMOKE_OK
== phase 2: lazy restart
SDK4_SMOKE_OK
== phase 3: broker health (index queries stay empty in lazy mode)
ok
{"count":0,"limit":10,"messages":[],"offset":0}
LAZY_SDK_SMOKE_OK
```

## 3. 结论

- **lazy 启动对官方 4.9.8 SDK 透明**：生产、消费、位点提交在 lazy 模式下均正常；
- lazy 下 id/key 索引未加载，`/index/query` 为空（R685/R686 已说明；`message_by_id`/`VIEW_MESSAGE_BY_ID` 按需构建索引可用）。

## 4. 复现

```bash
scripts/sdk-smoke-lazy.sh
```

需要 JDK 17+ / Maven / cargo；脚本自带 namesrv 与 broker 启停与清理。

## 4.1 后续（R738/R739）

lazy 下的 `/index/query` 已由 R738 改为按需扫描 CQ，R739 起本脚本 phase 3 **断言**查询结果非空（实测 6 条），不再只是记录空结果。

## 5. 下一步

- R718：把该脚本纳入最终审计矩阵，或继续补齐剩余管理码语义。

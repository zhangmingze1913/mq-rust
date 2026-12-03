# R533 · 更新剩余规划（R505–R532）

> 日期：2026-12-03  
> 结果：`docs/28-剩余规划-排除5万.md` 更新到 R533，纳入 Raft 持久化、组提交封顶、选举超时、K8s peers 的完成状态与新的缺口。

---

## 1. 更新内容

完成项新增：

- Raft 持久化正确性：bincode R505、快照 total R513/R514、applied total R518/R519/R521、三次重启 R522；
- 选举参数可调 R525/R526；
- K8s 引导 peers R500；
- CommitLog 合并按消息数封顶 R528/R529，`MQ_COMMIT_COALESCE_MAX` 可配 R530。

修正过时描述：

- 删除“applied 节流”（已改为每 entry 写）；
- 删除“需要 `--group-commit` 才启用”的旧措辞；
- 删除“删除 broker-0 停留 1000”（已在 Docker 修复）。

新增缺口：

- 600s 失败约 10%，疑似客户端 3s 超时；
- cap 1024/2048/4096 受控对比未完成；
- 安全 purge 未做，日志增长；
- `messages`（尾部）与 `total_messages`（累计）语义需固定。

## 2. 验证

```text
workspace: 140 项通过（文档改动）
docs consistency: OK
```

## 3. 边界

- 文档只反映当前证据；
- 不宣称 5 万 TPS / 1.0。

# R469 · 关闭 index_log 60s：index_log_us=0，但吞吐未提升

> 日期：2026-12-02  
> 结果：`--no-index-log` 生效，`index_log_us=0`；60s 发送 90,368，p50 153ms，受环境波动影响，未显示吞吐提升。

---

## 1. 首次 60s

启动后立刻压测失败，`apply_messages=0`，broker 日志无错误；判断为启动竞争，非开关问题。

## 2. 20s 预热

```text
sent=49,152
failed=0
p50=226ms
p99=1,100ms
```

## 3. 60s（预热后）

```text
sent=90,368
failed=2,560
received=91,904
p50=153ms
p99=6,476ms
```

| broker | apply | persist | maps | index_log | index_file |
|---|---|---|---|---|---|
| broker-1 | 20.3M | 7.19M | 7.34M | **1** | 0.49M |
| broker-2 | 18.8M | 13.3M | 0.73M | 0 | 0.49M |
| broker-3 | 19.6M | 13.5M | 1.34M | 2 | 0.51M |

## 4. 判断

- 开关正确：`index_log_us` 归零；
- 本次吞吐未高于开启时（R464 227k），环境波动大，不能证明收益；
- leader 的 `index_maps` 7.3M 仍明显高于 follower，说明 leader 写路径还有其它偏斜。

## 5. 后续

- 同一环境 A/B 各 3 次；
- 拆分 leader/follower 的 map 插入差异；
- 评估 index_log 异步化而非关闭。

## 6. 质量门禁

```text
workspace: 135 项通过（代码未变）
```

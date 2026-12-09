# R962 · CQ 全局写锁收敛（锁作用域重构）

> 日期：2026-12-09
> 目标：去除 append 路径上的全局串行点
> 结果：`append_cq` 由"全程持 CQ 表写锁"改为"读锁快路径 + 每队列锁"；A/B 中性（宿主漂移），
> 保留重构用于锁作用域正确性；功能 350 项全绿。

---

## 1. 发现

`append_cq`（每条消息的 ConsumeQueue 写入）在**持有 `self.cq` 写锁**的情况下：

- 查找/打开 CQ 文件句柄；
- 锁住该队列的 `Mutex<ConsumeQueue>` 并写入 CQ 记录。

即：所有主题/队列的 CQ 写被一把全局写锁串行化，文件写也在锁内。

## 2. 重构

- 快路径：`cq.read()` 取到已有句柄后立即释放读锁（读锁可并发），只持每队列 mutex 写 CQ；
- 慢路径：仅首次打开新队列时取写锁插入句柄，随后同样走每队列 mutex；
- CQ 记录写入逻辑抽为 `append_cq_entry`，避免两处重复；
- 锁顺序保持"表锁 → 队列锁"，与 `append_cq_batch` 一致，无反转。

## 3. A/B（HEAD vs 重构，交替 3 对，23k 样本）

```text
base1 5,737 TPS（首个冷启动异常）  base2 13,387  base3 12,516
cq1  13,495                        cq2 12,099   cq3 12,384
```

- 去掉冷启动异常后，base 中位 12,516、cq 中位 12,384 → **中性**（噪声内）；
- 本次测量期间宿主吞吐整体从 ~17k 降到 ~12.5k（同一二进制、同一脚本），
  跨时间绝对值不可比，只采用同批交替对照；
- `append_register_us` 同样被宿主抖动主导（21.9–124.6µs），不用于判定。

## 4. 结论

- 重构本身是锁作用域修正（文件写不再持有全局写锁），对正确性无影响，350 项测试全绿；
- 在当前宿主与客户端下未观察到吞吐提升；保留以消除结构性串行点，供后续批量化收益叠加。

## 5. 下一轮（R963）

1. 双客户端 + `top` 采样 broker CPU（本轮的采样脚本未完成），确认是否 CPU 饱和；
2. 若 CPU 饱和：热点在 register/encode，评估消息编码复用、锁分片；
3. 若锁串行仍在：把单条 CQ 写改为批量（每线程累积后 `append_cq_batch`）；
4. 继续同批 A/B（≥3 对）+ p99，并同步 docs/42。

## 6. 验证

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
docs consistency → OK (tests=350, round=R962)
```

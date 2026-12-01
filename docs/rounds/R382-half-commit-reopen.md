# R382 · 事务提交重启幂等测试

> 日期：2026-12-01  
> 结果：新增测试验证 Half 提交后重启不重复、Op 已记录、pending_half 为空。

---

## 1. 测试

```text
prepare_half(HALF-REOPEN-1)
commit_half(tx)
drop store
reopen
read orders -> 1 条，msg_id=HALF-REOPEN-1
is_op_done = true
pending_half_count = 0
```

## 2. 验证

```text
mq-broker lib: 56 项通过
workspace: 122 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 只模拟正常 close/reopen，不是进程 kill；
- 未覆盖写入中途断电；
- 未验证多分片并发提交。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（122 项）
```

# R477 · 发现测试集群未开 group-commit；开启后 p99 940ms

> 日期：2026-12-02  
> 结果：`writer_encode_us/writer_write_us` 为 0，说明此前 60s 都没走 CommitWriter；加 `--group-commit` 后 221,952/60s，p99 从 2,326ms 降到 940ms。

---

## 1. 发现

R476 首次 60s：

```text
writer_encode_us=0
writer_write_us=0
```

原因：`mq-broker --group-commit` 默认 false，host `start-kiri.sh` 没有该参数，因此 R443/R457 的 writer 路径从未被压测。

## 2. 开启 group-commit

```text
--group-commit
```

60s：

```text
sent=221,952
failed=512
received=222,464
p50=109ms
p99=940ms
```

对比未开启：

```text
sent=84,992
p50=240ms
p99=2,326ms
```

## 3. writer 分段

leader：

| 段 | µs |
|---|---|
| writer_encode | 122,295（0.55µs/条） |
| writer_write | 2,128,856（9.6µs/条） |
| persist 总 | 12,701,662 |
| apply | 24,688,710 |

- 编码不是问题；
- CommitLog 写 2.1M；
- persist 仍比 encode+write 多约 10M，主要是 writer 队列/等待/合并路径。

## 4. 判断

- group-commit 对 p99 明显有利；
- 后续压测必须显式开启；
- 需继续拆 writer 等待时间。

## 5. 质量门禁

```text
workspace: 136 项通过（代码未变）
```

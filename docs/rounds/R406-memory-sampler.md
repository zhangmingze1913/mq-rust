# R406 · 内存采样脚本入库

> 日期：2026-12-01  
> 结果：新增 `scripts/sample-memory.sh`，用于压测期间每 20s 采集三个 broker 的内存/CPU。

---

## 1. 脚本

```sh
sh scripts/sample-memory.sh 40 20 > /tmp/samples.txt
```

输出：

```text
20:44:17
mq-broker-1 27.98MiB / 9.715GiB 0.26%
...
```

## 2. 用途

- 复现 R405 的 28MB → 1.45GB 增长；
- 对比修复前后的内存曲线；
- 不需要进入容器或暴露 metrics 端口。

## 3. 验证

```text
workspace: 130 项通过（脚本改动）
```

## 4. 边界

- 依赖 Kiri 的 docker socket；
- `docker stats --no-stream` 有约 1s 开销；
- 只采容器级内存/CPU，不含堆明细。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

# R315 · 4C10G 全链路有效基线（60s/300s）

> 日期：2026-11-30  
> 结果：清理残留 smoke 容器后，4C10G 60s/300s 全链路成功；60s 104,960 条、p99 936ms；300s 313,600 条、p99 4.23s。

---

## 1. 环境与修复

- 停止 `m7s-server` / `kiri-k8s`；
- 重建 `mq-rust-test:latest`；
- 发现残留 `vivid_kalam` smoke 容器持续注册 producer，导致 smoke 挂起；
- `docker rm -f` 后 smoke 正常：

```text
RESULT received=15 asyncOk=5 send=true
```

## 2. 60s

```text
2P/4C batch256
sent=104,960
failed=512
received=105,728
p50=262ms
p99=936ms
```

## 3. 300s

```text
sent=313,600
failed=19,200
received=318,720
p50=262ms
p99=4,233ms
```

失败率约 6.1%。

## 4. 与历史数据对照

| 环境 | 时长 | sent | failed | p50 | p99 |
|---|---|---|---|---|---|
| 4C10G | 60s | 104,960 | 512 | 262ms | 0.94s |
| 4C10G | 300s | 313,600 | 19,200 | 262ms | 4.23s |
| 4C10G（历史） | 300s | 435,968 | 7,424 | 191ms | 7.87s |
| 2C8G | 600s | 353,152 | 15,104 | 188ms | 18.37s |

- 60s 吞吐约为历史 300s 的 1/4 比例合理；
- 300s 吞吐低于历史最好值，失败率更高；
- p99 优于历史 300s。

## 5. 结论

- 4C10G 有可复现基线，但仍有失败；
- 需要排查 19,200 失败的来源（背压/超时/重试）；
- 下一步可做 release 构建 + 更高 batch 的对照。

## 6. 质量门禁

```text
Rust workspace: 114 项通过（代码未变）
```

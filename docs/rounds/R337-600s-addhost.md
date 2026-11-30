# R337 · 600s 1.286M（add-host 修复 namesrv fake-ip）

> 日期：2026-11-30  
> 结果：压测容器显式 `--add-host mq-ns:<容器IP>` 后，4C10G 600s 达到 1,286,144 发送、p50 74ms、p99 34.5s。

---

## 1. 根因

600s 失败时异常：

```text
RemotingTimeoutException: wait response on channel <198.18.0.114:9877> timeout
```

`198.18.0.0/15` 是宿主机 Clash 的 fake-ip 段。容器内 `mq-ns` 偶尔解析到 fake IP，导致 namesrv 路由请求超时。

## 2. 修复

启动 smoke/压测容器时：

```text
docker inspect mq-ns -> 172.18.0.2
docker run --add-host mq-ns:172.18.0.2 ...
```

`run-kiri-bench.ps1` 已自动解析并注入 `--add-host`。

## 3. 600s

```text
2P/4C batch256 600s
sent=1,286,144
failed=43,008
received=1,350,400
p50=74ms
p99=34,532ms
```

失败率约 3.3%，吞吐约 2,144/s。

## 4. 对照

| 场景 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| R336 60s | 461,824 | 1,024 | 63ms | 1.12s |
| R336 300s | 700,928 | 11,264 | 70ms | 7.94s |
| **R337 600s** | **1,286,144** | 43,008 | **74ms** | 34.5s |

## 5. 判断

- fake-ip DNS 是 600s 路由超时的主要原因；
- 600s 吞吐已是目前最好；
- p99 34.5s 仍偏高，可能与重试/长尾有关。

## 6. 质量门禁

```text
Rust workspace: 115 项通过（脚本改动，未改 Rust）
```

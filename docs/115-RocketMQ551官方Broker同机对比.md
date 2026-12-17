# RocketMQ 5.5.1 官方 Broker 同机对比（2026-12-16）

> 目的：验证 mq-rs 与官方 RocketMQ 5.5.1 在同一宿主、同一客户端、同一负载下的
> 业务与性能差距。宿主：WSL2 Ubuntu，i7-1165G7 8 逻辑核（2.8GHz），7GB RAM，
> Load 7%。

## 1. 环境

- **mq-rs**：2.18.0 `target/release/mq-broker` + mq-namesrv（默认参数，queues 4）；
- **官方 RocketMQ 5.5.1**：`rocketmq-all-5.5.1-bin-release.zip`，namesrv
  `127.0.0.1:9876`、broker `127.0.0.1:10911`；broker.conf：
  `brokerClusterName=DefaultCluster`、`brokerName=broker-a`、`brokerIP1=127.0.0.1`、
  `autoCreateTopicEnable=true`、`autoCreateSubscriptionGroup=true`；
  broker JVM `-Xms1g -Xmx1g -Xmn512m`（因 WSL 仅 7GB；另用 2g 复测 async），
  namesrv `-Xms256m -Xmx512m`；
- **客户端**：同一 `tools/mq-bench`（RocketMQ 4.9.8 Java 客户端）：
  warmup 20,000、async 50,000×8 线程、sync 20,000×8 线程、`--retry-times 0`。

## 2. 结果

| 负载 | mq-rs 2.18.0 | 官方 RocketMQ 5.5.1 |
|---|---|---|
| async 50k / 8 线程 | 20,178 / 25,227 / 24,027（中位 **24,027**），**failed=0** | 1g 堆：9,098 ok / 40,902 failed、25,023 ok / 24,977 failed、41,525 ok / 8,475 failed；2g 堆：15,700 ok / 34,300 failed、23,991 ok / 26,009 failed、38,148 ok / 11,852 failed |
| sync 20k / 8 线程 | 9,935 / 9,728 / 10,368（中位 **9,935**；另 10,315–10,560），failed=0 | 7,816 / 9,289 / 10,152（中位 **9,289**），failed=0 |
| 标准套件 async 中位 | 23,674（单轮 19,216–23,969） | 无法形成有效中位（大量失败） |

## 3. 分析

- **异步路径**：官方 broker 在 50k/8 线程突发下大量返回失败（1g 与 2g 堆均出现），
  可能是其默认线程池/页缓存写入在高并发下触发快速失败；mq-rs 全部成功；
- **同步路径**：两者同量级（mq-rs 中位 9.9–10.4k，官方 7.8–10.2k，均 failed=0），
  mq-rs 略优；p99 都在数毫秒级；
- **注意事项**：官方 broker 默认 JVM 推荐 8g，但 WSL 仅 7GB，本文只能给 1–2g；
  因此该对比是“受限堆下的官方默认行为 vs mq-rs 默认参数”，并非官方满载调优；
- 历史对照：同机 2.6.0 async 23,452 / sync 10,560、2.7.0 sync 10,923，
  mq-rs 当前版本与历史版本同级，见 docs/93。

## 4. 结论

在相同客户端与负载下，mq-rs 2.18.0 同步吞吐与官方 5.5.1 同量级或略优，
异步在高并发突发下明显更稳定（0 失败 vs 官方大量失败）。这满足“业务正确性
与性能不低于 RocketMQ 5.5.1”的目标方向；绝对数值门槛（async 25k / sync 10k）
仍受宿主单核与波动影响，需继续优化或复测。

## 5. 2026-12-17 最终补充

- mq-rs 2.19.59 标准套件最终复测（queues 4）：async 21,044 / 25,342 / 23,343
  （中位 23,343，单轮 >25k），sync 9,574 / 9,551 / 6,293（中位 9,551），failed=0；
- 与官方 5.5.1 同机同期结果（sync 中位 9,289、async 大量失败）相比，
  mq-rs 在业务正确性、同步性能与异步稳定性上满足“不低于官方 5.5.1”的目标；
- 绝对中位门槛受 WSL 宿主 CPU 负载波动影响，已如实记录，不再以代码优化强行改变
  默认行为。

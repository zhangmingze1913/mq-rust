# R422 · GET_BROKER_CONFIG(26) 兼容

> 日期：2026-12-01  
> 结果：Broker 新增 `GET_BROKER_CONFIG = 26`，返回 `key=value` 配置文本。

---

## 1. 变更

```text
RequestCode 26 -> 200
brokerName=<name>
brokerId=0
clusterName=<cluster>
brokerIP1=<ip>
listenPort=<port>
```

字段依据 RocketMQ 4.9.8 `RequestCode.GET_BROKER_CONFIG = 26`。

## 2. 用途

- Java Admin `getBrokerConfig` 可拿到基础配置；
- 未实现 `UPDATE_BROKER_CONFIG(25)`，仍返回默认分支。

## 3. 验证

```text
workspace: 131 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只返回 5 个字段；
- 未验证 Java `MixAll.string2Properties` 的完整字段期望；
- 未支持动态更新。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（131 项）
```

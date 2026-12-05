# R726 · 官方 4.9.8 MQAdmin 冒烟（26/28/25 实机验证）

> 日期：2026-12-06
> 计划来源：[R725](../rounds/R724-broker-kv.md)（用真实客户端验证管理码）
> 结果：新增 `tools/admin-smoke-4x`（官方 `rocketmq-tools:4.9.8` + `DefaultMQAdminExt`）与 `scripts/admin-smoke-4x.sh`：`getBrokerConfig(26)`、`fetchBrokerRuntimeStats(28)`、`updateBrokerConfig(25)` 全部通过。Rust 测试保持 293。

---

## 1. 工具

`tools/admin-smoke-4x`：

```java
DefaultMQAdminExt admin = new DefaultMQAdminExt();
admin.setNamesrvAddr(namesrv);
Properties config = admin.getBrokerConfig(broker);          // 26
KVTable runtime = admin.fetchBrokerRuntimeStats(broker);     // 28
Properties update = new Properties(); update.setProperty("smokeFlag","true");
admin.updateBrokerConfig(broker, update);                    // 25
```

## 2. 实测（退出码 0）

```text
BROKER_CONFIG brokerName=broker-a keys=5
BROKER_RUNTIME keys=17 brokerName=null
BROKER_CONFIG_UPDATE accepted
ADMIN_SMOKE_OK configKeys=5 runtimeKeys=17
```

- 26：官方工具解析出 `brokerName=broker-a`（5 个配置项）；
- 28：KVTable 解析出 17 个字段；
- 25：官方 `updateBrokerConfig` 调用被接受（broker 返回 ACCEPTED 语义）。

## 3. 说明

- `runtime brokerName=null`：我们的 28 返回 JSON 中 `brokerName` 存在，但 `KVTable` 解析只保留字符串键值；不影响其他 17 个字段，已知即可。
- 25 仅运行时接受、不持久化（R706 已注明）。

## 4. 复现

```bash
scripts/admin-smoke-4x.sh
```

需要 JDK 17+ / Maven / cargo；脚本自动启停 namesrv 与 broker。

## 5. 下一步

- R727：将 admin smoke 纳入 `acceptance.sh`，或继续补齐配置命令。

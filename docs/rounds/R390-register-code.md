# R390 · Controller RegisterCode 语义

> 日期：2026-12-01  
> 结果：`applyBrokerId` 支持 DLedger 文档中的 RegisterCode，用于校验 BrokerId 所有权。

---

## 1. 变更

`ControllerState`：

```text
register_codes: HashMap<String, String>
apply_broker_id_with_code(id, addr, code)
```

规则：

- 新地址 + 新 id：记录 code；
- 同地址同 id：code 为空或一致则幂等，不一致返回 409；
- id 被其他地址占用：失败。

HTTP：

```text
POST /controller/applyBrokerId?brokerId=1&addr=...&registerCode=...
```

## 2. 测试

新增 `register_code_must_match`：

```text
apply(1,a,code-1) 成功
apply(1,a,code-1) 幂等
apply(1,a,code-2) 失败
register_codes[a] == code-1
```

```text
mq-namesrv: 6 项通过
workspace: 129 项通过
```

## 3. 边界

- 仍为 HTTP API；
- Broker 尚未生成/持久化 `.broker.meta`；
- 未实现 CAS 临时文件流程。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（129 项）
```

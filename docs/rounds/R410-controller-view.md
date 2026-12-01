# R410 · Broker 缓存 Controller 视图并暴露 `/controller/view`

> 日期：2026-12-01  
> 结果：心跳线程把 Controller 响应体写入 `controller-view.json`；Admin 新增 `GET /controller/view`，可查看 master/epoch/syncStateSet。

---

## 1. 变更

心跳响应：

```text
HTTP body -> <store>/controller-view.json（临时文件 + rename）
```

Admin：

```text
GET /controller/view
200 -> 最近一次 Controller 心跳响应体
404 -> 尚未收到
```

## 2. 测试

扩展 `controller_admin`：

```text
GET /controller/view -> 404
写 controller-view.json
GET /controller/view -> master/epoch 字段
```

## 3. 验证

```text
mq-broker controller_admin: 通过
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仅缓存原始 JSON，不解析；
- 未用 master 结果做路由/只读决策；
- 视图文件每 30s 覆盖一次。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```

# R497 · kind 集群内 FullLink 冒烟

> 日期：2026-12-03  
> 结果：在 kind 单节点集群内以 Pod 运行 `MqRustFullLink`，20s `sent=512 failed=832 received=1280`，p50 8.2s；功能打通，性能受 4 CPU 单节点限制。

---

## 1. 部署

已有 `mq-rust` namespace、3 broker、namesrv。

镜像：

```text
mq-rust:latest       已加载
mq-rust-test:latest  已加载
```

## 2. 运行

```text
kubectl -n mq-rust run full-link \
  --image=mq-rust-test:latest --image-pull-policy=IfNotPresent \
  --restart=Never --command -- \
  java -cp '/app/out:/app/lib/*' MqRustFullLink \
  mq-rust-namesrv:9877 K8S_R497 2 4 20 64 1000
```

> 第一个参数必须是 `host:port`，不能拆成两个。

## 3. 结果

```text
FULL_LINK_RESULT sent=512 failed=832 received=1280
p50ms=8204 p99ms=27257 seconds=20
```

- 生产/消费链路在 K8s 内打通；
- 发送失败率高、p50 8.2s，单节点 4 CPU 同时跑 3 broker + namesrv + 客户端；
- 不能作为性能结论。

## 4. 意义

- K8s 部署、Service DNS、namesrv 路由、broker 存储路径均可用；
- 与 R496 的 3→4→3 扩缩容一起，覆盖 K8s 功能路径。

## 5. 边界

- 单节点 kind，无 anti-affinity；
- 未做多节点/多副本调度；
- 未在 K8s 内跑 600s；
- 未验证 PVC 持久化（kind local-path）。

## 6. 质量门禁

```text
workspace: 138 项通过（代码未变）
```

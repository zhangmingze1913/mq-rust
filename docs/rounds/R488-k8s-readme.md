# R488 · 重写 K8s README（原文件乱码）

> 日期：2026-12-03  
> 结果：`deploy/k8s/README.md` 原为 GBK/UTF-8 乱码，已重写为清晰的 manifest 索引、部署、动态扩缩容与验证说明。

---

## 1. 内容

- manifest 表：mq-rust.yaml、raft3/raft4、raft3-dynamic、kind-*、scale-raft.sh；
- 镜像构建与 kind load；
- 端口：10921/19301/9090/9091；
- 动态扩缩容命令；
- 验证方式：YAML 解析、mock scale 测试；
- 已知缺口：PVC 清理、namesrv 路由、NetworkPolicy/HPA/PDB。

## 2. 验证

```text
workspace: 137 项通过（文档改动）
```

## 3. 边界

- 仍无真实 K8s 运行；
- 未改 manifest 本身。

## 4. 质量门禁

```text
workspace: 137 项通过
```

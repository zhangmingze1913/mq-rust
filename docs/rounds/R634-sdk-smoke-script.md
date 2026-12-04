# R634 · 一条命令的 SDK 冒烟回归（`scripts/sdk-smoke.sh`）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G17（4.9.8 互操作回归）
> 结果：新增 `scripts/sdk-smoke.sh [4x|5x|all]`，一条命令完成构建、起 namesrv/broker、跑官方 SDK 收发并汇总结果；4.9.8 通道通过（退出码 0）。测试保持 230。

---

## 1. 入口

```bash
scripts/sdk-smoke.sh 4x     # 官方 rocketmq-client:4.9.8，必须通过
scripts/sdk-smoke.sh 5x     # 官方 rocketmq-client-java 5.2.2，当前为已知失败（tracked）
scripts/sdk-smoke.sh all    # 先 4x 再 5x，任一失败即非零退出
```

特性：

- 自动挑选空闲端口（4x 用 namesrv 端口，broker 端口 = +10；5x 用 Remoting 端口，gRPC = +3）；
- 自动去除子脚本的 CRLF（Windows 检出常见问题）；
- 统一汇总 `4.9.8 SDK: pass/fail`、`5.x SDK: pass/fail`，失败返回非零；
- 复用现有 `tools/sdk-smoke-4x/run-smoke.sh` 与 `tools/sdk-smoke/run-smoke.sh`，不重复实现。

## 2. 实测

```text
$ scripts/sdk-smoke.sh 4x
== 4.9.8 SDK smoke (namesrv port 24577) ==
SENT ... status=SEND_OK ×3
RECEIVED sdk4-body-2 / sdk4-body-0 / sdk4-body-1
SDK4_SMOKE_OK
== summary ==
4.9.8 SDK: pass
5.x SDK:   not-run
SCRIPT_EXIT=0
```

## 3. 说明

| 项 | 说明 |
|---|---|
| 依赖 | cargo、JDK 17+、Maven、openssl（5x 自签证书）、首次需访问 Maven Central |
| 5x 现状 | 仍卡在 send（R630/R631 结论），脚本如实报 `fail`，不阻塞 4x 回归 |
| 与 CI | 当前为手动/本轮验证入口；后续可挂到发布前检查 |
| 端口 | 随机端口降低与并行测试冲突的概率 |

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 230 passed / 0 failed
scripts/sdk-smoke.sh 4x → SCRIPT_EXIT=0（3 发 3 收）
```

## 5. 下一步

- R635：继续 5.x QueryRoute 字段级 diff（对齐上游 broker 响应），或补 `/scripts` 下的 namesrv 注册集成脚本。

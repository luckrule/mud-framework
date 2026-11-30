# mud-framework

基于 Bun + TypeScript 的通用 MUD 游戏框架。

## 快速开始

```bash
bun install                       # 安装依赖并启用 Git 钩子
bun run test                      # 仓库内全部测试
sh scripts/ci.sh --skip-install   # 完整门禁
```

想先看到双进程跑起来：在仓库根执行 `bun run examples/minimal/src/portal.ts`，另开终端执行 `bun run examples/minimal/src/client.ts`。端口、数据目录与健康检查见 `examples/minimal/README.md`；生产装配约束见 `docs/INTEGRATION.md` 的「容量、健康与部署」，TLS 由反向代理或具体传输实现终止，明文 WS 不直接暴露到不可信网络。

基准（含 `bench:switch`）不进 CI 门禁，也不做性能断言。

## 文档

- [PROTOCOL](docs/PROTOCOL.md)：客户端线格式、进程间握手顺序、错误码语义。
- [INVARIANTS](docs/INVARIANTS.md)：产品承诺。
- [INTEGRATION](docs/INTEGRATION.md)：双进程装配与部署约束。
- [RESPONSIBILITY](docs/RESPONSIBILITY.md)：框架、消费方与部署方的责任边界。
- [CONTRIBUTING](docs/CONTRIBUTING.md)、[TRIAGE](docs/TRIAGE.md)：开发与 issue 分诊。
- [Benchmarks](benchmarks/README.md)、[Security](SECURITY.md)。

## 许可证

MIT，版权归 `luck` 所有，全文见 [LICENSE](LICENSE)。

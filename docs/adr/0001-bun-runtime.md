# ADR-0001: 选择 Bun 作为运行时

## 背景

框架需要低成本拉起业务进程并通过 IPC 通信，同时保持 core 的运行时依赖面足够窄。存储驱动与网络协议属于独立实现包，不由 core 承担。

## 决定

- 使用 Bun 运行 TypeScript；开发与验证版本以 `.bun-version` 为准，`package.json` 的 `engines.bun` 声明最低版本，`@types/bun` 固定类型版本。
- core 使用 `Bun.spawn` 的原生 IPC 管理业务进程，不引入运行时 npm 依赖。
- 独立存储包分别使用 `bun:sqlite` 与 Bun 的 `SQL` 实现 SQLite、PostgreSQL 后端；`connector-ws` 使用 `Bun.serve` 实现 HTTP/WebSocket 接入。
- TypeScript 直接执行，测试使用 `bun test`。存储时限按请求配置、剩余预算与后端声明收紧，不要求驱动提供强制中止能力。

## 后果

- 运行时提供进程、存储驱动与网络基础设施，减少依赖装配；core 不随具体后端或传输实现耦合。
- 默认进程通道只支持 Bun 业务进程，不提供 Node 或跨语言接入路径。
- Handler 可 await 不等于存储操作非阻塞。SQLite 语句同步执行，长查询会阻塞 Server 事件循环；后端声明 `concurrency: 'single'`，内部串行化事务并等待异步回调结束后提交。

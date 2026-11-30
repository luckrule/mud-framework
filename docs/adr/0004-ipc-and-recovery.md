# ADR-0004: 进程间通信与恢复语义

## 背景

Server 退出时，IPC 发送成功不能证明结果已到达 Portal。恢复需要明确确认边界，并分别约束请求驻留、重复投递与进程退出等待。

## 决定

- 使用 `Bun.spawn` 的原生 IPC，由 Bun 提供消息边界与序列化；框架不另建分帧协议，也不依赖发送返回值提供背压。
- 未确认请求只存 Portal 内存，由 `maxPending` 限制总数，满时以 `FRAMEWORK_QUEUE_FULL` 拒绝；每连接的入站队列另行设界，deadline 覆盖执行器内等待 Server 的时间。
- 收到 `result` 才确认 Server 的结果；Portal 自行结算的超时、取消、关闭或重放耗尽直接移除条目，迟到结果只记录、不再次结算。
- 恢复按同一 Connection 的接收顺序重投，保持 `requestId` 并递增 `replayCount`。deadline 到达或超过 `maxReplays` 时分别以 `FRAMEWORK_TIMEOUT`、`FRAMEWORK_REPLAY_EXHAUSTED` 结束；不提供去重或至少执行一次保证。
- 首次重启立即，之后按 `restartBackoffMs` 指数退避到 `maxRestartBackoffMs`；稳定运行满 `stableResetMs` 才重置，不因收到 `ready` 重置。默认稳定窗口为 `max(30_000, timeoutMs, maxRestartBackoffMs)`，显式窗口与其它预算的关系由调用方负责。
- Portal 的 deadline 是请求预算上界；Server 取自身配置、后端上限与收到的剩余预算的最小值。任一终态使事务句柄失效，但不保证 Handler 停止，也不能撤销已开始的 COMMIT 或框架外副作用；迟到提交记录 `CANCEL_LOST_TO_COMMIT`，不返回成功、Session 变更或事件。
- `result.sessionChange` 只表示成功请求声明的路由变更；`requestSessionId` 在成功或失败结果上回显入口 Session，用于迟到结果的日志关联，不进入 `ExecutorOutcome`。
- 关闭消息携带 Portal 声明的 `timeoutMs`，Server 的排空与存储关闭共享一个 deadline。`closed`、kill 返回或等待超时都不能代替进程退出确认；无法确认时保留写者屏障并显式失败。

`IpcExecutor.closeBudgetMs` 覆盖中止切换、排空未确认请求、等待 `closed`、等待退出、kill 后再等、清理已激活替换进程六段串行等待，总计 `3 × shutdownTimeoutMs + SHUTDOWN_ACK_SLACK_MS + 4 × EXIT_WAIT_TIMEOUT_MS`；公式与常量以 `packages/core/src/shared/budget.ts` 为准。确认余量用于覆盖 Server 晚一个 IPC 跳开始计时的差异。

完整 `ConnectionLayer.stop()` 还包括连接层排空与传输关闭。记 `C = ConnectionLayerOptions.shutdownTimeoutMs`、`E = RequestExecutor.closeBudgetMs`、`S = EXECUTOR_CLOSE_SLACK_MS`，外部预算应长于 `C + max(C, E + S) + C`；执行器未声明 E 时为 `3 × C`。S 定义在 `packages/core/src/portal/connection-layer-options.ts`。执行器关闭失败仍须尽力关闭传输，再传播失败。

## 后果

- 未送达的结果不会被误认作已确认，请求可在预算内恢复；有界缓冲、退避与关闭等待避免无限积压或无限重试。
- Portal 崩溃会丢未确认输入；Server 已提交的数据是否保留由后端决定，SQLite 默认 `:memory:` 不跨进程保留。
- 同连接的坏请求可能阻塞后续请求；超时、取消或关闭失败都不能作为业务未执行、未提交或资源已释放的证明。
- 通道只支持 Bun 进程，框架不能感知对端读取速度；部署方仍须按连接数、缓冲上限与完整停止预算配置容量和进程管理器。

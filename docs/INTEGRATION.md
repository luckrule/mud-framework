# 双进程装配

责任归属见 [RESPONSIBILITY](RESPONSIBILITY.md)，产品承诺见 [INVARIANTS](INVARIANTS.md)，线格式、握手与错误码见 [PROTOCOL](PROTOCOL.md)。

## 进程装配

- Portal 组合 `Transport`、`IpcExecutor({spawn})` 与 `ConnectionLayer`；Server 调用 `runServerProcess({createBackend, extensions})`，每个 OS 进程只调用一次。
- `spawnBunServer` 只兼容 Bun 子进程；使用裸命令名时，部署环境的 `PATH` 必须包含 Bun。
- 目录、schema、迁移与种子在 Server 的 `createBackend` 中完成，不在 Portal 或 prepared 阶段执行；初始化失败时应用关闭已打开的后端。
- `createBackend(context)` 与 Extension 的 `register(registrar, context)` 共用一个 `context.signal`。启动中的 `shutdown`、链路断开或父进程丢失在接管启动的同一轮 abort 它，`reason` 为 `ServerStartupAbortedError`（`code` 为 `SERVER_STARTUP_ABORTED`，`trigger` 为 `shutdown`、`channel-closed` 或 `parent-gone`）。signal 只覆盖启动：ready 之后的停止与启动失败都不 abort 它，运行期关闭由排空与 `backend.close()` 负责，绑在 signal 上的资源不会在排空中途被拆。应用在 signal 上注册的 abort 监听器不得抛错：抛出的异常按未捕获异常处理；未安装 `uncaughtException` 处理器时，Server 进程以退出码 1 退出。该轮内关闭可能已发出 `closed`，也可能被截断；框架不保证抛错后的关闭完整，入口或父进程可能同时观察到 `closed` 与退出码 1。
- `runServerProcess` 正常关闭时 resolve，启动失败或在进入关闭前发生 IPC 链路断开、IPC `onMessage` handler 同步抛错时 reject；关闭中的再次故障不覆盖原关闭结局。Server 入口在有界清理完成后将失败映射为退出码 1，不依赖未捕获异常退出。
- 子进程 stdout、stderr 默认继承 Portal 对应流，框架默认日志写 stdout；要求纯结构化输出的装配须分离应用裸输出与日志流。
- `stderrTailLines` 捕获并转发子进程 stderr 尾部，尾部只经 `SpawnedServer.stderrTail()` 与切换失败详情提供诊断，不参与退出确认；`exited` 与 `lastExit()` 只报告退出状态。每行只保留前 2000 个码点。转发尽力而为：Portal stderr 写失败只停止转发，不改变 Portal 的退出码与退出观测。
- 捕获模式最多只有一个 Portal stderr 镜像 write/flush 在途；在途期间到达的 chunk 不排队，直接丢弃并累计到 `stderrMirrorStatus()` 的 `droppedChunks` / `droppedBytes`，但仍进入有界 tail。调用方可通过 `stderrMirrorStatus()` 的冻结快照查看 `state`、丢弃计数与可选的 `failure`；失败后状态保持 `failed`、停止转发，后续 chunk 继续计入丢弃量。镜像失败不影响 tail 捕获或 Portal 退出码。
- 捕获模式下 Server 退出后有界等待 stderr 排空，宽限到期即停止读取并发起关闭管道读端，之后 `exited` 才 resolve。`stderrTail()` 每次返回冻结快照，`exited` resolve 后返回最终尾部且不再变化。读端可能晚于 `exited` 才关闭：宽限到期后、读端关闭前，后代进程写入 stderr 不报错，但内容既不转发也不记录；读端关闭后，继承该管道的后代进程再写 stderr 会得到 EPIPE，未忽略 SIGPIPE 的进程会被该信号终止。

## 存储

接口与能力字段见 [`StorageBackend` / `StorageCapabilities`](../packages/core/src/storage/types.ts)。后端必须显式声明全部能力字段，不支持的能力不得省略；判定标准如下：

| 能力声明                  | 判定标准                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------- |
| `transactions: 'full'`    | 同一事务内的多实体、多键写入可原子提交或整体回滚                                      |
| `transactions: 'limited'` | 仅保证单实体、单键原子性，不保证跨实体、跨键写入原子性                                |
| `transactions: 'none'`    | 无回滚，失败前已生效的写入保留                                                        |
| `snapshotRead`            | `true` 表示事务内读取一致快照；`false` 不保证事务内重复读一致                         |
| `uniqueConstraint`        | `true` 表示后端提供原子唯一约束，唯一性检查与写入不可分割；`false` 时框架不补足该保证 |

现有后端差异：

| 后端       | transactions | concurrency | snapshotRead | uniqueConstraint | SQL 参数   |
| ---------- | ------------ | ----------- | ------------ | ---------------- | ---------- |
| SQLite     | full         | single      | true         | true             | `?`        |
| PostgreSQL | full         | pooled      | false        | true             | `$1`、`$2` |

- SQLite 默认使用内存库，文件库不创建父目录；`maxTransactionDurationMs` 默认为 `Infinity`，可设为正的有限数；业务唯一约束由应用建表声明。
- PostgreSQL 不设置隔离级别，使用数据库会话默认值；`maxTransactionDurationMs` 声明为 `Infinity`，池的 `max` 限制事务并行度。
- `PostgresBackend.open` 同步建池，连接留到首个查询；`PostgresBackend.connect({signal})` 等首个连接建立后返回，abort 时立即关池并以 `signal.reason` 拒绝，signal 只覆盖这次连接。SQLite 同步打开，无可中止的步骤，不接收 signal。
- SQLite 的 `close()` 拒绝新入口并排空已准入事务，现有句柄在事务回调结束后失效；PostgreSQL 的 `close()` 同时拒绝现有句柄的后续读写。
- Extension 通过 `requires` 声明最低能力，通过 `required` 声明启动必需性；降级维度在 Server 启动时各记一条 warn，字段为 `capability`、`declared`、`consequence`。
- `transactions: none` 时，首次写入失败后拒绝同请求的后续写入，读取不受限，已写入部分不撤销。

## Handler 与 Session

- Handler 默认 `access: 'session'`；登录等入口声明 `access: 'public'`，需要绑定或解绑时另声明 `mayChangeSession: true`。
- 检查顺序是 method、入口 Session、可选 `authorize(ctx, method, payload)`、存储事务、Handler；拒绝结果见 [错误码语义](PROTOCOL.md#错误码语义)。授权上下文仅提供身份、signal 与 logger，授权等待计入请求 deadline。
- `ctx.bindSession(id)` 要求非空 ID，`ctx.unbindSession()` 无参数；每请求至多声明一次变更，仅成功时应用于发起连接，终态后拒绝变更。
- 一个 Connection 同时持有一个 Session；新连接显式 bind 可接管路由，旧连接保持连接但失去该身份，旧 holder 的迟到 unbind 不解除新 holder 的路由。
- 请求按开始时的入口 Session 归属；无 Session 的首次 public 绑定请求不在目标 Session 的串行保证内，业务须保护登录共享状态。
- Handler 使用 `ctx.storage`，不自行开启事务；正常返回提交，异常、超时或取消时尝试回滚未进入 COMMIT 的事务，实际强度受后端能力限制。
- 超时或取消会 abort `ctx.signal`，但不抢占 JavaScript Handler，也不撤销框架外副作用或已开始的 COMMIT；迟到提交记录 `CANCEL_LOST_TO_COMMIT`，不返回成功、Session 变更或事件。
- 请求日志中的 `sessionId` 表示入口身份，成功结果中的 `sessionChange` 表示本次变更；`extension` 仅在 Server 已知注册元数据时存在。

## 主动事件

| API                                       | 目标                                                 |
| ----------------------------------------- | ---------------------------------------------------- |
| `ctx.emit(event, payload)`                | 当前请求的 Connection                                |
| `ctx.emitToSession(id, event, payload)`   | 写出时该 Session 的当前 holder                       |
| `ctx.emitToSessions(ids, event, payload)` | 列表中的各 Session，空列表为 no-op，重复 ID 重复投递 |

- 事件名与 Session ID 非空；三种 API 共用 `maxEventsPerRequest` 额度，广播按一次发射计数；配置须为正的安全整数，溢出调用抛错。
- 事件随成功结果交付：连接层在应用 Session 变更后、写回响应前入队，因此请求所在连接上响应先于本请求的事件，同一请求先 bind 再发给该 Session 的事件送达新 holder；成功结算后请求方才断开时，其余目标照常投递。
- 请求失败、超时、取消、回滚，或框架执行器在结算前遇到请求方断开时，丢弃本请求的全部事件；关闭开始后才成功的请求，以及成功响应编码失败、客户端收到 `INTERNAL_ERROR` 的请求，同样丢弃事件。经 IPC 时 payload 须可序列化，否则 Server 只发结果，本请求的事件全部丢失。
- 自定义 `RequestExecutor` 经 `ExecutorOutcome.events` 交付事件，畸形（含空数组）时整个结果按 `INTERNAL_ERROR` 处理。只有请求在 Portal 以成功结束（结果为 ok 且成功响应编码成功）、且连接层仍在接收事件时，事件才会投递；遵守取消由执行器负责：连接层不复核取消状态，执行器无视取消仍返回成功时事件照常投递。
- 投递为 best-effort：目标缺失、连接关闭、编码或写出失败时记录并丢弃，不重试、不改变请求结果；重放可产生重复事件。
- 同一 Session 的 Session 目标事件串行写出，排队期间 takeover 至多改投一次；同一 Connection 的 Connection 目标事件保持发射序，不同目标路径之间无发射序保证。
- 每连接单写者串行写出结果与事件，优先处理请求，同时限制事件等待的请求数；结果可越过待写事件，不能抢占已开始写出的帧，abort 也不提前释放该帧的串行位。部分拒绝响应不经单写者，规则见下节。

## 容量、健康与部署

- `maxConnections` 限制活跃连接数，`maxQueuedPerConnection` 限制每连接输入队列，`maxPending` 限制 Portal 未确认请求总数；超限行为见 [PROTOCOL](PROTOCOL.md)。
- `maxQueuedEvents` 与 `maxQueuedEventBytes` 分别配置各事件缓冲的帧数与编码后字节数，不是进程总量上限；积压主动断开不取消已开始的请求，尚未开始的请求与事件不再执行或写出。
- 因队列满被拒的输入与关闭开始后到达的输入，其拒绝响应不进入请求队列，立即写出，因此可与单写者的写出并发，传输须容许同一连接上的并发 `send`。每连接在途拒绝写出至多 64 个（`MAX_REFUSALS_IN_FLIGHT`），已达上限时新的拒绝不写出：连接层尚未以积压原因请求断开该连接时，以 `refusal-backlog` 请求传输断开并记录 `REFUSAL_BACKLOG_DISCONNECTED`，断开后果与事件积压断开相同；已请求断开时记录 `REFUSAL_DROPPED`，不重复断开。
- `eventBacklogWarnBytes` 仅触发聚合告警 `EVENT_BACKLOG_HIGH`，不改变投递；部署方按容器内存设置连接数、各队列预算与告警阈值。
- `eventSendTimeoutMs` 同时约束响应与事件写出；未显式设置时，采用可用的 `Transport.sendTimeoutMs` 加固定余量并封顶，否则采用默认值；显式值与连接层 `shutdownTimeoutMs` 均须在 `[1, 2^31−1]` 毫秒内。
- `WsTransport` 另以 `maxMessageBytes` 限制单帧、`maxQueuedFrames` / `maxQueuedBytes` 限制每连接出站容量，`maxQueuedBytes` 不得小于 `maxMessageBytes`；`idleTimeoutSeconds` 限制空闲时长。
- `layer.health()` 是无副作用的同步快照，不提供 HTTP 端点；`ready` 表示当下可服务，`degraded` 表示已启动但执行器未就绪，`blocked` 表示写者退出未确认；快照不能替代请求准入或资源释放确认。
- `health().eventBacklog` 的 `frames` / `bytes` 包含全部事件缓冲及在写帧，`connections` 只数非空 Connection 队列，`backlogDisconnects` 是事件积压断开的累计连接数，不含拒绝积压断开与关闭期丢弃。
- core 与 `WsTransport` 不终止 TLS；不可信网络前由反向代理或其他传输实现终止 TLS，代理须转发 WebSocket Upgrade，后端明文监听与健康端点置于受保护网络；TLS 不替代认证与授权。

## 运行与关闭

- Portal 的 `IpcExecutor.timeoutMs` 是从 executor 接纳请求开始的结算上限，接纳前的连接输入队列排队与 Session 屏障等待不计入，接纳后的缓冲与恢复等待计入；发往 Server 的剩余预算与后端事务时限只能收紧它，Server 的请求时限不应小于 Portal 的配置。
- `maxRestartBackoffMs` 须为不小于 `restartBackoffMs` 的安全整数，范围为 `[1, 2^31−1]` 毫秒；显式 `stableResetMs` 与请求时限、退避上限的关系由调用方保证。
- 版本入口由 `spawn` 选择，`switchTo({spawn})` 不解释版本兼容性；切换失败详情 `ServerSwitchError.details` 区分阶段、旧进程服务状态、回滚、提升、退出待确认与关闭接管状态。`details.pendingExits` 是错误结算时 executor slot 中所有退出未确认的进程数，与重启闸门同源，包含仍在服务的旧 Server 和从未收到 `activate` 的替换进程；它不是仅统计本次切换或可能写存储的进程，也不是可立即重试的信号，`previousServing: true` 可与非零计数并存。`details.stderrTail` 取自 `SpawnedServer.stderrTail()`，未实现该访问器的自定义 spawn 不带尾部。切换主动终止的进程（等待 `prepared` 或 `ready` 超时、`close()` 接管）在 details 中给出终止时已捕获的行，不承诺包含尚未由换行、EOF 或排空终结的部分行（partial）。切换等待比排空宽限多出的 250ms 是工程调度余量，不保证任意调度下尾部无丢失；等待预算耗尽时可冻结当时的快照。
- `stop()` 停止接收新输入，丢弃待写事件并有界排空请求；屏障前已取出的请求可被关闭结算，未取出的请求在排空后丢弃并逐条记录 `REQUEST_DROPPED_AT_SHUTDOWN`，不执行、不回执。
- Server 的 `closed` 只表示有界关闭流程结束，不代表后端关闭成功或资源已释放；后端关闭失败或等待超时后仍可能发送它，不能用它代替旧写者的进程退出确认。
- 执行器关闭、传输关闭依次执行，前一步失败不跳过后一步；单项失败直接传播，两项都失败时按此顺序用 `AggregateError` 报告。启动失败的清理失败只记录日志，调用方得到原始启动错误，之后的 `stop()` 仍报告这些失败；重复 `stop()` 返回同一结果，`stopped` 或 `listening: false` 不证明资源已释放。
- 外部停止预算覆盖连接层排空、执行器关闭、传输关闭三段；`IpcExecutor.closeBudgetMs` 仅覆盖执行器，预算来源见 [`budget.ts`](../packages/core/src/shared/budget.ts) 与 [`connection-layer-options.ts`](../packages/core/src/portal/connection-layer-options.ts)。
- IPC `onMessage` handler 同步抛错时，两侧记录 error `IPC_HANDLER_FAILED`（字段见 [PROTOCOL](PROTOCOL.md#ipc-handler-故障日志)），停止该代入站投递。只有运行期尚未进入关闭的世代，handler 故障才触发失败退出或监督恢复：Server 的排空与后端关闭共用既有 `ABORT_TIMEOUT_MS`，关闭 IPC 后 `runServerProcess` reject，由入口以 1 退出，不发送正常 shutdown 的 `closed` 确认；Portal 立即关闭该代链路并报告链路丢失，由既有监督逻辑 kill 尚未退出的 Server、观测退出后重启，Portal 不设置退出码、不继续向该代发送。Server 侧清理结束后关闭链路与自然退出之间，仍可能被监督逻辑强制终止；以实际观测的退出码或 signal 为准。
- Server 已进入关闭后发生 IPC handler 故障时，仍记录 `IPC_HANDLER_FAILED`（`side`、`reason`），但不改变该次关闭的结局、入口退出码与 `closed` 通知语义：正常 shutdown 照常发送 `closed`、resolve 并由入口以 0 退出；已有失败不被这次故障覆盖，也不重复结算或重置关闭预算。
- 抛错的消息视为已消费，链路剩余队列丢弃、不逐条补投；通道消费不等于请求确认。Portal 的未确认请求仅在 deadline 与重放额度内经 INV-012 重放，照常消耗额度，不因 handler 故障额外重投或重置额度。`createInMemoryChannelPair` 按 Portal、Server 顺序返回两端，也以日志和链路丢失暴露故障，不把 handler 异常抛给 `send` 或注册调用方。
- 这里的 handler 是 IPC 分发回调，不是业务 Handler；业务异常仍按请求失败处理。启动 signal 的 abort 监听器仍须遵守上文的不抛错要求，不在本契约的同步捕获范围内。
- Portal 丢失后 Server 尝试有界排空与关闭后端，入口 Promise reject；Portal 内存中的未确认输入随之丢失。
- 启动中的 `shutdown`、链路断开与父进程丢失不等待启动完成：`shutdown` 以其 `timeoutMs` 为界，后两者与启动失败的清理以固定中止预算 [`ABORT_TIMEOUT_MS`](../packages/core/src/server/server-shutdown.ts) 为界。启动钩子的 signal 是协作式的，预算仍是上限：未返回的 Extension `register` 被放弃，预算内未返回的 `createBackend` 所建后端在返回后关闭，该关闭失败记录 `STORAGE_LATE_CLOSE_FAILED`。入口 Promise 结算不代表后端已关闭。

# 双进程装配

框架由两个进程组成（ADR-0002）：Portal 持有连接，Server 执行 Handler 并独占存储写入。框架提供两端的函数，不提供进程管理器；两个进程的启动、监督与退出由消费方负责。本文只记录集成决策、前提与边界，不替代对外契约；冲突时以 `docs/SPEC.md` 与 `docs/INVARIANTS.md` 为准，协议与恢复设计见 ADR-0004。框架、消费方与部署方的职责划分见 `docs/RESPONSIBILITY.md`。

## 进程、存储与 schema

Portal 不访问存储；所有后端只能由 Server 打开。Server 是唯一写者，Portal 与 Server 的进程管理属于消费方。存储连接配置由部署环境提供，不进入框架代码。

业务 schema 的创建与迁移由应用负责，必须在 Server 就绪并接受业务请求前完成。应用可在 Server 的 `createBackend` 初始化过程中完成此工作，不得由 Portal 或 prepared 阶段承担。

SQLite 后端不创建数据库文件的父目录，也不创建业务 schema。文件数据库的父目录必须预先存在；业务表及其约束由应用创建。SQLite 声明的能力为：`transactions: 'full'`、`concurrency: 'single'`、`snapshotRead: true`、`uniqueConstraint: true`。`maxTransactionDurationMs` 可设为正的有限数值或 `Infinity`，默认是 `Infinity`；这表示后端默认不另设事务时长上限，框架请求时限仍然生效。事务在后端内串行执行，因此框架的跨连接并发不会转化为 SQLite 上的并行事务；长事务会阻塞后续事务。需要唯一性的业务字段仍须由应用在 schema 中声明约束。SQLite 参数占位符使用 `?`。

PostgreSQL 后端同样只由 Server 打开。其能力声明为 `transactions: 'full'`、`concurrency: 'pooled'`、`snapshotRead: false`、`uniqueConstraint: true`、`maxTransactionDurationMs: Infinity`。连接池的 `max` 是事务并行度上限，不是吞吐承诺；池大小设为单连接时不会获得并行收益。后端不设置隔离级别，实际使用数据库会话默认值；能力声明仍不承诺事务内快照读，部署方变更会话默认隔离级别时须自行评估语义影响。PostgreSQL 参数占位符使用 `$1`、`$2` 等，不能沿用 SQLite 的 `?`。驱动错误中的 SQLSTATE 位于 `errno`，`code` 是驱动码；框架不把它们映射为业务错误码。

两种后端的关闭边界不同。SQLite 的 `close()` 一开始就拒绝新的 `capabilities()` 与 `transaction()` 调用，但会排空关闭前已准入的事务队列；正在执行的事务句柄在回调结束前仍可读写，回调结束后句柄失效，随后才关闭数据库。PostgreSQL 的 `close()` 一开始就拒绝新的入口以及现有句柄的后续读写。PostgreSQL 连接池关闭不代表非合作的 JavaScript Handler 已停止，也不证明已开始的数据库操作没有生效。

PostgreSQL 后端测试需要 `MUD_TEST_POSTGRES_URL`，测试依赖 `READ COMMITTED` 会话默认值。故障注入要求 PostgreSQL 14+，因为测试使用带超时参数的 `pg_terminate_backend`；测试角色还须能创建、删除测试表并终止自己创建的连接。这些是测试环境要求，不代表生产环境的版本支持声明。

## 访问检查与登录

Handler 默认使用 `access: 'session'`。缺少 Session 的请求以 `AUTH_REQUIRED` 拒绝，且不会打开事务或执行 Handler。登录、注册等入口使用 `access: 'public'` 并显式设置 `mayChangeSession: true`；`ctx.bindSession(id)` 与 `ctx.unbindSession()` 只在请求成功后生效，因此失败的登录不会留下路由，失败的登出也不会移除现有路由。

凭据校验、用户数据、Session ID 的生成与保留策略均由消费方负责；框架不提供用户库或登录协议。注入的 `authorize(ctx, method, payload)` 在 Session 检查之后、事务之前运行，并受请求 deadline 约束；返回 false 时请求以 `FORBIDDEN` 拒绝，抛错时按 `INTERNAL_ERROR` 处理。授权策略不获得存储或 Session 变更能力。

`runServerProcess` 返回的 Promise 表示 Server 的退出结果：正常关闭时 resolve，启动失败或 IPC 链路断开时 reject。消费方负责将异常退出映射为非零进程退出码；Portal 也会通过 IPC 断开与退出事件发现 Server 丢失。

## Server 主动事件

事件只在请求成功提交后发送，且响应先于该请求的事件。请求失败、超时、取消或回滚时，已声明事件全部丢弃。事件是 best-effort：不为离线目标排队、不因投递失败重试，也不改变请求结果。`eventId` 为 `${requestId}:${index}`，同一请求相同发射顺序的重放可能产生相同 ID；同一发射面向多个连接时也共享该 ID，因此去重只能在单个连接流内判断。

`ctx.emit` 面向当前请求的连接，`ctx.emitToSession` 面向写出时该 Session 的当前持有连接，`ctx.emitToSessions` 面向业务提供的 Session 列表；空列表是 no-op，重复 Session ID 会重复投递。列表成员资格、可见性与事件授权均由业务负责，框架不做事件授权。事件帧使用 `{kind:'event', eventId, event, payload}`，不携带请求的 `id`，也不替代 `{id, ok, ...}` 响应帧；客户端必须容忍未知事件名与事件帧，不能因此断开连接。

`ServerProcessOptions.maxEventsPerRequest` 限制单请求的事件声明数量；三种发射方式共用额度，按请求重置，广播按一次发射计数，不按目标数计数。该配置必须是正的安全整数，非法值在启动期拒绝；未捕获的额度溢出会使请求以 `INTERNAL_ERROR` 失败，错误信息带实际配置值。上限增大会增加单请求事件量、IPC 传输量与缓冲占用，部署方须依据广播扇出、请求延迟与容器内存决定取值，而不能只按默认值推算容量。连接层的事件缓冲另有帧数与字节数上限，按各缓冲分别生效；新事件因帧数或字节数容量不足而无法入队时，core 以 `event-backlog` 语义原因请求传输关闭相应持有连接，具体关闭编码由传输决定；默认 WebSocket 传输选择映射为 `1013`。Session 当前没有持有连接时，目标事件会被丢弃。客户端应重连并从业务权威状态恢复，不能继续依赖已经不完整的事件流。

## 健康与版本选择

core 只提供同步健康快照，不提供 HTTP 端点或监控后端。快照返回后可能立即过期，只表达检查时刻的状态，不能替代请求准入判断，也不能证明关闭后的资源已释放。应用负责将快照接入自己的探针与监控；部署方负责日志收集、告警和探针暴露面。

应用通过 `spawn` 选择 Server 入口，框架不识别、不传递或记录版本标识。蓝绿发布、热修与回滚策略由应用负责；`switchTo({ spawn })` 只编排进程替换，不解释入口间的兼容性。替换顺序与失败边界见 SPEC 6.2 与 ADR-0007。

## 运行与关闭约束

**子进程必须是 Bun 进程。** `spawnBunServer` 使用 Bun IPC 序列化，只兼容其他 Bun 进程。用 Node 启动 Server 时，Portal 收不到预期 IPC 回调，最终会因启动等待超时失败。命令首项若使用裸命令名 `bun`，部署环境必须能通过 `PATH` 找到它；也可直接使用 Bun 可执行文件的明确路径。

**子进程输出会进入 Portal 的输出流。** stdout 与 stderr 默认继承 Portal 对应流，Server 的框架日志默认写 stdout。若下游假设每行都是结构化日志，裸输出会导致解析失败；生产装配必须让 `runServerProcess` 的 logger sink 写 stderr，或确保下游能容忍非结构化行。应用诊断信息应写入 stderr。

**子进程诊断捕获是可选的。** 默认 stderr 直接继承，启动失败的细节只会出现在 Portal 控制台。需要从切换失败中读取子进程诊断时，部署方可启用 `stderrTailLines`；捕获的尾部会附在 `ServerExitInfo.stderrTail` 上，但不参与退出判定。捕获模式会把 stderr 原样转发到 Portal 的 stderr，并增加一条管道及有界的退出前排空等待。

**每个进程只能调用一次 `runServerProcess`。** `process.send` 及 IPC 生命周期事件是进程级资源；重复实例会争用同一条 IPC 链路，破坏单写者边界。需要多个 Server 时，每个实例必须使用独立 OS 进程。

**Portal 的 `IpcExecutor.timeoutMs` 是请求结算的权威时限。** 发给 Server 的剩余预算只能收紧，不能放宽。Server 配置更大不能延长 Portal 请求时限；配置更小则 Server 先行超时。因此 Server 的 `timeoutMs` 不应小于 Portal 的配置。

**关闭不等于资源已确认释放。** Portal 的 `stop()` 停止接收输入并排空已接受工作；仍在 Session 屏障前、尚未调用 executor 的请求可能以 `FRAMEWORK_SHUTDOWN` 结束，排空超时后也可能以 `TRANSPORT_CLOSED` 结算。`FRAMEWORK_SHUTDOWN` 不携带阶段信息，不能仅凭该错误码安全重试。随后执行器在有界预算内关闭 Server；Server 排空工作并关闭后端，Portal 再有界等待进程退出，必要时终止并再次等待。执行器或传输关闭失败、超时会传播；两者都失败时以 `AggregateError` 报告。`stopped` 状态不证明资源已释放。外部停止时限必须覆盖连接层排空、执行器关闭与传输关闭的完整上界，`IpcExecutor.closeBudgetMs` 只覆盖其中的执行器阶段。

Portal 崩溃会断开 Server 的 IPC 链路。Server 会在共享的中止预算内尝试排空在途请求并关闭后端；失败仍会导致入口 Promise reject，且不代表后端已确认关闭。未确认输入随 Portal 丢失。只有已观测到旧 Server 退出，框架才会解除写者屏障；退出未确认或结果为 `observed: false` 时不得启动新的写者，部署方须处理无法自动恢复的情况。

## 部署边界

**TLS 与认证各自独立。** 明文 WebSocket 不得暴露在不可信网络；部署方必须在不可信网络前终止 TLS，可由反向代理完成，也可由具体传输实现完成。证书、密钥与监听暴露面由选定的 TLS 终止方负责；反向代理应转发到回环地址，健康端点只应置于受保护网络或 TLS 之后。反向代理必须支持并正确转发 WebSocket Upgrade；仅完成 TLS 终止和普通 HTTP 转发不足以建立 WebSocket 连接。core 与 `WsTransport` 不承担 TLS，TLS 也不替代消费方的认证与授权策略。

**连接数与请求缓冲是准入上限。** `ConnectionLayerOptions.maxConnections` 限制活跃连接数；达到上限的新连接由 core 以 `connection-limit` 语义原因请求传输关闭，不进入请求处理。默认 WebSocket 传输将该原因映射为 `1013`，这是传输实现选择；其它传输自行决定等价动作。它不限制业务 Session 生命周期。`IpcExecutorOptions.maxPending` 限制 Portal 未确认请求总数，超限请求以 `FRAMEWORK_QUEUE_FULL` 拒绝；Server 未就绪时，每个请求仍受自己的 deadline 限制。

**重启退避必须在计时器可表示范围内。** 显式 `maxRestartBackoffMs` 必须是安全整数，且不小于 `restartBackoffMs`，上限为 `2^31−1` 毫秒。Bun 会把超出该上限的定时器延时钳制为 1 毫秒，因此更大的值会颠倒等待意图。显式 `stableResetMs` 由调用方保证不小于 `timeoutMs` 与 `maxRestartBackoffMs`。

**下行帧写出必须有界。** `eventSendTimeoutMs` 同时约束事件帧与响应帧写出，不表示断线检测；帧开始写出后，连接断开不能提前释放串行写出位，因为数据可能已经写出。显式值必须是不小于 1 的有限数，且不超过 `2^31−1` 毫秒；超过时构造失败，避免 Bun 将长延时钳制为 1 毫秒。

**每处事件缓冲必须有界，进程总量由部署方控制。** `maxQueuedEvents` 与 `maxQueuedEventBytes` 分别限制各事件缓冲的帧数与编码后字节数；上限不是进程级汇总值。Session 待投递队列没有 holder 时无法断开连接，目标按缺失丢弃。聚合积压达到 `eventBacklogWarnBytes` 时只记录 `EVENT_BACKLOG_HIGH`，不拒绝、不丢弃也不延迟事件；阈值应由部署方按容器内存设置，并早于 OOM 触发。进程事件内存的量级估算为 `maxConnections × maxQueuedEventBytes × 2`，其中 2 表示 Connection 事件队列与 Session 待投递队列可能同时积压不同帧；同一帧不会在两个缓冲中重复计数。这是估算而非严格上界，默认配置不保证适合任意容器。

**传输自身也必须限制出站容量。** WebSocket 的 `maxMessageBytes` 限制单条消息大小，`idleTimeoutSeconds` 限制空闲时长，`maxQueuedFrames` 与 `maxQueuedBytes` 限制每连接出站队列。慢客户端达到容量上限时必须失败并断开，而不能无限占用 Portal 内存；`maxQueuedBytes` 不得小于 `maxMessageBytes`。具体值由部署方按消息规模与资源预算决定。

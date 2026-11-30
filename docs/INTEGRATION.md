# 双进程装配

框架分成两个进程（ADR-0002）：Portal 持有连接，Server 执行 Handler 并独占存储写入。框架提供两端的函数，不提供进程管理器，两个进程必须由使用者自己装配。本文只写装配决策与边界；协议与恢复语义见 ADR-0004。

本文是操作文档，不是契约：可复制的代码与部署检查清单属于这里，承诺与不变量属于 SPEC 与 INVARIANTS。与它们冲突时以它们为准。框架、消费方与部署方的职责分工见 `docs/RESPONSIBILITY.md`；本文只写装配与部署操作。

## 最小可运行装配

### Portal

```ts
import { WsTransport } from 'mud-framework-connector-ws';
import {
  ConnectionLayer,
  IpcExecutor,
  spawnBunServer,
} from 'mud-framework-core';

const requestTimeoutMs = Number(process.env.REQUEST_TIMEOUT_MS ?? 5_000); // 示例值，按部署调整

const executor = new IpcExecutor({
  spawn: () => spawnBunServer({ command: ['bun', 'run', './server/main.ts'] }),
  timeoutMs: requestTimeoutMs,
});
const layer = new ConnectionLayer({
  transport: new WsTransport({ port: Number(process.env.PORTAL_PORT) }),
  executor,
});

await layer.start();

process.once('SIGTERM', () => {
  void layer.stop().then(() => process.exit(0));
});
```

Portal 不碰存储：这里没有任何 backend。`layer.start()` 会先拉起 Server，等它回 `prepared` 后自动发 `activate`，再等到 `ready` 才开始接受连接（SPEC 6.2，两阶段见 ADR-0007）。端口从部署环境读取；`timeoutMs` 必填，示例给了可运行的缺省值，取值语义见 `IpcExecutorOptions`，按部署调整。

### Server（SQLite）

```ts
import { runServerProcess } from 'mud-framework-core';
import { SqliteBackend } from 'mud-framework-storage-sqlite';

try {
  await runServerProcess({
    createBackend: () =>
      SqliteBackend.open({ filename: './data/world.sqlite' }),
    extensions: [
      {
        name: 'players',
        requires: { transactions: 'full', uniqueConstraint: true },
        register: (registrar) => {
          registrar.register(
            'player.create',
            async (ctx, payload) => {
              const { name } = payload as { name: string };
              await ctx.storage.execute(
                'INSERT INTO players (name) VALUES (?)',
                [name],
              );
              return { created: name };
            },
            { access: 'public' },
          );
        },
      },
    ],
    timeoutMs: Number(process.env.REQUEST_TIMEOUT_MS ?? 5_000),
  });
} catch (error) {
  // 启动或链路失败映射为非零退出，供进程管理与诊断识别。
  console.error(
    'server stopped abnormally:',
    error instanceof Error ? error.message : String(error),
  );
  process.exitCode = 1;
}
```

片段的前置条件是 `./data` 目录已存在，且数据库已有业务表 `players (name TEXT NOT NULL)`。`SqliteBackend.open` 既不创建父目录，也不创建业务 schema；目录缺失会导致打开失败，表缺失会让 `player.create` 返回 `INTERNAL_ERROR`。schema 初始化与迁移属于应用，必须在接受业务请求前完成；可放在 `createBackend` 中，但不得提前到 Portal 或 prepared 阶段。`examples/minimal/` 是可直接运行的版本，会在 `createBackend` 中建目录并用 `CREATE TABLE IF NOT EXISTS` 建表。

### Server（PostgreSQL）

PostgreSQL 后端只在 Server 的 `createBackend` 中打开；连接配置由部署环境注入，不进入框架代码。Portal 不直接访问存储。业务 schema 的初始化与迁移由应用负责，并须在接受业务请求前完成。PostgreSQL 业务 SQL 使用 `$1`、`$2` 等参数占位符，不能沿用 SQLite 的 `?`。

部署差异与边界如下：

- **事务并行度**：池大小 `max` 是事务并行度的上限，不是吞吐承诺；`max: 1` 等价于串行，不会获得并行收益。
- **关闭语义**：`close()` 开始即拒绝新的 `capabilities()`、`transaction()` 入口和已有句柄的后续读写。池关闭不代表非合作的 JS Handler 已停止，也不代表在途数据库操作未生效。
- **隔离级别**：实现不设置隔离级别，使用数据库会话默认值；`snapshotRead: false` 与此一致。部署方修改默认隔离级别会改变实际保证，需自行评估。
- **原生错误**：SQLSTATE 位于驱动错误的 `errno`，`code` 是驱动码；框架不将它们映射为业务错误码。

后端测试需要 `MUD_TEST_POSTGRES_URL`，测试默认使用 `READ COMMITTED`。故障注入测试需要 PostgreSQL 14+；测试角色须能创建表、删除表，并终止自己创建的连接。

## 访问声明与登录装配

Handler 默认 `access: 'session'`：请求没有 Session 时以 `AUTH_REQUIRED` 拒绝，且不会打开事务或执行 Handler。登录/注册这类入口声明 `access: 'public'` 并加 `mayChangeSession: true`，在 handler 内校验凭据后调用 `ctx.bindSession(id)`；绑定只在请求成功后生效。退出登录同理：public + `mayChangeSession: true` 的 handler 调 `ctx.unbindSession()`，成功后路由被移除，失败时保留。

凭据校验、用户数据、Session ID 的生成与保留策略属于消费方，框架不提供用户库或登录协议。需要更细的授权判断时，把 `authorize(ctx, method, payload)` 传给 `runServerProcess`：它在 Session 检查之后、事务之前执行，只看到请求身份、`AbortSignal` 与日志器；返回 false 得到 `FORBIDDEN`，抛错按 `INTERNAL_ERROR` 处理，决策受请求 deadline 约束。

`runServerProcess` 返回的 Promise 就是退出信号：收到 `shutdown` 并正常收尾时 resolve，启动失败或链路断开时 reject。入口脚本应把失败映射为非零退出码；Portal 也通过 IPC 断开与退出事件发现 Server 丢失。

## Server 主动事件

Handler 可以在请求内声明事件，框架在请求成功提交后发送（ADR-0008）。`ctx.emit` 发给当前请求的连接；`ctx.emitToSession` 发给该 Session 当前的持有连接；`ctx.emitToSessions`（ADR-0009）一次把同一条事件投递给列表中的每个 Session——列表是业务维护的成员名单，框架不做事件授权：

```ts
registrar.register('room.enter', async (ctx, payload) => {
  const { roomId, sessionIds } = payload as {
    roomId: string;
    sessionIds: readonly string[];
  };
  // 成员与可见性由业务校验：框架不做事件授权。
  ctx.emitToSessions(sessionIds, 'room.entered', { roomId });
  ctx.emit('room.joined', { roomId });
  return { roomId };
});
```

广播计入 `maxEventsPerRequest` 时按一次发射计 1 条，与目标数无关（ADR-0009）；每个 Session 的投递语义与 `emitToSession` 相同，重复 id 投递两次。

事件在 handler 内只进入缓冲：请求失败、超时、取消或回滚时全部丢弃，成功提交后才在响应之后发送。目标 Session 在实际写出前解析当前持有者，所以排队期间的重连会把事件改投新持有者；写出时没有持有者则丢弃。投递是 best-effort，不为离线目标排队、不因失败重试、不保证不重复；事件失败不会改变请求结果。

客户端收到两类下行帧。响应帧保持 `{id, ok, ...}`，事件帧是 `{kind:'event', eventId, event, payload}`：

```ts
socket.addEventListener('message', (event) => {
  const frame = JSON.parse(event.data) as Record<string, unknown>;
  if (frame.kind === 'event') {
    // eventId 为 `${requestId}:${index}`；重放可能重复，可据此去重。
    // 同一发射发给多个连接的帧携带同一 eventId，去重只在单个连接流内判断。
    handleServerEvent(frame);
    return;
  }
  handleResponse(frame);
});
```

事件帧不携带请求的 `id`，也不替代响应：同一个请求先到响应、再到事件。客户端不得因为不认识的事件名或事件帧而断开连接。

## 健康探针（应用层）

core 只提供同步快照，不提供 HTTP 端点（SPEC 6.6）。应用在自己的 HTTP 服务里把 `layer.health()` 映射为探针：`ready === true` 返回 200，否则 503；需要区分原因时把 `state` 与 `executor.state` 写进响应。快照会立即过期，只表达“此刻可以接活”，不能替代请求准入或 deadline。端点属于应用，`examples/minimal/src/portal.ts` 给出了完整实现。

## 入口选择（应用层）

应用通过 `spawn` 闭包选择入口，框架不感知版本：`IpcExecutor` 与 `runServerProcess` 都不接受、不转发、不记录任何版本标识。发布策略（蓝绿、热修、回滚）由应用决定；`switchTo({ spawn })` 只编排进程替换，不解释入口之间的兼容性。替换顺序与失败边界见 SPEC 6.2 与 ADR-0007。

## 硬约束

**子进程必须是 Bun 进程。** `spawnBunServer` 使用 `Bun.spawn` 的 `ipc` 选项，其序列化格式只与其他 Bun 进程兼容。用 `node` 启动 Server 不会报错：`process.send` 存在，消息被写入，但 Portal 收不到 IPC 回调，表现为启动一直等到 `startTimeoutMs` 才失败。`command` 的第一个元素按 `PATH` 解析，部署环境里 `bun` 必须在 `PATH` 上。

**子进程的 stdout 默认混入框架日志。** `spawnBunServer` 让子进程的 stdout/stderr 继承 Portal 的对应流（stdin 被忽略），IPC 走独立通道。往 stdout 写不会破坏消息，但会把裸行混进 Portal 的输出流；若下游按行解析结构化日志，混入的裸行会让解析失败。框架自身的 Server 日志默认写 stdout，因此**生产装配 MUST 给 `runServerProcess` 传一个 `sink` 写 stderr 的 logger，或保证下游不假设每行都合法**；应用自己的诊断信息用 `console.error`。

**启动失败时想从代码里拿到子进程的诊断，给 spawn 传 `stderrTailLines`。** 默认不捕获：stderr 直接继承，Server 因语法错误或模块缺失起不来时，真正的原因只在 Portal 控制台上，`switchTo` 只能 reject 一句没有细节的消息。传 `stderrTailLines: 20` 后 `spawnBunServer` 改为 pipe stderr，保留末尾 20 行并通过 `ServerExitInfo.stderrTail` 暴露；`switchTo` 的失败消息会附带这段文本。为了不改变运维的可见性，捕获模式会把每一块 stderr 原样转发回 Portal 的 stderr（不是经 logger，因此不会被日志级别或自定义 sink 吞掉），所以两种模式在控制台上看到的内容一致。代价是多一条管道与一次最多 `STDERR_DRAIN_GRACE_MS` 的退出前排空等待（默认值见常量定义）；尾部只是诊断，不参与退出判定。

**一个进程只能有一个 `runServerProcess`。** `process.send` 与 `message`/`disconnect` 事件是进程级的，一个进程只有一条到父进程的 IPC 链路。第二次调用会同步抛出以 `a process channel already exists` 开头的错误，而不是让两个实例把同一条消息处理两遍——那等于两个存储写者（INV-002）。需要多个 Server 就启动多个 OS 进程，每个 Portal 只拉起一个。

**Portal 的 `timeoutMs` 是权威。** Portal 侧 `IpcExecutor` 的 `timeoutMs` 决定请求何时在 Portal 结算；发给 Server 的 `timeoutMs` 是“从发送那一刻起还剩多少预算”，Server 只会在自身配置与后端声明之上再收紧，不会放宽。Server 侧配得比 Portal 大没有意义，配得小则先于 Portal 生效；部署时应让 Server 的 `timeoutMs` 不小于 Portal 的。

## 部署检查清单

- **TLS 终止**：不得把明文 WS 直接暴露到不可信网络。部署方必须在不可信网络前终止 TLS（对外 WSS）：推荐由反向代理前置终止，或由具体传输实现自行终止。core 与 `WsTransport` 都不承担 TLS，`WsTransport` 没有 `tls` 选项；TLS 落点见 SPEC 5.2。
- **回环转发**：反向代理转发到 `WsTransport` 时指向 `127.0.0.1`；健康端点同样只放在受保护网络或 TLS 之后，不要单独暴露明文端口。
- **TLS 不是鉴权**：TLS 只保护链路，访问检查与 `authorize` 策略仍由消费方注入（SPEC 3.7）。终止 TLS 不改变 `AUTH_REQUIRED` / `FORBIDDEN` 的语义，也不改变 Envelope 线格式（SPEC 5.4）。
- **Portal 崩溃**：Server 的 IPC 链路断开，日志出现 `IPC_CHANNEL_CLOSED`（`reason: process disconnected`）；Server 在共享的中止预算内尝试排空在途请求并关闭后端，超时或失败会记录日志，随后 `runServerProcess` 仍以 `ServerChannelClosedError` reject；该 rejection 不代表后端已确认关闭。入口脚本应把它映射为非零退出码，让 Portal 看见“异常结束”而不是“正常关闭”。未确认输入随 Portal 一起丢失，这是 SPEC 6.1 允许的。
- **`stop()` 的语义**：Portal 停止接受输入，排空已接受的输入；仍在 Session 屏障前、尚未调用 executor 的请求以 `FRAMEWORK_SHUTDOWN` 结束，排空等待超时后清空连接表时可能落 `TRANSPORT_CLOSED`（SPEC §6.3、§7.1）。随后执行器关闭 Server：声明 `shutdown` 预算，Server 在该预算内排空并关闭存储、回 `closed`，Portal 再有界等待实际退出，必要时 kill 后再等。所有关闭等待都有界；执行器或传输的关闭失败、超时都会被传播（两者同时失败为 `AggregateError`），`stopped` 状态不代表资源已确认释放，重复 `stop()` 返回同一结果。退出仍未确认时保留写者屏障并拒绝关闭，`ConnectionLayer` 在尽力关闭传输后传播失败。`FRAMEWORK_SHUTDOWN` 本身没有阶段信息，不能仅凭它安全重试。外部停止时限必须覆盖连接层排空、执行器关闭、传输关闭三段完整上界，公式见 ADR-0004；`IpcExecutor.closeBudgetMs` 只是中间一段的预算。
- **确认没有孤儿进程**：`process.kill(pid, 0)` 抛 `ESRCH` 可用于检查该 pid 已消失。`pid` 来自 `prepared`/`ready` 消息。框架内部只有 `observed: true` 的退出确认才解除写者屏障；等待超时说明尚未确认，不能仅凭日志诊断进程不可中断。迟到确认只允许在执行器尚可恢复时解除屏障；一次性 `observed: false` 不保证自动恢复，需要部署方处理。
- **`maxPending`**：Portal 未确认缓冲的硬上限（默认值见 `IpcExecutorOptions`），超出后请求以 `FRAMEWORK_QUEUE_FULL` 拒绝。deadline 在 Server 未就绪或不可用时仍会结算请求，只限制单条请求的驻留时间；总数上限控制同时在途的数量，不能用来延长 deadline。
- **`maxRestartBackoffMs`**：崩溃重启退避的上限，默认 5000ms（见 `IpcExecutorOptions`）。显式值必须是 1 到 2^31−1 的安全整数，且不小于 `restartBackoffMs`；超过 2^31−1 的值在构造期抛错（Bun 会把更大的延时钳制为 1ms），不能用来延长等待。调高上限时默认稳定窗口随之取 `max(30_000, timeoutMs, maxRestartBackoffMs)`，显式 `stableResetMs` 则需调用方自行保证不小于 `timeoutMs` 与该上限（ADR-0004）。
- **`maxConnections`**：连接层同时接纳的活跃连接上限（默认值见 `ConnectionLayerOptions`）。达到上限后，新连接以 WebSocket close code `1013`（Try Again Later）关闭，不进入请求处理；连接断开才释放名额。它是准入上限，不是业务 Session 的生命周期限制。
- **`eventSendTimeoutMs`**：所有下行帧写出的上界——事件帧与响应帧共用同一个界（取值顺序与余量理由见 SPEC §3.8、§5.2；默认值见 `ConnectionLayerOptions`）。它约束的是写出，不是断线：帧已开始写出后，断线不会提前释放串行位，因为字节可能已经写出（SPEC §3.8）。显式配置不得超过 Bun `setTimeout` 可接受的最大延时（2^31−1 ms，内部上限），否则构造时抛错——超过该值时 Bun 会把定时器钳制为 1ms，最长与最短的界会互换。
- **`maxQueuedEvents` / `maxQueuedEventBytes`**：每一处事件缓冲的上界（帧数与编码后的字节数，默认值见 `ConnectionLayerOptions`），上界语义、溢出断开、无 holder 时的丢弃与请求终态见 SPEC §3.8。客户端看到 `1013` 应重连并从权威状态恢复，而不是在原连接上继续操作一个已经失真的事件流。
- **`ServerProcessOptions.maxEventsPerRequest`**：`runServerProcess` 的单请求事件上限，默认 1024；`ctx.emit`、`ctx.emitToSession` 与 `ctx.emitToSessions` 共用这个额度，按请求重置。必须是大于等于 1 的安全整数，非法值在启动期拒绝。Handler 未捕获溢出错误时请求以 `INTERNAL_ERROR` 失败，错误信息带实际配置值；一条广播无论目标多少都只占 1 个额度（ADR-0009），扇出的投递放大由连接层事件缓冲的上界约束（上面的 `maxQueuedEvents` / `maxQueuedEventBytes`）。调高前先测量：上限会放大单请求的事件帧数、Portal 与 Server 之间的 IPC 传输量以及连接层事件缓冲的占用，进而影响请求延迟与进程 RSS。依据实际广播扇出和容器内存验证后再调整，不要只按默认值推算容量。
- **事件内存包络**：框架只保证每处缓冲各自有界，进程总量要部署方自己算。量级估算 ≈ `maxConnections × maxQueuedEventBytes × 2`：两处缓冲可同时攒满——该 Connection 的事件队列一份，它那个 Session 的待投递队列一份；两处装的是不同的帧，同一帧不会被重复计数。这是量级估算而非严格上界。部署时必须按实际连接数与容器内存下调这两个选项之一，不能假设默认值安全。
- **事件积压告警**：聚合事件缓冲总字节达到或超过 `eventBacklogWarnBytes`（默认值见 `DEFAULT_EVENT_BACKLOG_WARN_BYTES`）时记一条 `EVENT_BACKLOG_HIGH` warn，带 `bytes`、`frames`、`activeConnections` 与 `warnBytes`。同一段积压只报一次，聚合总量回落到零才重新武装。这是观测信号，不拒绝、不丢弃、不延迟任何事件；按容器内存的几分之一设置它，让它早于 OOM 触发。单连接积压由上面的 `1013` 断开处理，这条告警看的是所有连接加起来的内存占用。
- **出站队列有界**：传输实现必须限制每个连接的出站缓冲；慢客户端积压到上限时会被关闭，而不是无限占用 Portal 内存（SPEC 5.2）。
- **WS 传输容量配置**：`maxMessageBytes`（单条消息上限，双向）、`idleTimeoutSeconds`（空闲超时）、`maxQueuedFrames` 与 `maxQueuedBytes`（每连接出站队列的帧数与字节数上限，溢出时失败并断开该连接，SPEC 5.2）。默认值见 `WsTransportOptions` 及 `resolveWsTransportSettings` 的默认常量；`maxQueuedBytes` 不得小于 `maxMessageBytes`。

### TLS 终止配置要点

反向代理终止 TLS 只需要三件事：对外只监听 TLS 端口、转发 WebSocket upgrade 头、后端只监听回环地址。把下列配置中的 `<portal-port>` 换成 Portal 实际监听端口。

- nginx：`listen 443 ssl;` 配 `ssl_certificate` / `ssl_certificate_key`；`location /` 使用 `proxy_http_version 1.1;`、`proxy_set_header Upgrade $http_upgrade;`、`proxy_set_header Connection "upgrade";`，转发到 `http://127.0.0.1:<portal-port>`。
- Caddy：`example.com { reverse_proxy 127.0.0.1:<portal-port> }`；证书申请与续期由 Caddy 负责。

具体传输实现自行终止 TLS 时，证书、密钥与监听暴露面由该实现负责；core 不读取任何 TLS 配置。

## 常见错误

| 现象                                                                         | 原因与处理                                                                                                          |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| 启动很慢然后失败，日志有 `ipc channel disconnected` 与 `server process lost` | 入口脚本路径写错，子进程以 `Module not found` 退出。检查 `spawn` 的 `command`。                                     |
| Server 反复重启，同一条请求反复失败                                          | Server 起来后崩溃，退避在稳定窗口前不会重置。修掉崩溃原因；重放预算耗尽后请求以 `FRAMEWORK_REPLAY_EXHAUSTED` 结束。 |
| 恢复语义失效，Portal 崩溃后已写入数据无法重放                                | Portal 里直接开了存储。存储只能出现在 Server 的 `createBackend` 里（INV-002）。                                     |
| `start()` 一直等到 `startTimeoutMs` 才失败                                   | 用 Node 启动了 Server。IPC 只在 Bun 进程之间兼容。                                                                  |

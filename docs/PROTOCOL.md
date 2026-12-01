# PROTOCOL

## 客户端线格式

默认 `JsonCodec` 使用 JSON；替换 `Codec` 可改变编码。类型见 [`codec.ts`](../packages/core/src/shared/codec.ts)。

| 帧       | 形状（`?` 表示可选）                        |
| -------- | ------------------------------------------- |
| 请求     | `{id, method, payload?}`                    |
| 成功响应 | `{id, ok: true, result}`                    |
| 失败响应 | `{id, ok: false, error: {code, message}}`   |
| 事件     | `{kind: 'event', eventId, event, payload?}` |

- 请求必须是对象，`id`、`method` 必须是非空字符串；请求与事件帧的 `payload` 均可省略，`payload`、`result` 与事件内容由业务解释。
- 响应原样回填客户端 `id`，不带 `kind`；`ok` 必填，JSON 编码可省略值为 `undefined` 的 `result`。
- 客户端 `id` 对应上下文的 `clientRequestId`，不是框架分配的 `requestId`，不得作为可信身份或唯一性凭据。
- 事件不带请求的 `id`；`eventId` 由连接层分配，为 `${requestId}:${index}`，`index` 为请求内的发射序，从 0 开始。
- 客户端忽略未知帧与未知事件名，不因事件帧断开连接。
- `INVALID_ENVELOPE` 响应的 `id` 为 `''`；`FRAMEWORK_SHUTDOWN` 响应在输入可解码时回填 `id`，否则使用 `''`。

## 进程间握手顺序

Portal 是连接层进程，Server 是业务进程；IPC 消息类型见 [`protocol-messages.ts`](../packages/core/src/ipc/protocol-messages.ts)。

成功 `result` 可带非空数组 `events`，元素为 `{targets, event, payload}`，按发射序携带本请求的事件；空数组或任一元素畸形时整条 `result` 被拒收。IPC 没有单独的事件消息，也不传 `eventId`。

### 启动与恢复

1. Portal spawn Server，发送 `{type: 'hello'}`。
2. Server 返回 `{type: 'prepared', pid}`；此时不打开存储、不注册 Extension、不执行 Handler。
3. Portal 在写者屏障允许时发送 `{type: 'activate'}`。
4. Server 初始化后端、校验能力并注册 Extension，安装请求处理器后返回 `{type: 'ready', pid, capabilities}`。
5. Portal 收到 `ready` 后才投递请求；初次启动时也在此后开始接受连接。

初次 `start()` 的总等待受 `startTimeoutMs` 限制，重试不延长总时限；自动恢复的每一代分别受同值握手时限约束。重复或不合阶段的屏障消息不推进握手，退役世代的消息不改变当前世代状态。

### 版本切换

1. 新 Server 完成 `hello → prepared`；切换期间的请求按容量与各自 deadline 缓冲，不再投递给旧 Server。
2. Portal 与旧 Server 执行关闭握手，并确认旧进程退出；`closed`、kill 返回或退出等待超时均不能替代退出确认。
3. Portal 向新 Server 发送 `activate`，等待 `ready`；prepared 与 ready 两段等待分别受 `startTimeoutMs` 限制。
4. 新 Server 提升为当前进程，缓冲请求按同连接原顺序投递，目标 spawn 用于后续崩溃恢复。

旧进程未退役时切换失败，继续使用旧进程；退役后失败，使用切换前的 spawn 恢复，但必须先确认所有可能持有存储的进程退出。

### 关闭

1. Portal 发送 `{type: 'shutdown', timeoutMs}`，声明 Server 排空请求与关闭后端的整体预算；`timeoutMs` 必须是不超过 2147483647（`setTimeout` 的最大延迟）的正数，否则 Server 记录 `INVALID_IPC_MESSAGE` 并忽略这条 `shutdown`。
2. Server 的有界关闭流程结束后发送 `{type: 'closed', reason: 'shutdown'}`，关闭 IPC 并退出；未激活的 Server 无需打开存储即可关闭，激活后、`ready` 前的 Server 不等待启动完成。
3. Portal 有界等待确认与进程退出，必要时 kill 后再次有界等待；仍无法确认退出则关闭失败，并保留写者屏障。

`closed` 只表示有界关闭流程结束，不代表后端关闭成功或资源已释放。后端关闭失败或等待超时分别记录 `STORAGE_CLOSE_FAILED`、`STORAGE_CLOSE_TIMEOUT`；启动中被停止时，预算耗尽而 `createBackend` 仍未返回记录 `STORAGE_CREATE_TIMEOUT`，所建后端在返回后关闭，该关闭失败记录 `STORAGE_LATE_CLOSE_FAILED`。这些情况仍可能发送 `closed`，存储可能仍被持有，旧写者退出必须以进程退出观测为准。

## 错误码语义

失败响应中的 `error.code` 取框架码或显式 `BusinessError` 的业务码，`message` 不是稳定契约；驱动或运行时错误的偶然 `code` 不透传。

| 码                           | 含义                                           |
| ---------------------------- | ---------------------------------------------- |
| `FRAMEWORK_TIMEOUT`          | 请求超过 deadline                              |
| `FRAMEWORK_QUEUE_FULL`       | 连接输入队列或 Portal 未确认缓冲达到上限       |
| `FRAMEWORK_SHUTDOWN`         | 请求因关闭未取得成功确认                       |
| `FRAMEWORK_REPLAY_EXHAUSTED` | 重放额度用尽                                   |
| `TRANSPORT_CLOSED`           | 请求因传输关闭而结束                           |
| `TRANSPORT_SEND_FAILED`      | 结果无法写回                                   |
| `INVALID_ENVELOPE`           | 入站帧无法解码为合法请求                       |
| `UNKNOWN_METHOD`             | 未注册该 method                                |
| `INTERNAL_ERROR`             | 内部失败、未声明的业务异常或结果编码失败       |
| `AUTH_REQUIRED`              | Handler 要求 Session，但请求入口未携带 Session |
| `FORBIDDEN`                  | 注入的 `authorize` 返回 false                  |

`authorize` 抛错映射为 `INTERNAL_ERROR`。

框架码由 [`WIRE_CODES`](../packages/core/src/shared/wire-codes.ts) 的显式集合判定，不按 `FRAMEWORK_` 前缀分类。其他日志诊断码不属于客户端错误码集合。

默认 WebSocket 传输将 `connection-limit`、`event-backlog` 与 `refusal-backlog` 关闭原因映射为 `1013`；其他传输自行映射关闭动作。传输可在 `close()` 调用内或之后报告断开，连接层对两种时序作相同处理。

## 积压日志

用于诊断 Portal 的事件缓冲积压与拒绝写出积压。

- `EVENT_BACKLOG_DISCONNECTED`：`code`、`reason`、`connectionId`、`buffer`、`closeReason`、`eventId`、`event`、`queuedEvents`、`queuedEventBytes`、`maxQueuedEvents`、`maxQueuedEventBytes`、`sessionId`。
- `EVENT_BACKLOG_HIGH`：`code`、`bytes`、`frames`、`activeConnections`、`warnBytes`。
- `REFUSAL_BACKLOG_DISCONNECTED`：`code`、`reason`、`connectionId`、`closeReason`、`refusal`、`refusalsInFlight`、`maxRefusalsInFlight`、`requestId`、`clientRequestId`；`refusal` 为超限那条拒绝的错误码，后两项在可得时出现。
- `REFUSAL_DROPPED`：`code`、`reason`、`connectionId`、`refusal`、`refusalsInFlight`、`maxRefusalsInFlight`、`requestId`、`clientRequestId`；连接已因积压被请求断开时记录超限的拒绝，不再次断开，`reason` 说明已有断开的原因，其余字段同 `REFUSAL_BACKLOG_DISCONNECTED`。

## 事件丢弃日志

一个 `result` 的事件整批丢弃时只记一条 warn 级 `EVENTS_DROPPED`，`count` 为丢弃的事件数，每个 `result` 至多一条；逐目标的投递丢弃另记 `EVENT_DROPPED`。

- Server：`code`、`count`、`reason`、`requestId`、`connectionId`、`clientRequestId`、`sessionId`、`extension`；`reason` 为 `result-send-failed`（`result` 连同事件发送失败、退回只发 `result`），后三项在可得时出现。
- `IpcExecutor`：`code`、`count`、`reason`、`requestId`、`sessionId`；`reason` 为 `request-not-buffered`（请求已不在未确认缓冲中，丢弃迟到的 `result`）或 `deadline-expired`（请求仍在缓冲中，但到达时已过 deadline）；`sessionId` 在可得时出现，`deadline-expired` 另带 `connectionId` 与可得的 `clientRequestId`；同类丢弃但不带事件的 `result` 只记 debug。
- 连接层：`code`、`count`、`reason`、`requestId`、`connectionId`、`clientRequestId`、`sessionId`；在请求日志上记录，`reason` 为 `shutdown`（关闭开始后才成功的请求）或 `response-encode-failed`（成功响应编码失败、改为回复 `INTERNAL_ERROR` 的请求），`sessionId` 在请求入口带 Session 时出现。

## IPC handler 故障日志

`IPC_HANDLER_FAILED` 是 error 级诊断日志码，不属于客户端错误码集合。两侧在 IPC `onMessage` handler 同步抛错时各记录一条：`code`、`side`、`reason`；`side` 为 `server` 或 `portal`，`reason` 为异常的诊断文本，不记录整条消息或 payload。无自定义 logger 时使用 JSON logger；自定义 logger 的失败不改变故障处理。

同步抛错后停止向该 handler 投递，抛错的消息视为已消费，剩余 inbox 丢弃，不因后续到达或重新注册 handler 而恢复。只有运行期尚未进入关闭的世代，handler 故障才触发失败退出或监督恢复：两侧均通知生命周期所有者；Server 的排空与后端关闭共用既有 `ABORT_TIMEOUT_MS`，关闭 IPC 后 `runServerProcess` reject，由入口以 1 退出，不发送正常 shutdown 的 `closed` 确认；Portal 关闭该代链路，进入既有监督恢复，故障不改变 Portal 的退出码。到达时投递和注册时回放适用同一规则。

Server 已进入关闭后发生 IPC handler 故障时，仍记录 `IPC_HANDLER_FAILED`（`side`、`reason`），但不改变该次关闭的结局、入口退出码与 `closed` 通知语义：正常 shutdown 照常发送 `closed`、resolve 并由入口以 0 退出；已有失败不被这次故障覆盖，也不重复结算或重置关闭预算。

这里的“消费”只约束通道投递，不是请求成功确认。Portal 未确认缓冲中仍在 deadline 与 `maxReplays` 内的输入，在旧进程退出被观测、替代世代 ready 后按 INV-012 重放，每次重放照常递增 `replayCount`；不额外重投旧 inbox，也不豁免或重置重放额度。被丢弃的 `result` 携带的事件一起丢弃，事件仍遵循 best-effort 语义。

## 关闭日志

用于诊断 Server 关闭流程中未按时返回的后端调用、无法关闭的 IPC 链路，以及流程结束后迟到后端的关闭失败；记录后关闭流程照常结束。

- `STORAGE_CLOSE_TIMEOUT`：`code`、`timeoutMs`、`pendingRequests`、`requestIds`；后两项只在 Server 已安装请求处理器时出现。
- `STORAGE_CREATE_TIMEOUT`：`code`、`timeoutMs`。
- `STORAGE_LATE_CLOSE_FAILED`：`code`、`reason`；记录 `STORAGE_CREATE_TIMEOUT` 之后，`createBackend` 才返回的后端关闭失败时记录。此时关闭流程已经结束，所以不用流程内的 `STORAGE_CLOSE_FAILED`，一次关闭流程只报告一种存储结局。
- `IPC_CLOSE_FAILED`：`code`、`stage`、`reason`；关闭 IPC 抛错时记录，`stage` 为 `shutdown`（有序关闭）、`abort`（父进程丢失或 IPC handler 故障后的中止）或 `startup`（启动失败的清理）。Portal 已关闭的链路不再关闭。

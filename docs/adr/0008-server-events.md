# ADR-0008: Server 主动事件

## 背景

业务需要在请求提交后通知当前连接或其它 Session。事件应与请求成败保持一致，但不让框架承担可靠消息系统、成员关系或可见性模型。

## 决定

- 提供 `ctx.emit(event, payload)`、`ctx.emitToSession(sessionId, event, payload)`、`ctx.emitToSessions(sessionIds, event, payload)`，分别寻址请求 Connection、单个 Session 与 Session 列表。事件名和目标 id 必须非空，payload 对框架不透明；成员名单与授权由业务负责。
- 发射只写请求缓冲，失败、超时、取消时丢弃缓冲，终态后拒绝再发射。成功提交后缓冲按发射序随 IPC `result` 一次发出，没有单独的事件消息，因此事件与决定其能否投递的结果一起被 Portal 接受或丢弃。result 连同事件发不出去时，Server 退回只发 result，本请求的事件全部丢弃；事件失败不改变请求终态。
- `maxEventsPerRequest` 限制请求缓冲条目数，广播也只占一条；超限抛可捕获的普通错误，未捕获则请求失败。
- 成功 `result` 的 `events` 是非空数组，元素为 `{targets, event, payload}`，`targets` 为非空的 connection/session 地址数组；没有事件时省略该字段，空数组或任一元素畸形都使整条 result 被拒收。IPC 不传 `eventId`，由连接层分配为 `${requestId}:${index}`，`index` 为发射序，从 0 递增；客户端事件帧为 `{kind:'event', eventId, event, payload}`，响应帧为 `{id, ok, ...}`，不带 `kind`。
- 执行器只经 `ExecutorOutcome.events` 交付事件，没有独立的事件通道；连接层按与 IPC 解析相同的标准校验，畸形 events 使整个 outcome 按 `INTERNAL_ERROR` 处理。进程内 `DispatcherExecutor` 的事件同样投递。`IpcExecutor` 丢弃请求已结算后才到的 result（含旧进程在重放结算后才到的）与到达时已过 deadline 的 result，事件随之丢弃。
- 连接层只按 outcome 是否成功、成功响应能否编码与自身是否仍接收事件决定投递，不复核连接或取消状态。投递在应用 Session 变更之后、写回响应之前同步入队，因此请求所在连接上响应先于本请求的事件，同一请求先 bind 再发给该 Session 的事件送达新 holder。成功响应编码失败时改为回复 `INTERNAL_ERROR`，本请求的事件不投递给任何目标。框架执行器在结算前遇到客户端断开或取消时按失败结算，事件不投递给任何目标；成功结算后请求方才断开时，其余目标照常投递，投向已关闭连接的帧记 `EVENT_DROPPED`。
- Connection 目标固定寻址该连接；Session 目标在实际写出前解析当前 holder，无 holder 即丢弃，不等待上线。takeover 至多改投一次，再次变化则丢弃；同一 Session 的目标事件串行，写出或丢弃后才推进下一条。
- 每 Connection 的事件队列与每 Session 的待投递队列分别受 `maxQueuedEvents`、`maxQueuedEventBytes` 限制，按编码后帧数和字节数计量。尝试入队将超出任一上限时立即以 `event-backlog` 原因请求传输断开当前持有连接，记录 `EVENT_BACKLOG_DISCONNECTED`；恰好装满不触发断开，无 holder 时按目标缺失丢弃。
- 积压断开在决策时刻生效，不等排空或传输回报，传输在 `close()` 内或之后回报均可。已开始请求继续结算、不取消，尚未开始的请求与尚未写出的事件不再执行或写出；具体关闭编码由传输决定，不属于 core 契约。
- 每 Connection 由单一调度器串行执行请求工作与事件，不同 Connection 并发。请求工作覆盖输入准入至结果写出，优先于待写事件，但事件等待受有界数量的请求限制。结果可越过待写事件，不能抢占已开始的帧；同一 Session 的目标事件、同一 Connection 的 connection 目标事件各自保序，两种寻址之间及跨连接不保证发射序。
- 因队列满被拒的输入与关闭开始后到达的输入，其拒绝响应不进入调度器，立即写出，让客户端尽快得知被拒；它们与调度器的写出并发，每连接在途数量受固定上限约束。超限按事件积压的同一规则处理：该条不写出；连接尚未因积压被请求断开时，以 `refusal-backlog` 原因请求传输断开，记录 `REFUSAL_BACKLOG_DISCONNECTED`，断开效果与事件积压断开相同；已请求断开时按关闭目标丢弃，记录 `REFUSAL_DROPPED`。
- 响应与事件写出共用有界等待：显式 `eventSendTimeoutMs` 优先，否则取传输有效的 `sendTimeoutMs` 加固定余量，无有效声明时用默认值。已开始写出的帧按实际有界结果结算，断线不提前释放其 Session 串行位；编码或写出失败记录 `TRANSPORT_SEND_FAILED`，目标缺失等丢弃记录 `EVENT_DROPPED`。
- 关闭时停止接收事件，丢弃全部未写出缓冲与 Session 交接中的在手帧，只记一条 `EVENT_BACKLOG_DISCARDED` 汇总；此后才成功的请求不再入队事件。只排空请求工作，不为待写事件延长关闭。运行期断线取消未写帧，已开始写帧仍按写结果结算。
- 一个 result 的事件整批丢弃时只记一条 warn `EVENTS_DROPPED`，以 `count` 汇总，不逐条记录，也不进入 `EVENT_DROPPED` 的分桶；来源为 Server 退回只发 result、`IpcExecutor` 丢弃 result、关闭期间才成功的请求与成功响应编码失败的请求，每个 result 至多一条，字段见 [PROTOCOL](../PROTOCOL.md#事件丢弃日志)。
- `EVENT_DROPPED` 按原因、目标类型与目标 id 分桶，首条立即记录，此后累计翻倍或日志静默达到 `QUIET_RESET_MS` 时记录；丢弃停止时仍折叠未记的尾批最迟 `QUIET_RESET_MS` 后由清扫写出，关闭时全部写出，各行 `count` 之和等于实际丢弃数。桶数受 `MAX_BUCKETS` 限制，按最近丢弃时间淘汰并先 flush；聚合行保留目标、`count`、`droppedTotal` 与本批首条事件标识，避免日志成为另一条高频流。
- 健康快照汇总事件帧与字节，`backlogDisconnects` 每连接只统计一次事件积压断开，不计拒绝积压断开、普通丢弃或关闭丢弃。聚合字节达到 `eventBacklogWarnBytes` 时告警，稳定归零后重新武装；该阈值不参与准入或投递。

## 后果

- 通知只随成功请求发布，Session 寻址可跟随一次写出前的 holder 变化，不需要把房间或频道模型放进 core。
- 事件是 best-effort：可能丢失或重复，没有离线缓冲、持久化、确认或框架去重。稳定 id 供客户端自行去重，但 id 对应同一逻辑事件依赖重放时发射顺序稳定。
- 事件与 result 共用一次 IPC 发送：一个 payload 无法序列化会丢掉同请求的全部事件，result 仍送达；单个 result 的体积与阻塞代价见 [ADR-0009](0009-broadcast-delivery.md)。
- 成功响应编码失败时客户端收到 `INTERNAL_ERROR`，本请求的事件全部丢弃，与客户端看到的失败一致；已提交的写入不回滚，Session 变更同样保留，其它目标收不到这些写入的通知。
- 取消是否生效由执行器决定，连接层不替执行器撤回成功：无视取消仍返回成功的自定义执行器会让事件照常投给其余目标。
- 断开慢读者牺牲该连接的可用性，避免丢通知后仍在失真状态上继续交互；缓冲上界只约束单个队列，不保证进程总内存或业务扇出成本，容量与速率由部署和业务控制。
- 事件不按 Server 进程代过滤，只随其 result 是否被执行器接受：切换期间原进程仍被接受的结果照常带出事件；严格代际隔离与不可丢通知应由业务状态和客户端恢复机制实现。

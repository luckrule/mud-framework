# ADR-0009: 事件广播投递

## 背景

同一次状态变化常要通知多个 Session。重复发送和编码相同 payload 会把共同开销按收件人数放大；框架应合并共同工作，同时把成员关系与可见性留给业务。

## 决定

- `ctx.emitToSessions(sessionIds, event, payload)` 将一条事件投递给 Session 列表；事件名必须非空，列表必须是数组且每个 id 非空。空数组不缓冲事件，重复 id 按列表重复投递。
- 一次广播只占 `maxEventsPerRequest` 的一个缓冲条目，也只占 result `events` 中的一个元素，并共享连接层分配的一个 `${requestId}:${index}` 形式的 `eventId`；同请求、同发射序的重放保持该 id。
- 所有发射统一为 `events` 中的 `{targets, event, payload}` 元素，`targets` 必须是非空的合法地址数组，单目标也使用单元素数组；Portal 与 Server 使用同一框架／IPC 协议版本，不要求同一进程代，不提供协议兼容分支。
- Portal 每次发射编码一次，各目标共享同一编码帧；投递、缓冲记账与网络写出仍逐目标进行。每个 Session 在写出前解析 holder，无 holder 即丢弃，takeover 至多改投一次，同一 Session 的目标事件串行。
- 每处收件缓冲独立限制帧数与字节数；尝试入队超限时以 `event-backlog` 原因请求传输断开当时的持有连接，记录 `EVENT_BACKLOG_DISCONNECTED`，不改变已开始请求的终态。共享帧不减免各队列的记账，也不构成总扇出上限。
- 编码失败影响整次发射，多目标诊断记录 `targetKind: 'sessions'`、`targetCount` 与首个目标 id；IPC 发送失败影响同一 result 的全部发射，只记一条带 `count` 的 `EVENTS_DROPPED`。目标缺失、连接关闭等投递失败按原因、目标类型与目标 id 独立聚合。
- 框架不提供主题、房间、频道订阅或离线消息；业务决定目标名单、授权、内容过滤与扇出速率。

## 后果

- 编码成本按发射次数承担，IPC 成本按 result 承担，不为每个目标重复共同工作；目标列表、投递队列和网络写出成本仍随收件人数增长。
- 整次发射共享编码失败面，同一 result 的全部发射共享 IPC 失败面，单目标投递成败仍互不保证；事件保持 best-effort，不提供全体送达或原子广播。
- 重复目标收到相同 `eventId`，按 id 去重的客户端只保留首帧；需要可区分的重复通知时应分别发射，使每次通知获得独立 id。
- 宽广播可同时触发多个慢读者的积压断开；缓冲上界不能代替业务成员规模、发射速率与部署容量控制。
- 单个 result 的总量由 `maxEventsPerRequest` 和业务 payload 的大小决定，两端事件循环会按体积阻塞：数 MB 的 result 往返在数十毫秒量级，数十 MB 起可达秒级。

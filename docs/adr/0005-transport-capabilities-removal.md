# ADR-0005: 传输接口不做能力协商

## 背景

能力声明只有在框架据此选择可执行路径时才构成契约。请求顺序、队列、重放与 Session 路由由框架统一实现，不需要按传输能力分叉。

## 决定

- `Transport` 不提供能力协商，接口包含 `start`、`stop` 与可选的单帧发送上界 `sendTimeoutMs`。
- 传输只负责接受连接、交付入站数据、写出发站数据和关闭；core 必须显式注入传输，不包含或 import 具体实现，也不提供默认传输。
- 传输保证连接标识在连接层实例生命周期内唯一、出站缓冲有界，并容许同一连接上的并发 `send`；缓冲耗尽时显式失败并终止连接；`close()` 生效或传输自行断开后不再调用 `onMessage`，不论 `onDisconnect` 是否已上报。`close()` 引起的断开可在调用内或之后经 `onDisconnect` 上报。Session 路由、输入缓冲、重放属于 Portal，访问检查属于 Server，认证与授权策略属于消费方。
- `TransportConnection.close` 接收 `connection-limit`、`event-backlog` 或 `refusal-backlog` 语义原因，具体协议动作由传输映射；`onDisconnect` 的字符串原因独立表示实际观测到的断开。
- 存储能力声明驱动事务时限、降级告警与 Extension 依赖校验，保留在存储边界，不类推为传输能力协商。

## 后果

- 传输作者实现统一职责，无须填写不影响行为的能力字段；无法承担职责的传输不受支持。
- `sendTimeoutMs` 只供框架推导写出上界，不代表一套能力降级协议；新增传输不需要修改 core。
- core 不承诺协议专用关闭码；WebSocket 实现将这些语义原因都映射为 `1013`，其它传输自行选择关闭动作。

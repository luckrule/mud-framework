# ADR-0003: 存储边界

## 背景

数据库的事务、并发与一致性能力并不等价，框架不能承诺后端未提供的保证。驱动与方言的演进也不应绑住 core 的发版。

## 决定

- core 定义 `StorageBackend`、事务接口与能力类型，不包含或 import 具体生产后端；后端由独立包实现、测试与发布。
- 后端完整声明 `transactions`、`concurrency`、`snapshotRead`、`uniqueConstraint`、`maxTransactionDurationMs`，不支持的能力明确声明；无事务时长上限用 `Infinity`。
- Server 启动时校验声明，对每个降级维度各记录一次告警。Extension 的 `requires` 不满足时不注册；必需 Extension 不满足时整个 Server 启动失败。
- 请求时限取框架配置、后端 `maxTransactionDurationMs` 与调用方剩余预算的最小值。
- `concurrency: 'single'` 的后端内部串行化事务，core 不调度其排队；`transactions: 'none'` 时首次写失败后拒绝本请求的后续写入，读取仍可进行，已写入部分不撤销。

## 后果

- 消费方按需装配后端，新增后端不改 core；框架测试可使用替身，能力差异由显式契约表达。
- 接口或必填能力字段变化需要同步调整后端；框架能校验声明形状，不能证明后端真实兑现了声明。
- 更换后端必须重新评估业务依赖。弱事务的补偿与幂等、单连接的串行吞吐代价由后端与业务承担。

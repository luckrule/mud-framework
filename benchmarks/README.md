# Benchmarks

基准不进 CI、不做性能断言；全部在同一主机运行，结果不作为跨机器容量或性能承诺。各组排除 warmup，配置默认值以对应入口与配置源码为准。

| 命令                   | 测量对象                         |
| ---------------------- | -------------------------------- |
| `bun run bench:logger` | `safeLogger` 每调用开销          |
| `bun run bench:game`   | 游戏请求热路径与空闲崩溃恢复     |
| `bun run bench:switch` | 一次真实版本切换期间的等待与耗时 |
| `bun run bench:load`   | 独立生成器进程驱动的玩家级负载   |
| `bun run bench`        | 仅聚合 logger 与 game            |

## Logger

[`logger.ts`](logger.ts) 对比同一 no-op logger 的直接调用与 `safeLogger` 包装，按 ABBA 交替采样，报告 ns/call、ops/s 与配对差值的中位数 / 范围；只有差值中位数与整个范围均大于零才报告成本与 ratio。`createJsonLogger` 的无 I/O sink 结果单独列作参照。

## 游戏热路径

[`game/index.ts`](game/index.ts) 测单客户端顺序 look、不同客户端数的并发 look、往返 move、say 响应与接收事件延迟，以及空闲时 kill Server 到首个成功响应的恢复耗时；每客户端至多一个在途请求。恢复轮询在确认原 Server 已退出或替代 Server 就绪后才发请求，被杀 Server 的响应不计为恢复；发不出 kill 或已 kill 但超时未观测到恢复时非零退出，无法取得 Server PID 时标注跳过。

默认启动真实 Portal + Server + WebSocket + SQLite，数据放临时目录；设置 `BENCH_URL` 或 `GAME_SLICE_URL` 时复用 Portal，不再启动或终止其进程，也不测恢复。

配置：`BENCH_REQUESTS`、`BENCH_WARMUP`、`BENCH_CLIENTS`、`BENCH_PER_CLIENT`、`BENCH_DATA_DIR`、`BENCH_KEEP=1`、`REQUEST_TIMEOUT_MS`。

## 版本切换

[`game/switch/index.ts`](game/switch/index.ts) 先测基线，再触发 `switchTo`，最后测恢复段；切换窗口为触发至切换完成再加固定余量，与窗口重叠的请求计入窗口。

- 报告切换耗时、控制端点往返、三段成功请求延迟、失败 / 超时 / 掉线与错误码；失败和超时不进入延迟分布，超时分列 client / framework，无成功样本不记零延迟。
- 默认开启双客户端 say 探针；序号仅在成功后推进，接收端报告同 epoch 的缺口与重复；重复可能来自超时后重试，不能据此区分重复执行与重复投递。
- 装配、连接、切换拒绝、控制请求超时（含响应体读取与解析）、清理失败或基线 / 窗口无样本时非零退出；请求错误、超时、掉线、事件缺口仅报告。

配置见 [`game/switch/support.ts`](game/switch/support.ts)：`SWITCH_CLIENTS`、`SWITCH_INTERVAL_MS`、`SWITCH_DURATION_SEC`（含 warmup）、`SWITCH_WARMUP_SEC`、`SWITCH_DATA_DIR`、`SWITCH_KEEP=1`、`SWITCH_EVENTS=0`、`REQUEST_TIMEOUT_MS`。

复用外部 Portal 时同时设置 `SWITCH_URL` 与 `SWITCH_CONTROL_URL`，跳过进程启动、PID 检查与数据清理；外部 Portal 提供切换控制端点。

## 玩家级负载

[`game/load/index.ts`](game/load/index.ts) 启动 Portal、Server 与多个生成器进程；客户端登录并按房间分组，统一 go 屏障后 warmup，再测量。

- 每客户端至多一个在途请求；sender 执行命令，listener 只接收事件。`realistic` 使用随机 think time，`saturate` 不等待；`who` 计入 `game.look` 读路径。
- say 的序号仅在成功后推进，失败重试复用序号；按 sender / 房间 epoch 统计缺口与重复，另计接收者换房、过期 epoch。事件延迟由同机 `Date.now()` 对齐，分辨率为毫秒。
- 延迟直方图分位数取桶上界，min / max 单独精确记录；60 s 以上的溢出桶没有上界，落在其中的分位数只标下界（`>60000.0`）；无样本时不记零延迟，延迟显示 `no samples`，room.say 窗口表的空窗显示 `n/a`；ops/s 的分母为各生成器测量窗口的并集；`deliveries/say` 以成功 say 为分母，超时但已提交时可能大于 1。
- `room.say` 另按发送时间分入测量起点对齐的 5 分钟窗口，使用半开测量区间；JSON 仅保存有样本窗口，报告补齐中间空窗。
- Linux 下采样 Portal / Server 的 RSS 与 fd；可用 `LOAD_RESOURCE_JSONL` 输出采样，文件在运行开始时截断，进程退出或读取失败时指标可缺失。
- 默认启用计数 Server，统计 IPC 帧数 / JSON 字节数与 sender 请求耗时，结果包含 setup、login、logout；性能比较须使用相同 `LOAD_SERVER_STATS` 配置，崩溃或重启时统计可能缺失或只含最后一个 Server。

| 配置组            | 环境变量                                                                                                                   |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------- |
| 规模与分组        | `LOAD_CLIENTS`、`LOAD_SENDERS`、`LOAD_GENERATORS`、`LOAD_ROOM_SIZE`                                                        |
| 节奏与时长        | `LOAD_MODE=realistic\|saturate`、`LOAD_MIX`、`LOAD_THINK_MS`、`LOAD_DURATION_SEC`、`LOAD_WARMUP_SEC`、`REQUEST_TIMEOUT_MS` |
| 数据与结果        | `LOAD_RUN_TAG`、`LOAD_DATA_DIR`、`LOAD_KEEP=1`、`LOAD_RESOURCE_JSONL`                                                      |
| 统计与外部 Portal | `LOAD_SERVER_STATS=true\|false`（默认 true）、`LOAD_URL`                                                                   |

完整配置见 [`game/load/support.ts`](game/load/support.ts)。单发送者扇出使用 `LOAD_SENDERS=1` 并让 listener 与 sender 同房；生成器也可能先饱和，可调整 `LOAD_GENERATORS`。

`LOAD_URL` 复用外部 Portal 时不启动或清理其进程，不提供 PID 采样或精确 IPC / Handler 统计；并发运行不得共用数据库。负载超时、队列满与事件缺口只报告，装配、连接或清理失败才非零退出。

存储比较时将 `LOAD_DATA_DIR` 指向目标文件系统，不能把临时目录结果直接当作真实磁盘表现：

```sh
LOAD_DATA_DIR=benchmarks/.load-data bun run bench:load
```

## 清理

自建装配在关闭客户端 / 生成器后向 Portal 发送 SIGTERM，有界等待并检查 Server 退出，必要时 SIGKILL；只有 Portal 优雅退出且无幸存 Server 才删除临时目录，否则保留现场并非零退出。切换基准运行失败时也保留现场。

`*_KEEP=1` 保留临时数据；显式指定的数据目录属于用户数据，不删除；复用外部 Portal 不负责其生命周期。停止等待使用完整外部预算，见 [运行与关闭](../docs/INTEGRATION.md#运行与关闭)。

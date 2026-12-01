# 游戏切片示例

房间、移动、拾取 / 丢弃、同房间广播、登录 / 登出与同名接管；状态保存在 SQLite。环境准备见 [CONTRIBUTING](../../docs/CONTRIBUTING.md)，框架装配见 [INTEGRATION](../../docs/INTEGRATION.md)。

`game.login {name}` 不校验凭据，任意人可用同名接管 `player:<name>`；此示例不是生产认证方案。

## 运行

在仓库根分别运行 Portal 与客户端：

```sh
PORTAL_PORT=9090 bun run examples/game-slice/src/portal.ts
PORTAL_PORT=9090 bun run examples/game-slice/src/client.ts --name alice
```

脚本化双人演示连接已有 Portal：

```sh
GAME_SLICE_URL=ws://127.0.0.1:9090/ bun run examples/game-slice/src/demo.ts
```

演示每次以带随机后缀的新玩家（`alice-<后缀>`、`bob-<后缀>`）登录，从 `square` 出发，因此可在同一数据上重复运行。前提是 `market` 地面上有 `bread`：演示拾取后会放回，后续步骤失败时也放回；若 `bread` 被其他玩家持有，或演示在拾取与放回之间被强制终止或断线，按下文重置数据。

| 配置                      | 用途                                                              |
| ------------------------- | ----------------------------------------------------------------- |
| `PORTAL_PORT`             | WebSocket 端口，默认 8080，0 为随机端口；监听地址打印到 stdout    |
| `GAME_SLICE_URL`          | 客户端 / demo 的完整连接地址，优先于端口配置                      |
| `PLAYER_NAME` / `--name`  | 客户端玩家名                                                      |
| `GAME_SLICE_DATA_DIR`     | 数据目录，默认 `examples/game-slice/data`，数据库为 `game.sqlite` |
| `GAME_SLICE_SERVER_ENTRY` | 初始与替换 Server 共用的入口文件                                  |
| `GAME_SLICE_CONTROL=1`    | 启用回环地址、随机端口的切换控制端点，默认关闭                    |

Portal 只监听 `127.0.0.1`；`Ctrl+C` 或 `SIGTERM` 停止 Portal。Server 自动创建数据目录、表与缺失种子，不覆盖已有行；重置数据前停止 Portal，再删除数据目录。

## 客户端命令

| 命令             | Handler          | 用途             |
| ---------------- | ---------------- | ---------------- |
| `look` / `l`     | `game.look`      | 当前房间快照     |
| `who`            | `game.look`      | 同房间其他玩家   |
| `go <direction>` | `game.move`      | 沿出口移动       |
| `say <text>`     | `game.say`       | 同房间广播       |
| `take <item>`    | `game.take`      | 按 ID 或名字拾取 |
| `drop <item>`    | `game.drop`      | 丢下背包物品     |
| `inv`            | `game.inventory` | 背包             |
| `quit` / `exit`  | `game.logout`    | 解绑并关闭连接   |

Handler 注册、返回值、参数限制、业务错误与事件 payload 见 [`src/game.ts`](src/game.ts)；客户端在 [`client-lib.ts`](src/client-lib.ts) 中分流响应与事件。世界种子与 schema 见 [`src/world.ts`](src/world.ts)。

## 持久化与接管

- 登出不清空位置或背包；旧连接的 logout 仅在数据库 holder 与其 Connection ID 匹配时清理在线标记，否则返回 `{loggedOut: false, superseded: true}`。
- 登录使用 upsert；移动以 `requestId` 写入 `applied_moves` 幂等账本；重复 take / drop 返回 `alreadyOwned` / `alreadyHere`，不重复转移物品。
- `game.say` 使用 `emitToSessions`，移动与物品事件使用 `emitToSession`；移动重放按当前成员重发，目标或发射顺序变化时不能仅凭 `eventId` 消除重复，通用投递语义见 [主动事件](../../docs/INTEGRATION.md#主动事件)。
- 突然断线不清理数据库在线标记，快照可包含已离线玩家；`applied_moves` 不清理，示例没有在线态超时与账本保留任务。

## 热升级演练

Server 的 argv 版本为 `v1` 或 `v2`，缺省 `v1`，共用 schema 与种子；v2 的 `room.say` 文本带 `[v2] ` 前缀。

启用控制端点后，Portal 打印 `http://127.0.0.1:<port>/switch`；`POST /switch` 接受 `{"version":"v1"}` 或 `{"version":"v2"}`，并发切换返回 409，成功返回 `{ok: true, durationMs, fromPid?, toPid?}`，失败返回 500 与 `error`。

```sh
bun run examples/game-slice/hot-switch.ts
```

演练自行创建 Portal、客户端与临时数据，执行 v1 → v2 → v1；断线、超时、命令最终失败、延迟超限、状态丢失或清理失败均判失败，事件缺口只报告。

## 验证

```sh
bun test tests/integration/game-slice.test.ts
```

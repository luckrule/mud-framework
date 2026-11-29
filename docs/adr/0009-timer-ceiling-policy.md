# ADR-0009: setTimeout 延时的上限处置原则

## 背景

Bun 会把超过 2^31−1 ms 的 `setTimeout` 延时静默钳为约 1ms（SPEC §3.8 记载）：延时写错或派生越顶时，计时器不报错、直接立即到期，运行期表现为一场说不清来源的误超时。此前 SPEC 只对 `ConnectionLayer` 的两处界（事件写出上界与 `shutdownTimeoutMs`）做了裁决——显式值超限构造抛错，MUST NOT 钳制——其余定时器入参没有成文规则。

#19 盘点了全仓 9 个 `setTimeout` 直装点，其中四个构造入参面此前没有上限：core executor 的 `timeoutMs` 与 `startTimeoutMs`（含由它们派生的默认值）、connector-ws 的 `sendTimeoutMs`、core server 的 `dispatcher.timeoutMs`。core executor 的派生量（如 `shutdownTimeoutMs + SHUTDOWN_ACK_SLACK_MS`）在各个组成部分都合法、组合越顶时被 Bun 钳为 1ms，graceful close 期间计时器立即到期，误杀正在排空的进程——配置错误发生在装配时，故障却在关闭阶段出现，现场只剩「关闭立刻失败」。

需要一条覆盖所有 `setTimeout` 类延时的一般原则，此后逐面落地时不再重议。

## 决定

`setTimeout` 类延时的处置原则：

- **构造入参**：显式传入的延时选项超过 2^31−1 一律构造期拒绝（抛错），不钳制。
- **派生量**：由合法配置相加、取默认等方式派生的延时，在使用点封顶（`clampTimerDelay`），不拒绝。

依据：对显式入参静默钳制，等于把调用方的配置错误搬运到运行期最不可观测的位置；构造期拒绝让错误在装配时暴露。这与 SPEC §3.8 对 ConnectionLayer 的既有裁决一致，本 ADR 将其上升为所有定时器入参的一般原则。派生量不拒绝，是因为每个组成部分都已通过各自的构造校验，越顶来自组合而非调用方直接写错，拒绝会使合法配置无法装配；在使用点封顶保持有界，行为可预期。

### 边界

- core 的 `MAX_TIMER_DELAY_MS` 刻意不导出（`validation.ts` 头注：扩公共面即把实现细节变成契约）。connector-ws 因此保留本地常量 `TIMER_DELAY_CAP_MS`，注释锚定同一上限，不引入对 core 的 runtime 值依赖。
- 跨包统一校验函数经评估否决：各包的校验面与错误契约独立演进，统一函数会把 core 的内部惯例变成跨包公共 API。
- send-queue 的 `TIMER_DELAY_CAP_MS` 保留为纵深防御第二层：`sendTimeoutMs` 构造校验拒绝显式超限，队列内部对每次调度仍封顶，防内部派生或未来改动漏网。
- 错误消息契约按各面既有惯例，不因统一而改动：core 侧抛 plain `Error`，句式「must ... got ...」；connector-ws 按 TypeError/RangeError 二分。

## 后果

- 四个构造入参面（PR #36）与 ConnectionLayer 既有裁决行为一致：显式超限一律构造期失败，派生量一律在使用点封顶。
- 此后同类决策以本 ADR 为成文依据：新增定时器入参按「显式拒绝、派生封顶」落地，不再逐次重议。

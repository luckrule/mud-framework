/**
 * The time budgets the Portal spends on a Server, kept apart from the state
 * machine that spends them: the defaults, the constants the close formula is
 * built from, the formula itself, and the stderr waits.
 */

/** Max replays of one request before it reaches a terminal state. */
export const DEFAULT_MAX_REPLAYS = 3;

/** Base for exponential restart backoff in ms; the cap is configurable. */
export const DEFAULT_RESTART_BACKOFF_MS = 100;

/**
 * Default ceiling for exponential restart backoff. Overridable per executor
 * through `IpcExecutorOptions.maxRestartBackoffMs`; explicit values are checked
 * at construction, not on the restart path.
 */
export const DEFAULT_MAX_RESTART_BACKOFF_MS = 5000;

/**
 * The default stability window: long enough to outlast the longest request and
 * the backoff cap. Deriving it from the cap keeps a raised cap from making the
 * window shorter than the wait it must cover; an explicit `stableResetMs`
 * bypasses this formula, so its relation to the cap is the caller's. Both
 * inputs are bounded by `MAX_TIMER_DELAY_MS` at construction, so the derived
 * window cannot cross that ceiling either.
 */
export function resolveStableResetMs(
  timeoutMs: number,
  maxRestartBackoffMs: number,
): number {
  return Math.max(30_000, timeoutMs, maxRestartBackoffMs);
}

/** Grace period for a graceful shutdown before killing. */
export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 5000;

/**
 * Bounds one exit-confirmation wait, not the process lifetime. An expired wait
 * leaves the process unconfirmed and blocks replacement launch or activation.
 */
export const EXIT_WAIT_TIMEOUT_MS = 2000;

/**
 * Slack on top of the graceful-close grace before the Portal gives up on
 * `closed`. The grace is declared to the Server in the `shutdown` message, but
 * the Server starts spending it when the message arrives — one IPC hop after the
 * Portal started its own timer. Waiting exactly the declared grace would
 * therefore always end first and kill a Server that was about to send `closed`,
 * which is the defect the declaration exists to remove. The slack covers the
 * hop, so "the Server used its whole budget" is the observable outcome.
 */
export const SHUTDOWN_ACK_SLACK_MS = 250;

/**
 * Bounds how long exit reporting waits for the stderr pipe to drain. Bun
 * reports the exit independently of the pipe, so without this the tail a
 * consumer reads can be empty; a grandchild can keep the pipe open forever, so
 * the wait has to be bounded — the tail is diagnostic, not evidence.
 */
export const STDERR_DRAIN_GRACE_MS = 250;

/**
 * How long a failed switch waits for a replacement that already died to report
 * its exit. Bounded because the exit confirms storage was released but the
 * stderr tail is only a diagnostic: an unobservable exit must not delay the
 * rejection. It outlasts the drain grace because the tail is final only once
 * `exited` resolves, and the 250ms on top covers the channel close that wakes
 * the switch arriving before the exit report that starts the drain.
 */
export const SWITCH_STDERR_GRACE_MS = STDERR_DRAIN_GRACE_MS + 250;

/**
 * Bounds concurrent unacknowledged requests within their deadlines. Portal-side
 * deadlines still settle individual requests when the Server is unavailable.
 */
export const DEFAULT_MAX_PENDING = 10_000;

/**
 * The sequential waits a close performs, summed.
 *
 * 1. interrupt a `switchTo` in flight and wait for it to release its staged
 *    process — `shutdownTimeoutMs` (see `abortSwitchForClose`);
 * 2. drain the requests buffered but not yet acknowledged —
 *    `shutdownTimeoutMs`;
 * 3. send `shutdown` and wait for the Server's `closed` — the declared grace
 *    plus `SHUTDOWN_ACK_SLACK_MS` (see `waitForClosed`);
 * 4. wait for the process to exit — `EXIT_WAIT_TIMEOUT_MS`;
 * 5. if it did not, kill it and wait once more — `EXIT_WAIT_TIMEOUT_MS`;
 * 6. confirm the exit of a replacement a `close()`-aborted switch abandoned,
 *    which may already hold storage: wait → kill → wait once more —
 *    `2 * EXIT_WAIT_TIMEOUT_MS` (see `confirmAbandonedExits`).
 *
 * The two shutdown timeouts are not the same wait: one is Portal's own drain,
 * the other is the Server's graceful close, which is why both are counted.
 *
 * Step 3's grace is also the budget declared to the Server in the `shutdown`
 * message, so the Server's whole graceful close fits inside step 3 by
 * construction — that is what keeps a correctly closing Server from being
 * killed by step 5.
 */
export function closeBudget(shutdownTimeoutMs: number): number {
  // Step 1 and 2 share the same declared bound, so they are counted twice.
  const switchAbortMs = shutdownTimeoutMs;
  const drainMs = shutdownTimeoutMs;
  const gracefulCloseMs = shutdownTimeoutMs + SHUTDOWN_ACK_SLACK_MS;
  const exitWaitMs = EXIT_WAIT_TIMEOUT_MS;
  const postKillExitWaitMs = EXIT_WAIT_TIMEOUT_MS;
  const abandonedExitWaitMs = EXIT_WAIT_TIMEOUT_MS * 2;
  return (
    switchAbortMs +
    drainMs +
    gracefulCloseMs +
    exitWaitMs +
    postKillExitWaitMs +
    abandonedExitWaitMs
  );
}

import type { IpcMessage, ShutdownMessage } from '../ipc/protocol.ts';
import type { Logger } from '../logging/types.ts';
import { elapsedMs, settleWithin } from '../shared/timeout.ts';
import { messageOf } from '../shared/validation.ts';
import type { RequestRunner } from './request-runner.ts';
import type { Runtime, ServerStartup } from './server-startup.ts';

/**
 * Budget for closing storage when nobody waits for `closed`: an abort (Portal
 * died, nobody can read a result) or a failed start. One deadline shared by the
 * drain and the close, deliberately unrelated to `timeoutMs`: an orphan holds
 * storage beside the next Server for as long as it waits, and a failed start
 * delays the exit its Portal must observe before starting another writer. A
 * handler that cannot finish in 5s is abandoned rather than honoured.
 */
export const ABORT_TIMEOUT_MS = 5000;

/**
 * What a close flow settles: the running Server, or a start that has not
 * reached `ready`. A start accepted no request, so it has nothing to drain.
 */
export type CloseTarget =
  | { readonly runtime: Runtime; readonly runner: RequestRunner }
  | { readonly startup: ServerStartup };

/**
 * The flow that closes the link, reported as the `stage` of `IPC_CLOSE_FAILED`:
 * an orderly `shutdown`, an abort after the parent was lost, or the cleanup of
 * a failed start. A link Portal closed is not closed again, so the abort after
 * a lost link reports none.
 */
export type ChannelCloseStage = 'shutdown' | 'abort' | 'startup';

export interface ServerShutdownDeps {
  readonly logger: Logger;
  /** Reads the abort budget: the test override, else `ABORT_TIMEOUT_MS`. */
  readonly readAbortBudgetMs: () => number;
  /** Returns whether the message was sent; callers may ignore it. */
  readonly sendQuietly: (message: IpcMessage, what: string) => boolean;
  /** Closes the link unless it is already closed; never throws. */
  readonly closeChannel: (reason: string, stage: ChannelCloseStage) => void;
  /** Enters `shutting-down`; the facade owns the phase field. */
  readonly markShuttingDown: () => void;
  /** Resolves the process completion with no error. */
  readonly complete: () => void;
  /** Rejects the process completion because the link died. */
  readonly rejectCompletion: (reason: string) => void;
}

/**
 * Owns the closing half of a Server process: the orderly drain that ends in
 * `closed`, and the abort used when nobody is left to receive one.
 * The facade owns the phase, the channel lifecycle and the completion promise.
 */
export class ServerShutdown {
  constructor(private readonly deps: ServerShutdownDeps) {}

  /** The fixed budget of a close nobody waits on; see `ABORT_TIMEOUT_MS`. */
  get abortBudgetMs(): number {
    return this.deps.readAbortBudgetMs();
  }

  begin(target: CloseTarget, message: ShutdownMessage): void {
    this.deps.markShuttingDown();
    // Stop accepting before draining, so the drain below has a closed set of
    // requests and nothing new can enter the backend.
    const budgetMs = message.timeoutMs;
    this.deps.logger.info(
      { pendingRequests: runnerOf(target)?.running ?? 0, budgetMs },
      'server shutting down',
    );
    void this.shutdown(target, budgetMs).catch((error: unknown) => {
      // Nothing below `shutdown` is expected to throw, the link close
      // included. An unexpected failure still closes the link, a no-op if the
      // flow already did, and resolves the completion.
      this.deps.logger.error(
        { code: 'SHUTDOWN_FAILED', reason: messageOf(error) },
        'server shutdown failed',
      );
      this.deps.closeChannel('shutdown failed', 'shutdown');
      this.deps.complete();
    });
  }

  private async shutdown(target: CloseTarget, limitMs: number): Promise<void> {
    const startedAt = performance.now();
    // Every accepted request settles to a terminal state, bounded by the
    // per-request timeout the dispatcher already enforces, and its result still
    // goes out before `closed`. The backend close is attempted, not confirmed:
    // one that fails or overruns the budget is logged and `closed` still goes
    // out, so `closed` marks the end of this bounded flow and the writer
    // barrier waits for the process exit instead.
    await this.drainAndClose(target, limitMs);
    this.deps.sendQuietly({ type: 'closed', reason: 'shutdown' }, 'closed');
    // The link itself goes last, after the final message.
    this.deps.closeChannel('shutdown complete', 'shutdown');
    this.deps.logger.info(
      { durationMs: elapsedMs(startedAt) },
      'server process stopped',
    );
    this.deps.complete();
  }

  /**
   * Drains and closes the backend under one deadline: the caller declared a
   * single budget for the whole close, so the second step spends what the first
   * left rather than a second full one.
   */
  async drainAndClose(target: CloseTarget, limitMs: number): Promise<void> {
    const deadlineAt = performance.now() + limitMs;
    await runnerOf(target)?.drain(limitMs);
    await this.closeStorage(
      target,
      Math.max(1, Math.round(deadlineAt - performance.now())),
    );
  }

  /**
   * Closes the storage, which is mandatory, but bounded: a backend that waits
   * for its queue, or a start stuck in `createBackend`, would otherwise keep
   * the flow from ever ending. The wait is abandoned, not the close: the call
   * is still made, and a failure within the budget is logged.
   */
  private async closeStorage(
    target: CloseTarget,
    limitMs: number,
  ): Promise<void> {
    // `settleWithin` consumes a rejection itself, so the failure is read from
    // the result instead of being mapped into a value first.
    const closing =
      'startup' in target
        ? target.startup.close()
        : target.runtime.executor.close();
    const outcome = await settleWithin(closing, limitMs);
    if (outcome.status === 'timeout') {
      this.logOverrun(target, limitMs, closing);
      return;
    }
    if (outcome.status === 'rejected') {
      this.deps.logger.error(
        {
          code: 'STORAGE_CLOSE_FAILED',
          reason: messageOf(outcome.error),
        },
        'storage backend could not be closed',
      );
    }
  }

  /**
   * Names the call that had not returned when the budget ran out; either way
   * storage may still be held. Each line carries only what applies to it: a
   * start accepted no request, so only a running Server names pending ones.
   */
  private logOverrun(
    target: CloseTarget,
    limitMs: number,
    closing: Promise<void>,
  ): void {
    if ('runner' in target) {
      this.deps.logger.error(
        {
          code: 'STORAGE_CLOSE_TIMEOUT',
          timeoutMs: limitMs,
          pendingRequests: target.runner.pending,
          requestIds: target.runner.pendingRequestIds,
        },
        'storage backend close exceeded its budget; continuing',
      );
      return;
    }
    // Read when the budget ran out: a creation that returned within it
    // leaves the close itself as the call that overran.
    if (target.startup.creatingBackend) {
      this.deps.logger.error(
        { code: 'STORAGE_CREATE_TIMEOUT', timeoutMs: limitMs },
        'storage backend still being created when the close budget ran out; continuing',
      );
      // The backend it returns is closed after this flow has ended, so the
      // flow's own close codes no longer apply to that close.
      void closing.catch((error: unknown) => {
        this.deps.logger.error(
          { code: 'STORAGE_LATE_CLOSE_FAILED', reason: messageOf(error) },
          'storage backend created after the close budget could not be closed',
        );
      });
      return;
    }
    this.deps.logger.error(
      { code: 'STORAGE_CLOSE_TIMEOUT', timeoutMs: limitMs },
      'storage backend close exceeded its budget; continuing',
    );
  }

  async abort(target: CloseTarget, reason: string): Promise<void> {
    // Nobody can receive results any more. Settle the in-flight work first so
    // the backend is closed on a known state, then hand the reason to the
    // caller, which owns the exit code.
    //
    // The budget is fixed and short (ABORT_TIMEOUT_MS), not derived from
    // `timeoutMs`: Portal is gone, so nobody is waiting for this process, and a
    // long wait only extends the window in which this orphan and the next
    // Server both hold the storage. It is one deadline shared by both
    // steps, not one per step, so the total is what the constant promises.
    const limitMs = this.deps.readAbortBudgetMs();
    try {
      await this.drainAndClose(target, limitMs);
    } catch (error) {
      // Every caller uses `void abort(...)`, so a throw here would be an
      // unhandled rejection while `completion` never settles.
      this.deps.logger.error(
        { code: 'ABORT_DRAIN_FAILED', reason: messageOf(error) },
        'server abort drain failed',
      );
    }
    // On the parent-gone path the link is still open, and an open IPC channel
    // keeps the event loop alive: the whole point is that an orphaned process
    // goes away rather than lingering as a second writer. A close that throws
    // is logged, not thrown, so `completion` still rejects.
    this.deps.closeChannel('aborting', 'abort');
    this.deps.rejectCompletion(reason);
  }
}

export function runnerOf(target: CloseTarget): RequestRunner | undefined {
  return 'runner' in target ? target.runner : undefined;
}

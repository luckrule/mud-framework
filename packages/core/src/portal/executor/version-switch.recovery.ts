import { SWITCH_STDERR_GRACE_MS } from '../../shared/budget.ts';
import { settleWithin } from '../../shared/timeout.ts';
import { messageOf } from '../../shared/validation.ts';
import { closeChannelQuietly, killQuietly } from './server-launcher.ts';
import type { ServerState } from './server-slot.ts';
import { ServerSwitchError, withStderrTail } from './switch-failure.ts';
import { VersionSwitchPhases } from './version-switch.phases.ts';
import type { SwitchOperation } from './version-switch.types.ts';

export class VersionSwitchRecovery extends VersionSwitchPhases {
  /** Waits for a lost process's exit to finalize its stderr tail before settlement. */
  protected async completeSwitch(op: SwitchOperation): Promise<void> {
    await this.awaitLostExit(op);
    this.finishSwitch(op);
  }

  /**
   * Gives a replacement that died on its own a bounded moment to report its
   * exit: a spawn's `stderrTail()` is final only once `exited` has resolved.
   *
   * The channel can close before the exit is recorded, and the loss is what
   * wakes the switch: without this the tail is read one turn too early and is
   * empty exactly when the diagnostic matters. `exited` can already be true
   * because the channel-close path sets it synchronously, while the promise
   * still has the stderr pipe to drain; awaiting an already settled promise is
   * immediate, so no case pays for the wait twice. Only the self-death case
   * waits — a timed-out barrier leaves a process that is still alive, and a
   * switch must not sit on its rejection for that.
   */
  private async awaitLostExit(op: SwitchOperation): Promise<void> {
    const staged = op.staged;
    if (staged === undefined || op.stagedLost === undefined) {
      return;
    }
    await settleWithin(staged.exitPromise, SWITCH_STDERR_GRACE_MS);
  }

  /**
   * Ends a switch: abandons anything staged, settles the caller, then picks the
   * recovery path. Failure before the old process stopped serving leaves it
   * serving; failure after that (or after it was lost) has no live Server, so it
   * restarts the previous version through the crash path. An abort from
   * `close()` does neither: `doClose` owns the cleanup from there.
   */
  private finishSwitch(op: SwitchOperation): void {
    const staged = op.staged;
    let abandoned: ServerState | undefined;
    if (staged !== undefined && !op.promoted) {
      // Never promoted: no storage the Portal owns, so abandoning it cannot
      // leave a writer behind — unless `activate` already went out, in which
      // case the process may have opened storage and its exit must be awaited
      // before any restart.
      abandoned = staged;
      this.abandonStaged(staged);
      op.staged = undefined;
      if (op.activated) {
        this.recordPendingExit(op, staged);
      }
    }
    this.deps.slot.releaseSwitch(op);
    if (op.promoted) {
      if (op.promotedLost) {
        // Promotion succeeded, but the process died before the switch could
        // report it. `onServerLost` already owns the recovery (crash path:
        // restart with the promoted spawn), so no rollback runs here — the
        // switch only refuses to call this a success.
        op.reject(
          this.switchFailure(
            op,
            op.abortError ??
              op.stagedLost ??
              op.failure ??
              new Error('the promoted replacement server was lost'),
            abandoned,
          ),
        );
      } else {
        op.resolve();
      }
      op.markComplete();
      return;
    }
    op.reject(
      this.switchFailure(
        op,
        op.abortError ??
          op.failure ??
          new Error('ipc executor switch ended unexpectedly'),
        abandoned,
      ),
    );
    if (op.previous !== undefined && !op.previousGone) {
      // The previous Server can still serve; it is still the current one, so it
      // must be restartable again if it later crashes.
      op.previous.retiring = false;
    }
    if (op.closeAborted) {
      // `doClose` owns the rest: it shuts down whatever Server is left and
      // confirms the exit of an abandoned replacement that received `activate`
      // before returning. The previous Server is `shutdownServer`'s job, so it
      // is not listed here even when its exit was not observed.
      if (abandoned !== undefined && op.activated) {
        this.recordAbandoned(abandoned);
      }
      op.markComplete();
      return;
    }
    const reason = op.failure === undefined ? 'unknown' : messageOf(op.failure);
    if (op.previousGone || op.previousLost) {
      // The same count `switchFailure` reports: only an unconfirmed exit blocks
      // the rollback restart, so an exited process is neither counted nor
      // re-tracked.
      const pendingExits = op.exitsPending.filter((server) => !server.exited);
      this.deps.logger.warn(
        {
          reason,
          phase: op.phase,
          pendingExits: pendingExits.length,
        },
        op.previousLost
          ? 'server switch failed because the previous server was lost; restarting the previous version'
          : 'server switch failed after the previous server retired; restarting the previous version',
      );
      this.rollbackToPrevious(pendingExits);
    } else {
      this.deps.logger.warn(
        {
          reason,
          phase: op.phase,
          pid: this.deps.slot.server?.pid,
        },
        'server switch failed; the previous server keeps serving',
      );
      if (!this.deps.slot.isTerminal) {
        this.deps.slot.resumeServing();
        this.deps.pump();
      }
    }
    op.markComplete();
  }

  /**
   * Wraps a switch failure with what it leaves behind, so a caller can tell a
   * safe retry from a rollback already in flight without reading the message.
   *
   * The facts are read from `op` at the moment the switch settles; the recovery
   * branch below acts on the same state, so the two cannot disagree about
   * whether the previous Server is still serving.
   */
  private switchFailure(
    op: SwitchOperation,
    cause: Error,
    abandoned: ServerState | undefined,
  ): ServerSwitchError {
    const previousServing = !(op.previousGone || op.previousLost);
    const failed = abandoned ?? op.staged;
    // A custom spawn's accessor may hand out an array it keeps changing.
    const live = failed?.stderrTail?.();
    const tail = live === undefined ? undefined : Object.freeze([...live]);
    return new ServerSwitchError(withStderrTail(cause.message, tail), {
      stage: op.phase,
      // A close-aborted switch leaves the previous Server as the current one,
      // but the executor is shutting down: reporting it as serving would tell a
      // caller to retry into a closed executor.
      previousServing: !op.closeAborted && previousServing,
      rolledBack: !op.closeAborted && !op.promoted && !previousServing,
      promoted: op.promoted,
      closeAborted: op.closeAborted,
      // Only a process whose exit is still unconfirmed blocks a restart; one
      // that was recorded earlier and has since exited does not.
      pendingExits: op.exitsPending.filter((server) => !server.exited).length,
      ...(tail === undefined ? {} : { stderrTail: tail }),
    });
  }

  /**
   * Hands a process to `close()`, which confirms its exit before returning. A
   * replacement that received `activate` may hold storage, and a process a
   * rollback waits on has the same problem: that wait is a floating promise
   * `close()` cannot join.
   */
  protected recordAbandoned(server: ServerState): void {
    this.deps.slot.track(server);
  }

  /**
   * Remembers a process whose exit this switch has not observed. It may still
   * hold storage, so the rollback restart must wait for it, exactly like the
   * crash path waits for the process it just killed.
   */
  protected recordPendingExit(op: SwitchOperation, server: ServerState): void {
    if (!server.exited && !op.exitsPending.includes(server)) {
      op.exitsPending.push(server);
    }
  }

  /** Closes and kills a staged process the switch no longer needs. */
  private abandonStaged(server: ServerState): void {
    if (server.closed) {
      return;
    }
    server.closed = true;
    server.closedSignal.resolve();
    if (!server.exited) {
      killQuietly(server, this.deps.logger);
    }
    closeChannelQuietly(server, 'switch abandoned', this.deps.logger);
  }

  /**
   * Restarts the previous version after the old process was already retired or
   * lost. Reuses the crash path (`starting` → `launch`/`scheduleRestart`) so the
   * buffered requests are not left without a Server.
   *
   * `pendingExits` are processes this switch killed or abandoned without
   * observing their exit: the previous one when it vanished mid-switch, and the
   * replacement if it already received `activate`. The restart is deferred
   * until each is confirmed gone, mirroring the crash path, so no two processes
   * write to the same storage.
   */
  private rollbackToPrevious(pendingExits: readonly ServerState[]): void {
    if (this.deps.slot.isTerminal) {
      return;
    }
    for (const server of pendingExits) {
      this.recordAbandoned(server);
    }
    this.deps.recoverAfterExits();
  }
}

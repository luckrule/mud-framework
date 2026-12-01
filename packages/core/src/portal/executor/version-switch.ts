import type { SpawnedServer } from '../../ipc/spawn-port.ts';
import { settleWithin } from '../../shared/timeout.ts';
import { toError } from '../../shared/validation.ts';
import { closeChannelQuietly, killQuietly } from './server-launcher.ts';
import type { ServerState } from './server-slot.ts';
import { VersionSwitchRecovery } from './version-switch.recovery.ts';
import { newBarrier } from './version-switch.types.ts';
import type { SwitchOperation } from './version-switch.types.ts';

export type {
  SwitchBarrier,
  SwitchDeps,
  SwitchOperation,
} from './version-switch.types.ts';

/**
 * Coordinates a switch from entry through stage, retire, activate and recovery.
 * The phase and recovery details live in focused modules; this facade retains
 * the executor-facing lifecycle and server-loss decisions.
 */
export class VersionSwitch extends VersionSwitchRecovery {
  /**
   * Replaces the Server process with one built from `spawn` without dropping
   * the recovery barrier.
   *
   * The order is the whole point and cannot be rearranged: spawn and wait for
   * `prepared` (no storage is opened yet), retire the current process and wait
   * for it to exit, and only then send `activate` and wait for `ready`. A
   * prepared Server is not a writer, so it may exist beside the old one; an
   * activated one is, so `activate` must never be sent while the old process
   * could still hold storage. Requests keep arriving during the switch and stay
   * in the unacknowledged buffer — they are delivered to the new
   * generation once it is ready, not failed.
   *
   * Failure before the old process is retired leaves it serving and rejects the
   * switch. Failure after that point has no live Server left, so it falls back
   * to the crash-restart path with the previous spawn and rejects as well.
   */
  switchTo(options: { spawn: () => SpawnedServer }): Promise<void> {
    const slot = this.deps.slot;
    if (slot.switching !== undefined) {
      return Promise.reject(
        new Error('an ipc executor switch is already in progress'),
      );
    }
    if (slot.status !== 'ready') {
      return Promise.reject(
        new Error(`ipc executor cannot switch while ${slot.status}`),
      );
    }
    try {
      slot.assertNoOtherLiveServer(slot.server);
    } catch (error) {
      return Promise.reject(toError(error));
    }
    const deferred = Promise.withResolvers<void>();
    const completion = Promise.withResolvers<void>();
    const abortSignal = Promise.withResolvers<void>();
    const op: SwitchOperation = {
      spawn: options.spawn,
      resolve: deferred.resolve,
      reject: deferred.reject,
      completion: completion.promise,
      markComplete: completion.resolve,
      abortSignal: abortSignal.promise,
      abort: (error, byClose) => {
        if (op.abortError !== undefined) {
          return;
        }
        op.abortError = error;
        op.closeAborted = byClose;
        abortSignal.resolve();
      },
      abortError: undefined,
      closeAborted: false,
      phase: 'preparing',
      staged: undefined,
      previous: slot.server,
      previousGone: false,
      previousLost: false,
      exitsPending: [],
      promoted: false,
      promotedLost: false,
      activated: false,
      stagedLost: undefined,
      prepared: newBarrier(),
      ready: newBarrier(),
      failure: undefined,
    };
    slot.beginSwitch(op);
    this.deps.logger.info({}, 'server switch started');
    void this.runSwitch(op);
    return deferred.promise;
  }

  /**
   * Reports a process loss to the switch. Returns true when the switch owns the
   * loss and the caller must stop; false when the loss is an ordinary crash of
   * the current Server, which the crash path handles.
   *
   * The order of the branches is load-bearing: a staged process that was never
   * promoted is not a crash, a promoted one is, and the previous process's
   * death is expected during its own retirement.
   */
  onServerLost(server: ServerState, reason: string): boolean {
    const op = this.deps.slot.switching;
    if (op?.staged === server && !op.promoted) {
      // A barrier wait reacts to `closedSignal`; retirement and activation
      // check this record before they start.
      op.stagedLost ??= new Error(`replacement server lost: ${reason}`);
      if (!server.exited) {
        killQuietly(server, this.deps.logger);
      }
      return true;
    }
    if (op?.staged === server) {
      // Promoted, but the switch has not settled yet: this is an ordinary crash
      // of the current Server, handled by the crash path below (clear the
      // current Server, wait for the exit, schedule the restart). The switch
      // must not report success for a process that is already gone.
      op.promotedLost = true;
      op.stagedLost ??= new Error(
        `replacement server lost after promotion: ${reason}`,
      );
      op.failure ??= op.stagedLost;
      return false;
    }
    if (op?.previous === server) {
      // The old process died during its own retirement. That is the expected
      // exit, not a crash: do not restart beside it or log a crash. It is not
      // "lost" either — the switch asked it to stop.
      if (server.retiring || op.previousGone) {
        op.previousGone = true;
        if (!server.exited) {
          killQuietly(server, this.deps.logger);
          this.recordPendingExit(op, server);
        }
        return true;
      }
      // It crashed before the switch retired it. The switch has no previous
      // Server to fall back to, so it fails and the crash path restarts.
      op.previousLost = true;
      op.previousGone = true;
      this.deps.slot.clearIfCurrent(server);
      this.deps.resolveClosed(server);
      if (!server.exited) {
        killQuietly(server, this.deps.logger);
        this.recordPendingExit(op, server);
      }
      op.abort(
        new Error(`previous server lost during the switch: ${reason}`),
        false,
      );
      return true;
    }
    return false;
  }

  /**
   * Interrupts a `switchTo` in flight and waits (bounded) for it to release its
   * staged process. `close()` owns the old Server from here, so the switch only
   * abandons what it spawned and never restarts or promotes anything.
   */
  async abortSwitchForClose(): Promise<void> {
    const op = this.deps.slot.switching;
    if (op === undefined) {
      return;
    }
    op.abort(new Error('ipc executor is closing: server switch aborted'), true);
    const done = await settleWithin(op.completion, this.deps.shutdownTimeoutMs);
    if (done.status === 'timeout') {
      // The switch's own awaits are bounded by `startTimeoutMs`; a completion
      // that outlives the shutdown budget means a process it staged is still
      // around. Kill it directly so `close()` does not leave an orphan, and
      // hand it to `doClose` when it may hold storage.
      const staged = op.staged;
      if (staged !== undefined && !staged.closed) {
        staged.closed = true;
        staged.closedSignal.resolve();
        if (!staged.exited) {
          killQuietly(staged, this.deps.logger);
        }
        closeChannelQuietly(
          staged,
          'switch aborted by close',
          this.deps.logger,
        );
        if (op.activated) {
          // The switch's abort path only kills; `close()` must confirm this
          // exit itself before it returns.
          this.recordAbandoned(staged);
        }
      }
      this.deps.logger.warn(
        { timeoutMs: this.deps.shutdownTimeoutMs },
        'server switch did not finish before the shutdown timeout',
      );
    }
  }

  /** The switch sequence; always settles `op` and releases the slot's switch. */
  private async runSwitch(op: SwitchOperation): Promise<void> {
    try {
      if (!(await this.stageReplacement(op))) {
        return;
      }
      if (!(await this.retirePrevious(op))) {
        return;
      }
      await this.activateReplacement(op);
    } catch (error) {
      op.failure ??= toError(error);
    } finally {
      await this.completeSwitch(op);
    }
  }
}

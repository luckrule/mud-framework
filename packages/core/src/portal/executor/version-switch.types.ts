import type { SpawnedServer } from '../../ipc/spawn-port.ts';
import type { Logger } from '../../logging/types.ts';
import type { ServerSlot, ServerState } from './server-slot.ts';
import type { SwitchFailureStage } from './switch-failure.ts';

/** A bounded wait for `prepared` or `ready` from the staged process. */
export interface SwitchBarrier {
  readonly promise: Promise<void>;
  resolve: () => void;
  seen: boolean;
}

/**
 * One `switchTo` in flight. It owns the staged process and the previous one,
 * the barriers it waits for, and the abort signal `close()` uses to interrupt
 * the sequence at any await.
 */
export interface SwitchOperation {
  readonly spawn: () => SpawnedServer;
  resolve: () => void;
  reject: (error: Error) => void;
  /** Resolves once the switch and its cleanup are done, whatever the outcome. */
  readonly completion: Promise<void>;
  readonly markComplete: () => void;
  /** Resolves (never rejects) when the switch is interrupted, so a race cannot leak. */
  readonly abortSignal: Promise<void>;
  /**
   * Interrupts an in-flight switch. `byClose` marks the case where `close()`
   * owns the cleanup: the switch then only abandons what it staged.
   */
  abort: (error: Error, byClose: boolean) => void;
  abortError: Error | undefined;
  /** True when `close()` interrupted the switch and owns the cleanup. */
  closeAborted: boolean;
  phase: SwitchFailureStage;
  /** The process being promoted; not the current Server until `ready`. */
  staged: ServerState | undefined;
  /** The Server being replaced; only retired after its exit is confirmed. */
  previous: ServerState | undefined;
  /** True once the previous process can no longer serve. */
  previousGone: boolean;
  /** True when the previous process died on its own before it was retired. */
  previousLost: boolean;
  /**
   * Processes this switch killed or abandoned without observing their exit.
   * They may still hold storage, so no restart may begin until each is
   * confirmed gone — the same gate the crash path applies.
   */
  exitsPending: ServerState[];
  /** True once the replacement was promoted to the current Server. */
  promoted: boolean;
  /** True when the promoted replacement was lost before the switch settled. */
  promotedLost: boolean;
  /** True once `activate` was sent, so the staged process may hold storage. */
  activated: boolean;
  stagedLost: Error | undefined;
  readonly prepared: SwitchBarrier;
  readonly ready: SwitchBarrier;
  /** Why the switch is failing; read by `runSwitch` to pick the failure path. */
  failure: Error | undefined;
}

/**
 * The switch's dependencies: the operations it actually calls. `IpcExecutor`
 * supplies a private adapter over its supervisor, so the switch never holds the
 * executor and none of these operations are part of its public surface.
 *
 * The switch never writes `status` or `server` directly; it only asks the slot
 * for a semantic transition, so a state write cannot skip the meaning attached
 * to it.
 */
export interface SwitchDeps {
  readonly logger: Logger;
  readonly slot: ServerSlot<SwitchOperation>;
  readonly startTimeoutMs: number;
  readonly shutdownTimeoutMs: number;
  /**
   * A successful switch changes what a crash restarts; a rollback never calls
   * this.
   */
  adoptSpawn(spawn: () => SpawnedServer): void;
  /** Installs the owner's message and loss handlers on a freshly built process. */
  attach(server: ServerState): void;
  /** Delivers the buffered requests to the current generation. */
  pump(): void;
  /** Wakes the `closed` wait a `close()` may be parked on, for that Server only. */
  resolveClosed(server: ServerState): void;
  clearRestartTimer(): void;
  startStableTimer(): void;
  adoptCeiling(declaredMaxDurationMs: number): void;
  /** Shares the crash path's bounded exit wait and late-exit recovery gate. */
  recoverAfterExits(): void;
}

/** A one-shot, never-rejecting barrier for one handshake step. */
export function newBarrier(): SwitchBarrier {
  const deferred = Promise.withResolvers<void>();
  return {
    promise: deferred.promise,
    resolve: deferred.resolve,
    seen: false,
  };
}

import type { IpcChannel } from './channel.ts';

/** A snapshot of the best-effort Portal stderr mirror's health. */
export interface StderrMirrorStatus {
  readonly state: 'active' | 'closing' | 'closed' | 'failed';
  readonly droppedChunks: number;
  readonly droppedBytes: number;
  readonly failure?: string;
}

/**
 * How a Server process ended. `observed` is false when the exit could not be
 * determined (a failed waitpid): `code` and `signal` are then `null` because
 * nothing was seen, not because the process exited without them. Callers must
 * treat an unobserved exit as "the process may still be alive".
 */
export interface ServerExitStatus {
  readonly code: number | null;
  readonly signal: string | null;
  readonly observed: boolean;
}

/**
 * One Server process plus the channel that talks to it. A channel close does
 * not mean the process is gone: only `exited` resolving with `observed: true`
 * releases the writer barrier, and the two race, so a ServerState is the
 * identity used to make crash handling happen at most once per process.
 *
 * This is the port the executor depends on, not an implementation detail of it:
 * a spawn can come from `Bun.spawn`, `child_process`, a container or a remote
 * link, so the contract lives beside the channel it carries rather than inside
 * the consumer that happens to use it first.
 */
export interface SpawnedServer {
  channel: IpcChannel;
  /**
   * Resolves once the child process is gone, or once that cannot be observed.
   * A spawn that captures stderr resolves it only once its tail is final.
   */
  exited: Promise<ServerExitStatus>;
  /**
   * The exit recorded so far, readable synchronously. `undefined` means "no
   * exit has been recorded yet", not "this spawn cannot report one".
   *
   * When the exit closes the channel, `onClose` runs before `exited` resolves:
   * without a synchronous read the crash line reports `exitCode: null` and the
   * real code survives only inside the free-text reason. Required because every
   * spawn can answer it — the caller has no asynchronous fallback for the
   * channel-close path.
   */
  lastExit(): ServerExitStatus | undefined;
  /**
   * The captured stderr tail, and its only channel; absent when the spawn does
   * not capture. Every call returns a frozen snapshot of the lines so far. Once
   * `exited` has resolved it returns the final tail, drained from the pipe,
   * which no longer changes. A startup failure's real cause (a syntax error, a
   * missing module) otherwise exists only on the Portal's console.
   */
  stderrTail?: () => readonly string[];
  /** A frozen snapshot of Portal stderr mirror health and dropped output. */
  stderrMirrorStatus?: () => StderrMirrorStatus;
  /** Forcible termination, used when graceful shutdown stalls. */
  kill(): void;
}

import type { IpcChannel } from '../ipc/channel.ts';
import type { Logger } from '../logging/types.ts';
import type { StorageBackend } from '../storage/types.ts';
import type { DispatcherOptions } from './dispatcher.ts';
import type { Extension, StartupContext } from './extension.ts';

/** The production contract for `runServerProcess`; exported from the package. */
export interface ServerProcessOptions {
  /** Builds the storage backend. Called once per process start. */
  createBackend: (
    context: StartupContext,
  ) => Promise<StorageBackend> | StorageBackend;
  /**
   * Extensions in registration order. Each is checked against the backend
   * before its `register` runs.
   */
  extensions: readonly Extension[];
  /** Framework-side request ceiling; effective = min(this, backend max). */
  timeoutMs: number;
  /**
   * How many events one request may buffer. `ctx.emit` and
   * `ctx.emitToSession` share the budget, which resets for each request.
   * Defaults to 1024. Must be a safe integer of at least 1; an invalid value
   * refuses startup. The overflow is an ordinary handler error: caught, the
   * request can still succeed; uncaught, it fails with `INTERNAL_ERROR`.
   */
  maxEventsPerRequest?: number;
  /**
   * Optional access policy for every registered handler. Forwarded
   * unchanged to the dispatcher this process creates; returning false refuses
   * a request with `FORBIDDEN` before its transaction opens.
   */
  authorize?: DispatcherOptions['authorize'];
  logger?: Logger;
  /**
   * The IPC channel; defaults to the real process channel.
   *
   * At most one `runServerProcess` per OS process may use the real channel:
   * `createProcessChannel` is a process-level singleton and a second one throws.
   * Two Servers in one process would receive each other's requests and both
   * write to storage.
   */
  channel?: IpcChannel;
}

/**
 * Test-only overrides. Kept out of the package index on purpose: a deployment
 * has no reason to set them, and the production contract above should not grow
 * knobs whose only job is to make time observable in a test. The harnesses call
 * `runServerProcessWithTestOptions`, which is internal to this package.
 */
export interface ServerProcessTestOptions extends ServerProcessOptions {
  /** Decorates the real IPC boundary for process-level fault injection. */
  wrapChannel?: (channel: IpcChannel) => IpcChannel;
  /**
   * Overrides `ABORT_TIMEOUT_MS`, the one deadline an abort or a failed
   * start's cleanup shares across its steps. Exists for tests, which would
   * otherwise have to wait the real 5s.
   */
  abortTimeoutMs?: number;
  /**
   * Overrides the parent-liveness poll interval. 0 disables the poll, which is
   * what a test harness with an in-memory channel needs: there is no real
   * parent to watch, and a background timer would outlive the test.
   */
  parentCheckIntervalMs?: number;
  /**
   * Reads the current parent pid. Defaults to `process.ppid`; injectable so a
   * test can simulate a reparented process, which cannot be done for real from
   * inside the test process.
   */
  readParentPid?: () => number;
}

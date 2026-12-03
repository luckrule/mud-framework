import { existsSync, readFileSync, watch } from 'node:fs';
import { basename, dirname, join } from 'node:path';

import {
  isProcessAlive,
  isRecord,
  nextMessage,
  openClient,
  parseFrame,
  parseJsonLine,
  withDeadline,
} from 'mud-framework-test-support';

import { WsTransport } from '../../../packages/connector-ws/src/index.ts';
import {
  ConnectionLayer,
  createJsonLogger,
  IpcExecutor,
  spawnBunServer,
} from '../../../packages/core/src/index.ts';
import type {
  ExecutorRequest,
  Logger,
  SpawnedServer,
} from '../../../packages/core/src/index.ts';
import {
  DEFAULT_STOP_TIMEOUT_MS,
  EXECUTOR_CLOSE_SLACK_MS,
} from '../../../packages/core/src/portal/connection-layer-options.ts';
import {
  closeBudget,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  EXIT_WAIT_TIMEOUT_MS,
} from '../../../packages/core/src/shared/budget.ts';

import { waitForProcessExits } from './process-exit.ts';

/**
 * Exercises spawn, handshake, exit and restart using a real Server child rather
 * than an in-memory channel pair. The Server entry is `fixtures/server-entry.ts`;
 * its behaviour is selected by argv.
 */
const FIXTURE = join(import.meta.dir, '..', 'fixtures', 'server-entry.ts');

export type Behavior =
  | 'echo'
  | 'crash'
  | 'crash-once'
  | 'boot-fail'
  | 'extension-trial'
  | 'required-extension-fail';

export interface LogCapture {
  readonly logger: Logger;
  readonly lines: Record<string, unknown>[];
  readonly nextLine: () => Promise<void>;
}

export interface Portal {
  readonly databasePath: string;
  readonly servers: readonly SpawnedServer[];
  readonly executor: IpcExecutor;
  readonly transport: WsTransport;
  readonly layer: ConnectionLayer;
  readonly logs: LogCapture;
  /** How many times the executor called `spawn`, so a restart loop is visible. */
  spawns: () => number;
}

function capturingLogger(): LogCapture {
  const lines: Record<string, unknown>[] = [];
  let changed = Promise.withResolvers<void>();
  const logger = createJsonLogger({
    level: 'debug',
    sink: (line) => {
      const parsed: unknown = JSON.parse(line);
      if (isRecord(parsed)) {
        lines.push(parsed);
        const previous = changed;
        changed = Promise.withResolvers<void>();
        previous.resolve();
      }
    },
  });
  return { logger, lines, nextLine: () => changed.promise };
}

export function createPortal(options: {
  databasePath: string;
  behavior: Behavior;
  timeoutMs?: number;
  startTimeoutMs?: number;
  restartBackoffMs?: number;
  shutdownTimeoutMs?: number;
  maxPending?: number;
  /** Forward the captured logger to the transport as well. */
  logTransport?: boolean;
}): Portal {
  const logs = capturingLogger();
  const spawn = spawnFor(options.databasePath, options.behavior);
  const spawnCounter = { count: 0 };
  const servers: SpawnedServer[] = [];
  const executor = new IpcExecutor({
    spawn: () => {
      spawnCounter.count += 1;
      const server = spawn();
      servers.push(server);
      return server;
    },
    timeoutMs: options.timeoutMs ?? 2000,
    startTimeoutMs: options.startTimeoutMs,
    restartBackoffMs: options.restartBackoffMs,
    shutdownTimeoutMs: options.shutdownTimeoutMs,
    maxPending: options.maxPending,
    logger: logs.logger,
  });
  const transport = new WsTransport({
    port: 0,
    ...(options.logTransport === true ? { logger: logs.logger } : {}),
  });
  const layer = new ConnectionLayer({
    transport,
    executor,
    logger: logs.logger,
  });
  return {
    databasePath: options.databasePath,
    servers,
    executor,
    transport,
    layer,
    logs,
    spawns: () => spawnCounter.count,
  };
}

/** Fixture argv: behavior, database path, and the optional `ready` hold. */
export function serverCommand(
  databasePath: string,
  behavior: Behavior = 'echo',
  startDelayMs = 0,
): string[] {
  // `process.execPath` is the running Bun binary; the child must be Bun because
  // the IPC serialization is Bun-only (docs/INTEGRATION.md).
  return [
    process.execPath,
    'run',
    FIXTURE,
    behavior,
    databasePath,
    String(startDelayMs),
  ];
}

/** Options that change how one spawn is observed, not what it runs. */
export interface SpawnObservationOptions {
  readonly stderrTailLines?: number;
  readonly logger?: Logger;
}

/**
 * A spawn entry for an arbitrary command. Used where the failure under test is
 * the spawn itself (a missing binary) or the process is a hand-written stub.
 */
export function spawnWithCommand(
  command: readonly string[],
  options: SpawnObservationOptions = {},
): () => SpawnedServer {
  return () => spawnBunServer({ command: [...command], ...options });
}

/** A spawn entry the executor can use, including as a `switchTo` replacement. */
export function spawnFor(
  databasePath: string,
  behavior: Behavior = 'echo',
  startDelayMs = 0,
  options: SpawnObservationOptions = {},
): () => SpawnedServer {
  return spawnWithCommand(
    serverCommand(databasePath, behavior, startDelayMs),
    options,
  );
}

/**
 * A spawn entry that runs `code` as `bun -e`, with no file on disk. The child
 * must be Bun for the same reason as `serverCommand`. Under `ipc: true` the
 * stub can use `process.send`/`process.on('message')`, and `process.argv[1]`
 * is the first entry of `args`.
 */
export function spawnInline(
  code: string,
  options: SpawnObservationOptions & { args?: readonly string[] } = {},
): () => SpawnedServer {
  const { args = [], ...observation } = options;
  return spawnWithCommand([process.execPath, '-e', code, ...args], observation);
}

/** Holds the real child's handshake before the previous Server can be retired. */
export function holdHello(spawn: () => SpawnedServer): {
  spawn: () => SpawnedServer;
  hello: Promise<() => void>;
} {
  const hello = Promise.withResolvers<() => void>();
  return {
    spawn: () => {
      const server = spawn();
      const send = server.channel.send.bind(server.channel);
      server.channel.send = (message) => {
        if (message.type === 'hello') {
          server.channel.send = send;
          hello.resolve(() => send(message));
          return;
        }
        send(message);
      };
      return server;
    },
    hello: hello.promise,
  };
}

/** Observes the public execute boundary without replacing its implementation. */
export function observeNextRequest(
  executor: IpcExecutor,
  clientRequestId: string,
): Promise<ExecutorRequest> {
  const observed = Promise.withResolvers<ExecutorRequest>();
  const execute = executor.execute.bind(executor);
  executor.execute = (request) => {
    const result = execute(request);
    if (request.clientRequestId === clientRequestId) {
      executor.execute = execute;
      observed.resolve(request);
    }
    return result;
  };
  return observed.promise;
}

export function probeExecutions(
  databasePath: string,
): Record<string, unknown>[] {
  const path = `${databasePath}.executions`;
  return existsSync(path)
    ? readFileSync(path, 'utf8')
        .split('\n')
        .filter((line) => line.length > 0)
        .map((line) => parseJsonLine(line, 'probe execution'))
    : [];
}

export const REPLY_TIMEOUT_MS = 5000;
/**
 * Covers work and timer lateness outside the counted waits; in a `--parallel`
 * run a test overran its expired wait by under 100ms.
 */
const REAL_PROCESS_TEST_MARGIN_MS = 5000;

interface StopDeadlineOptions {
  stopTimeoutMs?: number;
  exitTimeoutMs?: number;
}

/**
 * The single source of `stopQuietly`'s deadlines, shared with its budget. The
 * layer-stop default sums the layer's own shutdown waits: drain, executor close
 * and transport stop.
 */
function stopDeadlines(
  closeBudgetMs: number,
  options: StopDeadlineOptions,
): Required<StopDeadlineOptions> {
  return {
    stopTimeoutMs:
      options.stopTimeoutMs ??
      2 * DEFAULT_STOP_TIMEOUT_MS +
        Math.max(
          DEFAULT_STOP_TIMEOUT_MS,
          closeBudgetMs + EXECUTOR_CLOSE_SLACK_MS,
        ),
    exitTimeoutMs: options.exitTimeoutMs ?? EXIT_WAIT_TIMEOUT_MS,
  };
}

/**
 * Worst case of one `stopQuietly` call with these options on a Portal created
 * with `shutdownTimeoutMs`. Repeating the call on the same stop adds nothing.
 */
export function stopQuietlyBudgetMs(
  options: StopDeadlineOptions & { shutdownTimeoutMs?: number } = {},
): number {
  const { stopTimeoutMs, exitTimeoutMs } = stopDeadlines(
    closeBudget(options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS),
    options,
  );
  return stopTimeoutMs + exitTimeoutMs;
}

/**
 * A runner timeout that outlasts every bounded wait in a test plus one
 * cleanup, so a wait that expires still reaches cleanup and reports its own
 * error. `waitsMs` lists each wait the body can spend, a stop included; a body
 * `stopQuietly` that the cleanup repeats is already the cleanup.
 */
export function realProcessTestTimeout(budget: {
  waitsMs: readonly number[];
  cleanupMs: number;
}): number {
  return (
    budget.waitsMs.reduce((total, waitMs) => total + waitMs, 0) +
    budget.cleanupMs +
    REAL_PROCESS_TEST_MARGIN_MS
  );
}

/** One request on an already-open socket, which survives a Server restart. */
export async function callOnSocket(
  socket: WebSocket,
  request: { id: string; method: string; payload?: unknown },
  timeoutMs = REPLY_TIMEOUT_MS,
): Promise<Record<string, unknown>> {
  const controller = new AbortController();
  const reply = nextMessage(socket, { signal: controller.signal });
  try {
    socket.send(JSON.stringify(request));
    const raw = await withDeadline(reply, timeoutMs, `reply to ${request.id}`);
    return parseFrame(raw);
  } finally {
    controller.abort();
    await reply.catch(() => undefined);
  }
}

/**
 * One request over a fresh socket, so each call also crosses a new connection.
 * The handshake and the reply share one `timeoutMs` deadline.
 */
export async function call(
  url: string,
  request: { id: string; method: string; payload?: unknown },
  timeoutMs = REPLY_TIMEOUT_MS,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  const socket = await openClient(url, { timeoutMs });
  try {
    return await callOnSocket(
      socket,
      request,
      Math.max(0, deadline - Date.now()),
    );
  } finally {
    socket.close();
  }
}

/** One line per `store-once` handler execution, written by the fixture. */
export function attemptLog(databasePath: string): string[] {
  return readFileSync(`${databasePath}.attempts`, 'utf8')
    .split('\n')
    .filter((line) => line.length > 0);
}

export const STARTUP_FAILURE_WAIT_MS = 2000;

/**
 * The fixture writes the startup failure reason next to the database because
 * its stderr is inherited and therefore unreadable here. `start()` rejects on
 * its own deadline, which can fire while the last child is still exiting, so
 * poll briefly instead of assuming the file is already there.
 */
export async function waitForFile(
  path: string,
  timeoutMs: number,
  description: string,
  matches: (contents: string) => boolean = () => true,
): Promise<string> {
  const current = (): string | undefined => {
    if (!existsSync(path)) {
      return undefined;
    }
    const contents = readFileSync(path, 'utf8');
    return matches(contents) ? contents : undefined;
  };
  const found = current();
  if (found !== undefined) {
    return found;
  }
  const written = Promise.withResolvers<void>();
  const watcher = watch(
    dirname(path),
    { persistent: false },
    (_event, name) => {
      if (
        (name === null || name === basename(path)) &&
        current() !== undefined
      ) {
        written.resolve();
      }
    },
  );
  watcher.on('error', written.reject);
  try {
    const raced = current();
    if (raced === undefined) {
      await withDeadline(written.promise, timeoutMs, description);
    }
  } finally {
    watcher.close();
  }
  const contents = current();
  if (contents === undefined) {
    throw new Error(`${description} but the file did not match`);
  }
  return contents;
}

export async function startupFailure(databasePath: string): Promise<string> {
  const path = `${databasePath}.startup-error`;
  return waitForFile(
    path,
    STARTUP_FAILURE_WAIT_MS,
    `no startup failure reason was written to ${path}`,
  );
}

export function urlOf(portal: Portal): string {
  const port = portal.transport.port;
  if (port === undefined) {
    throw new Error('expected the transport to bind a port');
  }
  return `ws://127.0.0.1:${port}/`;
}

/**
 * Every Server pid the Portal reported as ready, in order: the initial one and
 * any replacement a switch activated.
 */
export function serverPids(logs: LogCapture): number[] {
  const pids: number[] = [];
  for (const line of logs.lines) {
    const pid = line.pid;
    if (
      (line.msg === 'server ready' ||
        line.msg === 'replacement server ready') &&
      typeof pid === 'number'
    ) {
      pids.push(pid);
    }
  }
  return pids;
}

export async function waitForLog(
  logs: LogCapture,
  predicate: () => boolean,
  timeoutMs: number,
  description: string,
): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    if (predicate()) {
      return;
    }
    const remainingMs = deadline - performance.now();
    if (remainingMs <= 0) {
      throw new Error(`${description} within ${timeoutMs}ms`);
    }
    await withDeadline(logs.nextLine(), remainingMs, description);
  }
}

export function replayCounts(logs: LogCapture): number[] {
  const counts: number[] = [];
  for (const line of logs.lines) {
    const replayCount = line.replayCount;
    if (line.msg === 'request replayed' && typeof replayCount === 'number') {
      counts.push(replayCount);
    }
  }
  return counts;
}

/**
 * Every numeric `pid` any log line named, deduplicated. Wider than
 * `serverPids`: a process the Portal never reported as ready still appears in a
 * `previous server retired` or a timeout line, and a cleanup must kill it too.
 */
export function pidsInLogs(logs: LogCapture): number[] {
  const pids = new Set<number>();
  for (const line of logs.lines) {
    if (typeof line.pid === 'number') {
      pids.add(line.pid);
    }
  }
  return [...pids];
}

/** Forcible cleanup for processes no Portal reported as ready (stubs). */
export function killPids(pids: Iterable<number>): void {
  for (const pid of pids) {
    try {
      process.kill(pid, 'SIGKILL');
    } catch (error) {
      if (!(isRecord(error) && error.code === 'ESRCH')) {
        // Anything but "already gone" is a real problem with the audit itself.
        throw error;
      }
    }
  }
}

/**
 * Keyed by the promise `ConnectionLayer.stop()` returns on every call, so a
 * repeated cleanup of one stop reuses its outcome instead of a second deadline
 * and a test budget counts that stop once.
 */
const stopOutcomes = new WeakMap<Promise<void>, Promise<unknown[]>>();

async function confirmStopped(
  portal: Portal,
  stopping: Promise<void>,
  options: StopDeadlineOptions & { extraPids?: Iterable<number> },
): Promise<unknown[]> {
  const problems: unknown[] = [];
  const { stopTimeoutMs, exitTimeoutMs } = stopDeadlines(
    portal.executor.closeBudgetMs,
    options,
  );
  try {
    await withDeadline(stopping, stopTimeoutMs, 'layer stop');
  } catch (error) {
    problems.push(error);
  }
  const pids = [
    ...new Set([...pidsInLogs(portal.logs), ...(options.extraPids ?? [])]),
  ];
  try {
    killPids(pids.filter(isProcessAlive));
  } catch (error) {
    problems.push(error);
  }
  const deadline = Date.now() + exitTimeoutMs;
  await Promise.all(
    portal.servers.map(async (server) => {
      if (server.lastExit()?.observed === true) {
        return;
      }
      try {
        server.kill();
      } catch (error) {
        problems.push(error);
      }
      try {
        const exit = await withDeadline(
          server.exited,
          Math.max(1, deadline - Date.now()),
          'Server exit confirmation',
        );
        if (!exit.observed) {
          problems.push(new Error('Server exit was not observed'));
        }
      } catch (error) {
        problems.push(error);
      }
    }),
  );
  const remainingPids = pids.filter(isProcessAlive);
  try {
    await waitForProcessExits(
      remainingPids,
      Math.max(1, deadline - Date.now()),
      'Server exit confirmation',
    );
  } catch (error) {
    problems.push(error);
  }
  const survivors = pids.filter(isProcessAlive);
  if (survivors.length > 0) {
    problems.push(
      new Error(
        `Server exits unconfirmed; preserve data; pid(s): ${survivors.join(', ')}`,
      ),
    );
  }
  return problems;
}

/**
 * Resolves only after stop succeeds and every known Server is confirmed gone.
 * A repeated call on the same layer stop reuses the first call's outcome,
 * deadlines and pids included; only `remove` and `failure` are its own.
 */
export async function stopQuietly(
  portal: Portal,
  options: {
    stopTimeoutMs?: number;
    exitTimeoutMs?: number;
    extraPids?: Iterable<number>;
    remove?: () => void;
    failure?: unknown;
  } = {},
): Promise<void> {
  const stopping = portal.layer.stop();
  let outcome = stopOutcomes.get(stopping);
  if (outcome === undefined) {
    outcome = confirmStopped(portal, stopping, options);
    stopOutcomes.set(stopping, outcome);
  }
  const problems = [...(await outcome)];
  if (problems.length === 0) {
    try {
      options.remove?.();
    } catch (error) {
      problems.push(error);
    }
  }
  if (problems.length > 0) {
    throw new AggregateError(
      options.failure === undefined ? problems : [options.failure, ...problems],
      `Portal cleanup failed; preserved ${dirname(portal.databasePath)}`,
    );
  }
}

export async function readProcessOutput(
  stream: ReadableStream<Uint8Array>,
  timeoutMs: number,
  options: {
    signal?: AbortSignal;
    onText?: (text: string) => void;
  } = {},
): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  const deadline = Date.now() + timeoutMs;
  const cancelled = Symbol('output cancelled');
  const cancellation = Promise.withResolvers<typeof cancelled>();
  const cancel = (): void => cancellation.resolve(cancelled);
  options.signal?.addEventListener('abort', cancel, { once: true });
  if (options.signal?.aborted === true) {
    cancel();
  }
  let output = '';
  let failure: Error | undefined;
  const problems: unknown[] = [];
  try {
    for (;;) {
      if (options.signal?.aborted === true) {
        break;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new Error(`process output read exceeded ${timeoutMs}ms`);
      }
      const chunk = await withDeadline(
        Promise.race([reader.read(), cancellation.promise]),
        remaining,
        'process output read',
      );
      if (chunk === cancelled || chunk.done) {
        break;
      }
      const text = decoder.decode(chunk.value, { stream: true });
      output += text;
      options.onText?.(text);
    }
  } catch (error) {
    failure =
      error instanceof Error
        ? error
        : new Error('process output read failed', { cause: error });
  } finally {
    options.signal?.removeEventListener('abort', cancel);
    try {
      await withDeadline(
        reader.cancel(),
        Math.max(1, deadline - Date.now()),
        'process output cancel',
      );
    } catch (error) {
      problems.push(error);
    }
    try {
      reader.releaseLock();
    } catch (error) {
      problems.push(error);
    }
  }
  if (problems.length > 0) {
    throw new AggregateError(
      failure === undefined ? problems : [failure, ...problems],
      'process output cleanup failed',
      { cause: problems[0] },
    );
  }
  if (failure !== undefined) {
    throw failure;
  }
  return output;
}

/** `start()` either settles or it does not; a hang is the failure under test. */
export async function settleWithin(
  promise: Promise<unknown>,
  timeoutMs: number,
): Promise<'resolved' | 'rejected' | 'timeout'> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => {
      resolve('timeout');
    }, timeoutMs);
  });
  const settled = promise.then(
    (): 'resolved' => 'resolved',
    (): 'rejected' => 'rejected',
  );
  try {
    return await Promise.race([settled, timeout]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

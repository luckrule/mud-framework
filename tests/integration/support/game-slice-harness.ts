import { join } from 'node:path';

import {
  isProcessAlive,
  isRecord,
  LineReader,
  withDeadline,
} from 'mud-framework-test-support';

import { waitForProcessExits } from './process-exit.ts';

/**
 * End-to-end slice over the real two-process path: `startPortal` spawns
 * `examples/game-slice/src/portal.ts`, which spawns the real Server entry. The
 * data directory is temporary and the port is OS-assigned (`PORTAL_PORT=0`);
 * the Portal prints the address and `startPortal` parses it.
 */
const PORTAL_ENTRY = join(
  import.meta.dir,
  '..',
  '..',
  '..',
  'examples',
  'game-slice',
  'src',
  'portal.ts',
);
const READY_TIMEOUT_MS = 20_000;
const PORTAL_EXIT_TIMEOUT_MS = 20_000;
export const FORCE_EXIT_TIMEOUT_MS = 5000;
const SERVER_EXIT_TIMEOUT_MS = 5000;
const SERVER_PID_TIMEOUT_MS = 5000;
const PUMP_DRAIN_TIMEOUT_MS = 2000;
const STDERR_TAIL_LINES = 20;

/** The exit waits `exitTimeoutMs` replaces, shared by the harness and its budgets. */
function exitWaitsMs(exitTimeoutMs: number | undefined): {
  graceful: number;
  forced: number;
  server: number;
} {
  return {
    graceful: exitTimeoutMs ?? PORTAL_EXIT_TIMEOUT_MS,
    forced: exitTimeoutMs ?? FORCE_EXIT_TIMEOUT_MS,
    server: exitTimeoutMs ?? SERVER_EXIT_TIMEOUT_MS,
  };
}

/** Worst case of `startPortal`, including the cleanup its failure path runs. */
export function startPortalBudgetMs(
  exitTimeoutMs?: number,
  readyTimeoutMs = READY_TIMEOUT_MS,
): number {
  return (
    readyTimeoutMs +
    SERVER_PID_TIMEOUT_MS +
    cleanupPortalBudgetMs(exitTimeoutMs)
  );
}

/** Worst case of `RunningPortal.stop()`; later calls reuse the first. */
export function stopBudgetMs(exitTimeoutMs?: number): number {
  const waits = exitWaitsMs(exitTimeoutMs);
  return waits.graceful + waits.server + PUMP_DRAIN_TIMEOUT_MS;
}

/**
 * Worst case of `cleanupPortal` once its `stop` has settled.
 * `RunningPortal.cleanup()` also spends `stopBudgetMs` unless the test body
 * already did.
 */
export function cleanupPortalBudgetMs(exitTimeoutMs?: number): number {
  const waits = exitWaitsMs(exitTimeoutMs);
  return waits.forced + waits.server + PUMP_DRAIN_TIMEOUT_MS;
}

export interface RunningPortal {
  readonly process: Bun.Subprocess<'ignore', 'pipe', 'pipe'>;
  readonly url: string;
  readonly lines: string[];
  readonly serverPids: number[];
  readonly stderrLines: string[];
  /** Checks the framework's own shutdown without forcibly reaping its Servers. */
  stop(): Promise<number>;
  cleanup(failure?: unknown): Promise<void>;
}

function listeningUrl(line: string): string | undefined {
  const match = /^portal: listening on (ws:\/\/\S+)$/.exec(line);
  return match?.[1];
}

function serverPidFromLine(line: string): number | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(line);
  } catch {
    return undefined;
  }
  if (!isRecord(parsed)) {
    return undefined;
  }
  if (parsed.msg !== 'server process ready' && parsed.msg !== 'server ready') {
    return undefined;
  }
  const pid = parsed.pid;
  return typeof pid === 'number' && Number.isInteger(pid) && pid > 0
    ? pid
    : undefined;
}

async function waitForExit(
  child: Pick<Bun.Subprocess, 'exited'>,
  timeoutMs: number,
): Promise<number | undefined> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<undefined>((resolve) => {
    timer = setTimeout(() => {
      resolve(undefined);
    }, timeoutMs);
  });
  try {
    return await Promise.race([child.exited, timeout]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

export async function cleanupPortal(
  child: Pick<Bun.Subprocess, 'exited' | 'kill'>,
  serverPids: readonly number[],
  dataDirectory: string,
  options: {
    exitTimeoutMs?: number;
    stop?: () => Promise<number>;
    pumps?: readonly Promise<unknown>[];
    failure?: unknown;
    remove?: () => void;
  } = {},
): Promise<void> {
  const problems: unknown[] = [];
  const waits = exitWaitsMs(options.exitTimeoutMs);
  if (options.stop !== undefined) {
    try {
      const code = await options.stop();
      if (code !== 0) {
        problems.push(new Error(`Portal did not exit normally: ${code}`));
      }
    } catch (error) {
      problems.push(error);
    }
  }
  try {
    child.kill('SIGKILL');
    if ((await waitForExit(child, waits.forced)) === undefined) {
      problems.push(new Error('Portal exit unconfirmed'));
    }
  } catch (error) {
    problems.push(error);
  }
  for (const pid of serverPids) {
    if (isProcessAlive(pid)) {
      try {
        process.kill(pid, 'SIGKILL');
      } catch (error) {
        if (!(isRecord(error) && error.code === 'ESRCH')) {
          problems.push(error);
        }
      }
    }
  }
  try {
    await waitForProcessExits(
      serverPids,
      waits.server,
      'Server exit during cleanup',
    );
  } catch (error) {
    problems.push(error);
  }
  try {
    await withDeadline(
      Promise.all(options.pumps ?? []),
      PUMP_DRAIN_TIMEOUT_MS,
      'Portal output pumps',
    );
  } catch (error) {
    problems.push(error);
  }
  const survivors = serverPids.filter(isProcessAlive);
  if (survivors.length > 0) {
    problems.push(
      new Error(`Server exits unconfirmed: ${survivors.join(', ')}`),
    );
  }
  if (problems.length === 0) {
    try {
      options.remove?.();
    } catch (error) {
      problems.push(error);
    }
  }
  if (problems.length > 0) {
    throw new AggregateError(
      // The caller's failure may be the stop() rejection already listed.
      options.failure === undefined || problems.includes(options.failure)
        ? problems
        : [options.failure, ...problems],
      `Portal cleanup failed; preserved ${dataDirectory}`,
    );
  }
}

export async function startPortal(
  dataDirectory: string,
  options: {
    command?: string[];
    exitTimeoutMs?: number;
    readyTimeoutMs?: number;
    /** Required so keeping the data is an explicit no-op, not an omission. */
    remove: () => void;
  },
): Promise<RunningPortal> {
  const child = Bun.spawn({
    cmd: options.command ?? [process.execPath, 'run', PORTAL_ENTRY],
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
    env: {
      ...process.env,
      PORTAL_PORT: '0',
      GAME_SLICE_DATA_DIR: dataDirectory,
    },
  });

  const lines: string[] = [];
  const serverPids: number[] = [];
  const serverReady = Promise.withResolvers<void>();
  const stderrLines: string[] = [];
  const stdoutReader = new LineReader(child.stdout);
  const stderrReader = new LineReader(child.stderr);
  const stderrPump = (async () => {
    let line = await stderrReader.nextLine();
    while (line !== undefined) {
      stderrLines.push(line);
      line = await stderrReader.nextLine();
    }
  })().catch(() => undefined);

  let url: string | undefined;
  let stdoutPump: Promise<void> | undefined;
  const readyTimeoutMs = options.readyTimeoutMs ?? READY_TIMEOUT_MS;
  const readyDeadline = Date.now() + readyTimeoutMs;
  try {
    while (url === undefined) {
      const remainingMs = readyDeadline - Date.now();
      if (remainingMs <= 0) {
        throw new Error(`portal listening line within ${readyTimeoutMs}ms`);
      }
      const line = await withDeadline(
        stdoutReader.nextLine(),
        remainingMs,
        'portal listening line',
      );
      if (line === undefined) {
        throw new Error(
          `portal stdout closed before the listening line; stderr: ${stderrTail(stderrLines)}`,
        );
      }
      lines.push(line);
      const pid = serverPidFromLine(line);
      if (pid !== undefined) {
        serverPids.push(pid);
        serverReady.resolve();
      }
      url = listeningUrl(line);
    }

    stdoutPump = (async () => {
      let line = await stdoutReader.nextLine();
      while (line !== undefined) {
        lines.push(line);
        const pid = serverPidFromLine(line);
        if (pid !== undefined) {
          serverPids.push(pid);
          serverReady.resolve();
        }
        line = await stdoutReader.nextLine();
      }
    })().catch(() => undefined);

    // The Server logs its pid just after sending `ready`; the listening line
    // can win the race by a scheduling hop. Waiting for that stdout event means
    // cleanup always knows which pid to verify, even if the test body fails
    // immediately.
    await withDeadline(
      serverReady.promise,
      SERVER_PID_TIMEOUT_MS,
      'server process ready line',
    );
  } catch (error) {
    await cleanupPortal(child, serverPids, dataDirectory, {
      exitTimeoutMs: options.exitTimeoutMs,
      pumps: [stdoutPump ?? Promise.resolve(), stderrPump],
      failure: error,
      remove: options.remove,
    });
    throw error;
  }

  let stopped: Promise<number> | undefined;
  const stop = (): Promise<number> => {
    stopped ??= (async () => {
      const waits = exitWaitsMs(options.exitTimeoutMs);
      child.kill('SIGTERM');
      const code = await waitForExit(child, waits.graceful);
      if (code === undefined) {
        throw new Error('Portal exit unconfirmed before fallback cleanup');
      }
      try {
        await waitForProcessExits(
          serverPids,
          waits.server,
          'Server exit after Portal stop',
        );
      } catch (cause) {
        const survivors = serverPids.filter(isProcessAlive);
        if (survivors.length > 0) {
          throw new Error(
            `Server exits unconfirmed before fallback cleanup: ${survivors.join(', ')}`,
            { cause },
          );
        }
        throw cause;
      }
      await withDeadline(
        Promise.allSettled([stdoutPump, stderrPump]),
        PUMP_DRAIN_TIMEOUT_MS,
        'Portal output pumps after stop',
      );
      const survivors = serverPids.filter(isProcessAlive);
      if (survivors.length > 0) {
        throw new Error(
          `Server exits unconfirmed before fallback cleanup: ${survivors.join(', ')}`,
        );
      }
      return code;
    })();
    return stopped;
  };

  let cleaned: Promise<void> | undefined;
  const cleanup = (failure?: unknown): Promise<void> => {
    cleaned ??= cleanupPortal(child, serverPids, dataDirectory, {
      exitTimeoutMs: options.exitTimeoutMs,
      stop,
      pumps: [stdoutPump ?? Promise.resolve(), stderrPump],
      failure,
      remove: options.remove,
    });
    return cleaned;
  };

  return {
    process: child,
    url,
    lines,
    serverPids,
    stderrLines,
    stop,
    cleanup,
  };
}

function stderrTail(lines: readonly string[]): string {
  return lines.slice(-STDERR_TAIL_LINES).join('\n');
}

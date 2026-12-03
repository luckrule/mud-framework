import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  isProcessAlive,
  rejectionOf,
  withDeadline,
} from 'mud-framework-test-support';

import {
  CONTROL_TIMEOUT_MS,
  FORCE_EXIT_TIMEOUT_MS,
  PORTAL_STOP_BUDGET_MS,
  SERVER_EXIT_TIMEOUT_MS,
} from '../../examples/game-slice/hot-switch/config.ts';
import { parsePortalLine } from '../../examples/game-slice/src/portal-log.ts';
import { waitForProcessExits } from './support/process-exit.ts';
import {
  killPids,
  readProcessOutput,
  realProcessTestTimeout,
} from './support/two-process-harness.ts';

/**
 * The Portal's loopback control endpoint: off unless asked for, and its
 * refusals are the contract the drill relies on.
 */
const WORKSPACE = join(import.meta.dir, '..', '..');
const PORTAL = join(WORKSPACE, 'examples', 'game-slice', 'src', 'portal.ts');
const READY_TIMEOUT_MS = 20_000;
/** The one deadline every wait in `stop()` shares, so also its worst case. */
const STOP_BUDGET_MS =
  PORTAL_STOP_BUDGET_MS + FORCE_EXIT_TIMEOUT_MS + SERVER_EXIT_TIMEOUT_MS;
const FIXTURE_SETTLE_TIMEOUT_MS = 1000;
const EOF_READY_TIMEOUT_MS = 1000;
const SILENT_WATCHDOG_MS = 500;

interface PortalRun {
  readonly listeningUrl: string;
  readonly controlUrl: string | undefined;
  readonly pids: readonly number[];
  stop(failure?: unknown, remove?: () => void): Promise<void>;
}

async function waitForExit(
  child: Bun.Subprocess,
  timeoutMs: number,
): Promise<number | null | undefined> {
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

async function startPortal(
  dataDirectory: string,
  control: boolean,
  options: { command?: string[]; readyTimeoutMs?: number } = {},
): Promise<PortalRun> {
  const pids: number[] = [];
  const output = new AbortController();
  const ready = Promise.withResolvers<string>();
  let child: Bun.Subprocess<'ignore', 'pipe', 'inherit'> | undefined;
  let exited = false;
  let pump: Promise<string> | undefined;
  let stopped: Promise<void> | undefined;
  let handedOff = false;
  let failure: unknown;
  const stop = (original?: unknown, remove?: () => void): Promise<void> => {
    stopped ??= (async () => {
      const problems: unknown[] = [];
      const deadline = Date.now() + STOP_BUDGET_MS;
      if (child !== undefined && !exited) {
        try {
          child.kill('SIGTERM');
          if ((await waitForExit(child, PORTAL_STOP_BUDGET_MS)) === undefined) {
            child.kill('SIGKILL');
            if (
              (await waitForExit(
                child,
                Math.max(
                  1,
                  Math.min(FORCE_EXIT_TIMEOUT_MS, deadline - Date.now()),
                ),
              )) === undefined
            ) {
              problems.push(new Error('Portal exit unconfirmed'));
            }
          }
        } catch (error) {
          problems.push(error);
        }
      }
      try {
        killPids(pids.filter(isProcessAlive));
        await waitForProcessExits(
          pids,
          Math.max(1, Math.min(SERVER_EXIT_TIMEOUT_MS, deadline - Date.now())),
          'Server exits during Portal cleanup',
        );
        await withDeadline(
          pump ?? Promise.resolve(''),
          Math.max(1, deadline - Date.now()),
          'Server output close',
        );
        if (pids.some(isProcessAlive)) {
          problems.push(
            new Error(
              `Server exits unconfirmed: ${pids.filter(isProcessAlive).join(', ')}`,
            ),
          );
        }
      } catch (error) {
        problems.push(error);
      } finally {
        output.abort();
        try {
          await withDeadline(
            pump ?? Promise.resolve(''),
            Math.max(1, deadline - Date.now()),
            'Portal output pump',
          );
        } catch (error) {
          problems.push(error);
        }
      }
      if (problems.length === 0) {
        try {
          remove?.();
        } catch (error) {
          problems.push(error);
        }
      }
      if (problems.length > 0) {
        throw new AggregateError(
          original === undefined ? problems : [original, ...problems],
          `Portal cleanup failed; preserved ${dataDirectory}`,
        );
      }
    })();
    return stopped;
  };
  try {
    child = Bun.spawn({
      cmd: options.command ?? [process.execPath, 'run', PORTAL],
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'inherit',
      env: {
        ...process.env,
        PORTAL_PORT: '0',
        GAME_SLICE_DATA_DIR: dataDirectory,
        GAME_SLICE_CONTROL: control ? '1' : '',
      },
    });
    void child.exited.then(() => {
      exited = true;
      return undefined;
    });
    let pending = '';
    let listeningUrl: string | undefined;
    let controlUrl: string | undefined;
    pump = readProcessOutput(child.stdout, 60_000, {
      signal: output.signal,
      onText: (text) => {
        pending += text;
        const parts = pending.split('\n');
        pending = parts.pop() ?? '';
        for (const part of parts) {
          const line = parsePortalLine(part);
          if (line?.kind === 'server-pid') {
            pids.push(line.pid);
          } else if (line?.kind === 'listening') {
            listeningUrl = line.url;
          } else if (line?.kind === 'control') {
            controlUrl = line.url;
          }
        }
        if (
          listeningUrl !== undefined &&
          (!control || controlUrl !== undefined)
        ) {
          ready.resolve(listeningUrl);
        }
      },
    });
    void pump.then(
      () =>
        ready.reject(
          new Error(
            'Portal stdout ended before listening/control addresses were ready',
          ),
        ),
      (error: unknown) => ready.reject(error),
    );
    const url = await withDeadline(
      ready.promise,
      options.readyTimeoutMs ?? READY_TIMEOUT_MS,
      'Portal listening/control addresses',
    );
    handedOff = true;
    return { listeningUrl: url, controlUrl, pids, stop };
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    if (!handedOff) {
      await stop(failure);
    }
  }
}

async function finishFixture(
  dataDirectory: string,
  pidPath: string,
  portal: () => PortalRun | undefined,
  failure: unknown,
  starting?: Promise<unknown>,
): Promise<void> {
  try {
    const pid = Number(readFileSync(pidPath, 'utf8'));
    if (isProcessAlive(pid)) {
      killPids([pid]);
    }
    if (starting !== undefined) {
      await withDeadline(
        starting.catch(() => undefined),
        FIXTURE_SETTLE_TIMEOUT_MS,
        'fixture startup settled',
      );
    }
    await portal()?.stop();
    if (isProcessAlive(pid)) {
      throw new Error('fixture exit unconfirmed');
    }
    rmSync(dataDirectory, { recursive: true, force: true });
  } catch (error) {
    throw new AggregateError(
      failure === undefined ? [error] : [failure, error],
      `fixture cleanup failed; preserved ${dataDirectory}`,
      { cause: error },
    );
  }
}

function post(
  url: string,
  body: string,
  signal: AbortSignal,
): Promise<Response> {
  return fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body,
    signal,
  });
}

describe('game-slice control endpoint', () => {
  test.each([false, true])(
    'rejects EOF before listening while the child is alive (control=%p)',
    async (control) => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'control-eof-'));
      const pidPath = join(dataDirectory, 'pid');
      let portal: PortalRun | undefined;
      let testFailure: unknown;
      try {
        let failure: unknown;
        try {
          portal = await startPortal(dataDirectory, control, {
            command: [
              process.execPath,
              '-e',
              `
            const fs = require('node:fs');
            fs.writeFileSync(process.argv[1], String(process.pid));
            fs.closeSync(1);
            setInterval(() => {}, 1000);
          `,
              pidPath,
            ],
            readyTimeoutMs: EOF_READY_TIMEOUT_MS,
          });
        } catch (error) {
          failure = error;
        }
        expect(failure).toBeInstanceOf(Error);
        expect(failure instanceof Error ? failure.message : '').toContain(
          'before listening',
        );
        expect(isProcessAlive(Number(readFileSync(pidPath, 'utf8')))).toBe(
          false,
        );
      } catch (error) {
        testFailure = error;
        throw error;
      } finally {
        await finishFixture(dataDirectory, pidPath, () => portal, testFailure);
      }
    },
    realProcessTestTimeout({
      waitsMs: [EOF_READY_TIMEOUT_MS],
      // The failed start runs the stop itself before it rejects.
      cleanupMs: STOP_BUDGET_MS,
    }),
  );

  test(
    'bounds a listening read when the child prints no next chunk',
    async () => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'control-silent-'));
      const pidPath = join(dataDirectory, 'pid');
      let portal: PortalRun | undefined;
      let testFailure: unknown;
      const starting = startPortal(dataDirectory, false, {
        command: [
          process.execPath,
          '-e',
          `
        require('node:fs').writeFileSync(process.argv[1], String(process.pid));
        setInterval(() => {}, 1000);
      `,
          pidPath,
        ],
        readyTimeoutMs: 100,
      }).then((value) => {
        portal = value;
        return value;
      });
      try {
        const failure = await rejectionOf(
          withDeadline(starting, SILENT_WATCHDOG_MS, 'outer watchdog'),
        );
        expect(failure.message).toContain('Portal listening');
        expect(isProcessAlive(Number(readFileSync(pidPath, 'utf8')))).toBe(
          false,
        );
      } catch (error) {
        testFailure = error;
        throw error;
      } finally {
        await finishFixture(
          dataDirectory,
          pidPath,
          () => portal,
          testFailure,
          starting,
        );
      }
    },
    realProcessTestTimeout({
      waitsMs: [SILENT_WATCHDOG_MS, FIXTURE_SETTLE_TIMEOUT_MS],
      // A start that succeeded after all would leave finishFixture a full stop.
      cleanupMs: STOP_BUDGET_MS,
    }),
  );

  test(
    'is off by default',
    async () => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'game-slice-control-'));
      let portal: PortalRun | undefined;
      let failure: unknown;
      try {
        portal = await startPortal(dataDirectory, false);
        expect(portal.listeningUrl).toStartWith('ws://127.0.0.1:');
        expect(portal.pids.length).toBeGreaterThan(0);
        expect(portal.controlUrl).toBeUndefined();
      } catch (error) {
        failure = error;
        if (portal === undefined) {
          throw new Error(`Portal startup failed; preserved ${dataDirectory}`, {
            cause: error,
          });
        }
        throw error;
      } finally {
        if (portal !== undefined) {
          await portal.stop(failure, () =>
            rmSync(dataDirectory, { recursive: true, force: true }),
          );
        }
      }
    },
    realProcessTestTimeout({
      waitsMs: [READY_TIMEOUT_MS],
      cleanupMs: STOP_BUDGET_MS,
    }),
  );

  test(
    'refuses unknown paths, methods and bodies, and serialises switches',
    async () => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'game-slice-control-'));
      let portal: PortalRun | undefined;
      let failure: unknown;
      try {
        portal = await startPortal(dataDirectory, true);
        const url = portal.controlUrl;
        expect(portal.listeningUrl).toStartWith('ws://127.0.0.1:');
        expect(url).toBeDefined();
        if (url === undefined) {
          throw new Error('expected the control address after readiness');
        }
        expect(url).toStartWith('http://127.0.0.1:');
        const other = url.replace(/\/switch$/, '/other');
        // One deadline for every control request, the winning switch included.
        const signal = AbortSignal.timeout(CONTROL_TIMEOUT_MS);
        expect((await fetch(other, { signal })).status).toBe(404);
        expect((await fetch(url, { signal })).status).toBe(405);
        expect((await post(url, 'not json', signal)).status).toBe(400);
        expect((await post(url, '{"version":"v9"}', signal)).status).toBe(400);

        // Five concurrent switches: one wins, the rest are refused.
        const statuses = await Promise.all(
          Array.from({ length: 5 }, () =>
            post(url, '{"version":"v2"}', signal),
          ),
        );
        const codes = statuses
          .map((response) => response.status)
          .toSorted((left, right) => left - right);
        expect(codes.filter((code) => code === 200)).toHaveLength(1);
        expect(codes.filter((code) => code === 409)).toHaveLength(4);
        const winner = statuses.find((response) => response.status === 200);
        const body: unknown = await winner?.json();
        expect(body).toMatchObject({ ok: true });
      } catch (error) {
        failure = error;
        if (portal === undefined) {
          throw new Error(`Portal startup failed; preserved ${dataDirectory}`, {
            cause: error,
          });
        }
        throw error;
      } finally {
        if (portal !== undefined) {
          await portal.stop(failure, () =>
            rmSync(dataDirectory, { recursive: true, force: true }),
          );
        }
      }
    },
    realProcessTestTimeout({
      waitsMs: [READY_TIMEOUT_MS, CONTROL_TIMEOUT_MS],
      cleanupMs: STOP_BUDGET_MS,
    }),
  );
});

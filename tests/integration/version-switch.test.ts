import { describe, expect, test } from 'bun:test';

import {
  isProcessAlive,
  isRecord,
  openClient,
  rejectionOf,
  tempDatabase,
  withDeadline,
} from 'mud-framework-test-support';

import {
  callOnSocket,
  createPortal,
  holdHello,
  observeNextRequest,
  probeExecutions,
  realProcessTestTimeout,
  spawnFor,
  stopQuietly,
  stopQuietlyBudgetMs,
  urlOf,
} from './support/two-process-harness.ts';

/**
 * `IpcExecutor.switchTo` against real processes, a real WebSocket and a real
 * SQLite file. The unit tests drive it through the in-memory channel pair, so
 * the parts only the deployment path can break — spawning a second Bun child,
 * waiting for the old one to actually exit, `activate` reaching a process that
 * has not opened storage yet — are not covered there.
 */
const REQUEST_TIMEOUT_MS = 10_000;
const START_TIMEOUT_MS = 10_000;
const SWITCH_TIMEOUT_MS = 15_000;
const OPEN_TIMEOUT_MS = 5000;
function portalFor(databasePath: string, maxPending?: number) {
  return createPortal({
    databasePath,
    behavior: 'echo',
    timeoutMs: REQUEST_TIMEOUT_MS,
    startTimeoutMs: START_TIMEOUT_MS,
    maxPending,
  });
}

/**
 * True once the socket is gone. An error leaves an open client unusable, so it
 * counts as a drop even when the close event has not arrived yet.
 */
function trackDrop(socket: WebSocket): () => boolean {
  let dropped = false;
  const mark = (): void => {
    dropped = true;
  };
  socket.addEventListener('close', mark, { once: true });
  socket.addEventListener('error', mark, { once: true });
  return () => dropped;
}

/** Pids from the given `ready` log line, in the order the lines appeared. */
function pidsOf(
  lines: readonly Record<string, unknown>[],
  msg: string,
): number[] {
  const pids: number[] = [];
  for (const line of lines) {
    const pid = line.pid;
    if (line.msg === msg && typeof pid === 'number') {
      pids.push(pid);
    }
  }
  return pids;
}

function requirePid(
  lines: readonly Record<string, unknown>[],
  msg: string,
): number {
  const pid = pidsOf(lines, msg).at(-1);
  if (pid === undefined) {
    throw new Error(`no "${msg}" log line carried a pid`);
  }
  return pid;
}

function lineIndex(
  lines: readonly Record<string, unknown>[],
  msg: string,
): number {
  return lines.findIndex((line) => line.msg === msg);
}

/** The single line with this message; a missing one is a test error, not a pass. */
function lineOf(
  lines: readonly Record<string, unknown>[],
  msg: string,
): Record<string, unknown> {
  const found = lines.filter((line) => line.msg === msg);
  if (found.length !== 1) {
    throw new Error(`expected exactly one "${msg}" line, got ${found.length}`);
  }
  const [only] = found;
  if (only === undefined) {
    throw new Error(`no "${msg}" line`);
  }
  return only;
}

/** `process.kill(pid, 0)` must throw ESRCH, not merely return false. */
function expectGone(pid: number): void {
  let code: unknown;
  try {
    process.kill(pid, 0);
  } catch (error) {
    code = isRecord(error) ? error.code : undefined;
  }
  expect(code).toBe('ESRCH');
}

describe('version switch with real processes', () => {
  test(
    'switchTo replaces the Server without dropping a live WebSocket',
    async () => {
      const database = tempDatabase({ prefix: 'mud-version-switch-' });
      const portal = portalFor(database.path, 1);
      let socket: WebSocket | undefined;
      let failure: unknown;
      try {
        await portal.layer.start();
        socket = await openClient(urlOf(portal), {
          timeoutMs: OPEN_TIMEOUT_MS,
        });
        const dropped = trackDrop(socket);

        const before = await callOnSocket(
          socket,
          {
            id: 'before',
            method: 'echo',
            payload: 'before',
          },
          REQUEST_TIMEOUT_MS,
        );
        expect(before).toEqual({ id: 'before', ok: true, result: 'before' });
        const oldPid = requirePid(portal.logs.lines, 'server ready');

        const replacement = holdHello(spawnFor(database.path));
        const switching = portal.executor.switchTo({
          spawn: replacement.spawn,
        });
        void switching.catch(() => undefined);
        const releaseHello = await withDeadline(
          replacement.hello,
          START_TIMEOUT_MS,
          'replacement hello to be held',
        );
        const observed = observeNextRequest(portal.executor, 'during');
        const during = callOnSocket(
          socket,
          {
            id: 'during',
            method: 'execution.probe',
            payload: 'during',
          },
          REQUEST_TIMEOUT_MS,
        );
        void during.catch(() => undefined);
        const duringRequest = await withDeadline(
          observed,
          REQUEST_TIMEOUT_MS,
          'during request to reach the executor',
        );

        // A second real connection must see the slot occupied by `during`.
        // This is a buffer witness, not a pending Promise or a socket-send time.
        const witness = await openClient(urlOf(portal), {
          timeoutMs: OPEN_TIMEOUT_MS,
        });
        try {
          expect(
            await callOnSocket(
              witness,
              { id: 'capacity', method: 'echo' },
              REQUEST_TIMEOUT_MS,
            ),
          ).toMatchObject({
            id: 'capacity',
            ok: false,
            error: { code: 'FRAMEWORK_QUEUE_FULL' },
          });
        } finally {
          witness.close();
        }
        expect(
          lineOf(portal.logs.lines, 'request refused: pending buffer is full'),
        ).toMatchObject({ clientRequestId: 'capacity', pending: 1, limit: 1 });
        expect(portal.executor.health()).toEqual({
          state: 'recovering',
          ready: false,
        });
        expect(isProcessAlive(oldPid)).toBe(true);
        expect(probeExecutions(database.path)).toEqual([]);

        releaseHello();
        await withDeadline(switching, SWITCH_TIMEOUT_MS, 'switchTo');
        const newPid = requirePid(
          portal.logs.lines,
          'replacement server ready',
        );
        const expectedExecution = {
          pid: newPid,
          requestId: duringRequest.requestId,
          clientRequestId: 'during',
          payload: 'during',
        };
        expect(await during).toEqual({
          id: 'during',
          ok: true,
          result: expectedExecution,
        });
        expect(probeExecutions(database.path)).toEqual([expectedExecution]);

        const after = await callOnSocket(
          socket,
          {
            id: 'after',
            method: 'echo',
            payload: 'after',
          },
          REQUEST_TIMEOUT_MS,
        );
        expect(after).toEqual({ id: 'after', ok: true, result: 'after' });
        expect(dropped()).toBe(false);

        // The order the switch promises: the old process is retired before the
        // replacement is activated. Both lines
        // are required, so a missing one cannot turn the ordering check into a
        // tautology.
        const retiredAt = lineIndex(
          portal.logs.lines,
          'previous server retired',
        );
        const replacementReadyAt = lineIndex(
          portal.logs.lines,
          'replacement server ready',
        );
        expect(retiredAt).toBeGreaterThanOrEqual(0);
        expect(replacementReadyAt).toBeGreaterThan(retiredAt);
        expect(
          portal.logs.lines.some(
            (line) => line.msg === 'server switch completed',
          ),
        ).toBe(true);
        // The in-flight request waited in the buffer instead of timing out or
        // being replayed onto a generation it never reached.
        expect(
          portal.logs.lines.filter((line) => line.msg === 'request timed out'),
        ).toEqual([]);
        expect(
          portal.logs.lines.filter((line) => line.msg === 'request replayed'),
        ).toEqual([]);

        expect(newPid).not.toBe(oldPid);
        // The switch waits for the old process's exit before it activates the
        // new one, so by the time it resolves the pid must be gone.
        expectGone(oldPid);
        expect(isProcessAlive(newPid)).toBe(true);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        socket?.close();
        await stopQuietly(portal, { failure, remove: () => database.remove() });
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        START_TIMEOUT_MS,
        OPEN_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
        START_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
        OPEN_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
        SWITCH_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
      ],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );

  test(
    'a replacement that fails to boot is rejected and leaves the old process serving',
    async () => {
      const database = tempDatabase({ prefix: 'mud-version-switch-' });
      const portal = portalFor(database.path);
      let socket: WebSocket | undefined;
      let failure: unknown;
      try {
        await portal.layer.start();
        socket = await openClient(urlOf(portal), {
          timeoutMs: OPEN_TIMEOUT_MS,
        });
        const dropped = trackDrop(socket);

        const before = await callOnSocket(
          socket,
          {
            id: 'before',
            method: 'echo',
            payload: 'before',
          },
          REQUEST_TIMEOUT_MS,
        );
        expect(before).toEqual({ id: 'before', ok: true, result: 'before' });
        const oldPid = requirePid(portal.logs.lines, 'server ready');

        const error = await withDeadline(
          rejectionOf(
            portal.executor.switchTo({
              spawn: spawnFor(database.path, 'boot-fail'),
            }),
          ),
          SWITCH_TIMEOUT_MS,
          'switchTo rejection',
        );
        // The failure is the replacement dying before `prepared`, not a timeout:
        // a boot-fail entry exits before the handshake, so either the staged
        // process is reported lost or the barrier names the step it never
        // reached. A `within Nms` message would mean the switch sat out its
        // budget instead.
        expect(error.message).toMatch(
          /^replacement server (lost|exited before)/,
        );
        expect(error.message).not.toContain('within');

        // The old process was never drained: it is still the current Server and
        // still answers on the connection that stayed open across the attempt.
        expect(isProcessAlive(oldPid)).toBe(true);
        expect(dropped()).toBe(false);
        const after = await callOnSocket(
          socket,
          {
            id: 'after',
            method: 'echo',
            payload: 'after',
          },
          REQUEST_TIMEOUT_MS,
        );
        expect(after).toEqual({ id: 'after', ok: true, result: 'after' });
        // No crash restart: the failed replacement is not a lost current Server.
        expect(pidsOf(portal.logs.lines, 'server ready')).toEqual([oldPid]);
        expect(pidsOf(portal.logs.lines, 'replacement server ready')).toEqual(
          [],
        );
        // The pre-drain failure path, not the rollback one: the old process was
        // never retired, so nothing had to be restarted.
        expect(
          lineOf(
            portal.logs.lines,
            'server switch failed; the previous server keeps serving',
          ).phase,
        ).toBe('preparing');
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        socket?.close();
        await stopQuietly(portal, { failure, remove: () => database.remove() });
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        START_TIMEOUT_MS,
        OPEN_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
        SWITCH_TIMEOUT_MS,
        REQUEST_TIMEOUT_MS,
      ],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );
});

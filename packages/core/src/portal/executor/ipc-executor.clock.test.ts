import { describe, expect, jest, spyOn, test } from 'bun:test';

import type { ResultMessage } from '../../ipc/protocol.ts';
import {
  failureOf,
  flushMicrotasks,
  harness,
  messagesOf,
  readyMessage,
  request,
  requestMessages,
  serverAt,
  started,
  successMessage,
} from '../../testing/ipc-executor.ts';

interface Clock {
  monotonic: number;
  wall: number;
}

async function withClocks(run: (clock: Clock) => Promise<void>): Promise<void> {
  jest.useFakeTimers();
  const clock = { monotonic: 1000, wall: 1_700_000_000_000 };
  const monotonic = spyOn(performance, 'now').mockImplementation(
    () => clock.monotonic,
  );
  const wall = spyOn(Date, 'now').mockImplementation(() => clock.wall);
  try {
    await run(clock);
  } finally {
    wall.mockRestore();
    monotonic.mockRestore();
    jest.useRealTimers();
  }
}

describe('IpcExecutor monotonic deadlines', () => {
  test('rounds a 999.75ms timer delay up without changing the transmitted budget', async () => {
    await withClocks(async (clock) => {
      const h = harness({ timeoutMs: 5000 });
      const startPromise = h.executor.start();
      const server = serverAt(h, 0);
      const outcome = h.executor.execute(request());
      let settled = false;
      void outcome.then((value) => {
        settled = true;
        return value;
      });

      clock.monotonic = 1000.25;
      server.send(readyMessage(1000));
      await startPromise;
      expect(requestMessages(server)[0]?.timeoutMs).toBe(999.75);

      clock.monotonic = 1999.25;
      jest.advanceTimersByTime(999);
      await flushMicrotasks();
      expect(settled).toBe(false);
      expect(
        h.logs().filter((line) => line.msg === 'request timed out'),
      ).toHaveLength(0);

      clock.monotonic = 2000;
      jest.advanceTimersByTime(1);
      expect(failureOf(await outcome).code).toBe('FRAMEWORK_TIMEOUT');
      await h.executor.close();
    });
  });

  test.each([
    [1000, 999.75],
    [0.25, 0.125],
  ])(
    'rearms an early timer for a %dms budget and settles only at the monotonic deadline',
    async (budget, earlyElapsed) => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 1000 });
        const server = await started(h);
        const outcome = h.executor.execute(request({ timeoutMs: budget }));
        let settled = false;
        void outcome.then((value) => {
          settled = true;
          return value;
        });
        expect(requestMessages(server)[0]?.timeoutMs).toBe(budget);

        clock.monotonic = 1000 + earlyElapsed;
        jest.advanceTimersByTime(Math.ceil(budget));
        await flushMicrotasks();
        expect(settled).toBe(false);
        expect(
          h.logs().filter((line) => line.msg === 'request timed out'),
        ).toHaveLength(0);
        expect(
          messagesOf(server).filter((message) => message.type === 'cancel'),
        ).toHaveLength(0);

        clock.monotonic = 1000 + budget;
        jest.advanceTimersByTime(1);
        expect(failureOf(await outcome).code).toBe('FRAMEWORK_TIMEOUT');
        expect(
          h.logs().filter((line) => line.msg === 'request timed out'),
        ).toHaveLength(1);
        expect(messagesOf(server)).toContainEqual({
          type: 'cancel',
          requestId: 'req-1',
          code: 'FRAMEWORK_TIMEOUT',
        });
        await h.executor.close();
      });
    },
  );

  test.each([3_600_000, -3_600_000])(
    'keeps the buffered budget and accepts a timely result across a %dms wall-clock jump',
    async (jump) => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 1000 });
        const startPromise = h.executor.start();
        const server = serverAt(h, 0);
        clock.monotonic = 1500;
        const outcome = h.executor.execute(request());

        clock.monotonic = 1750;
        clock.wall += jump;
        server.send(readyMessage(1000));
        await startPromise;

        expect(requestMessages(server)[0]?.timeoutMs).toBe(750);
        server.send(successMessage('req-1', 'done'));
        expect(await outcome).toEqual({ ok: true, result: 'done' });
        await h.executor.close();
      });
    },
  );

  test.each([3_600_000, -3_600_000])(
    'keeps durationMs as elapsed whole milliseconds across a %dms wall-clock jump',
    async (jump) => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 1000 });
        const server = await started(h);
        const outcome = h.executor.execute(request());

        clock.monotonic = 1250.4;
        clock.wall += jump;
        server.send(successMessage('req-1', 'done'));

        expect(await outcome).toEqual({ ok: true, result: 'done' });
        expect(
          h.logs().find((line) => line.msg === 'result received'),
        ).toMatchObject({ durationMs: 250 });
        await h.executor.close();
      });
    },
  );

  test.each([3_600_000, -3_600_000])(
    'does not inflate a sub-millisecond budget across a %dms wall-clock jump',
    async (jump) => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 1000 });
        const startPromise = h.executor.start();
        const server = serverAt(h, 0);
        const outcome = h.executor.execute(request({ timeoutMs: 0.5 }));

        clock.monotonic = 1000.25;
        clock.wall += jump;
        server.send(readyMessage(1000));
        await startPromise;

        expect(requestMessages(server)[0]?.timeoutMs).toBe(0.25);
        server.send(successMessage('req-1', 'done'));
        expect(await outcome).toEqual({ ok: true, result: 'done' });
        await h.executor.close();
      });
    },
  );

  describe.each([3_600_000, -3_600_000])('wall-clock jump of %dms', (jump) => {
    test.each([
      [999, 'success'],
      [1000, 'success'],
      [1001, 'success'],
      [999, 'failure'],
      [1000, 'failure'],
      [1001, 'failure'],
    ] as const)(
      'checks a result after %dms against the deadline before its timer runs (%s)',
      async (elapsed, kind) => {
        const ok = kind === 'success';
        await withClocks(async (clock) => {
          const h = harness({ timeoutMs: 1000 });
          const server = await started(h);
          const outcome = h.executor.execute(request({ sessionId: 's1' }));
          const events = [
            {
              targets: [{ kind: 'connection' as const, connectionId: 'c1' }],
              event: 'done',
              payload: null,
            },
          ];
          const message: ResultMessage = ok
            ? {
                type: 'result',
                requestId: 'req-1',
                requestSessionId: 's1',
                ok: true,
                result: 'done',
                sessionChange: { type: 'bind', sessionId: 's2' },
                events,
              }
            : {
                type: 'result',
                requestId: 'req-1',
                requestSessionId: 's1',
                ok: false,
                error: { code: 'INTERNAL_ERROR', message: 'handler failed' },
              };

          // Advance only the clock: the overdue timer cannot decide the outcome.
          clock.monotonic = 1000 + elapsed;
          clock.wall += jump;
          server.send(message);
          const result = await outcome;

          if (elapsed < 1000) {
            expect(result).toEqual(
              ok
                ? {
                    ok: true,
                    result: 'done',
                    sessionChange: { type: 'bind', sessionId: 's2' },
                    events,
                  }
                : {
                    ok: false,
                    error: {
                      code: 'INTERNAL_ERROR',
                      message: 'handler failed',
                    },
                  },
            );
          } else {
            expect(failureOf(result).code).toBe('FRAMEWORK_TIMEOUT');
            expect(result).not.toHaveProperty('events');
            expect(result).not.toHaveProperty('sessionChange');
            expect(
              h.logs().find((line) => line.reason === 'deadline-expired'),
            ).toMatchObject({ requestId: 'req-1', sessionId: 's1' });
            expect(
              h.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
            ).toHaveLength(ok ? 1 : 0);
          }
          jest.advanceTimersByTime(2000);
          await flushMicrotasks();
          expect(
            h.logs().filter((line) => line.msg === 'request timed out'),
          ).toHaveLength(elapsed < 1000 ? 0 : 1);
          expect(
            messagesOf(server).filter((sent) => sent.type === 'cancel'),
          ).toHaveLength(0);
          await h.executor.close();
        });
      },
    );

    test('does not deliver an expired buffered request even when its timer is delayed', async () => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 5000 });
        const startPromise = h.executor.start();
        const server = serverAt(h, 0);
        const outcome = h.executor.execute(request());

        clock.monotonic = 2000;
        clock.wall += jump;
        server.send(readyMessage(1000));
        await startPromise;

        expect(failureOf(await outcome).code).toBe('FRAMEWORK_TIMEOUT');
        expect(requestMessages(server)).toHaveLength(0);
        expect(
          h.logs().filter((line) => line.msg === 'request timed out'),
        ).toHaveLength(1);
        await h.executor.close();
      });
    });

    test('replays only the tightened remaining budget and expires on the rearmed timer', async () => {
      await withClocks(async (clock) => {
        const h = harness({ timeoutMs: 5000 });
        const first = await started(h, 1000);
        const outcome = h.executor.execute(request({ timeoutMs: 800 }));
        let settled = false;
        void outcome.then((value) => {
          settled = true;
          return value;
        });
        expect(requestMessages(first)[0]?.timeoutMs).toBe(800);

        clock.monotonic = 1100;
        clock.wall += jump;
        first.crash();
        await flushMicrotasks();
        jest.advanceTimersByTime(1);
        await flushMicrotasks();
        const second = serverAt(h, 1);
        second.send(readyMessage(400));

        expect(requestMessages(second)[0]).toMatchObject({
          replayCount: 1,
          timeoutMs: 300,
        });
        expect(
          h.logs().find((line) => line.msg === 'request replayed'),
        ).toMatchObject({ receivedAt: 1_700_000_000_000, durationMs: 100 });

        clock.monotonic = 1399;
        jest.advanceTimersByTime(299);
        await flushMicrotasks();
        expect(settled).toBe(false);

        clock.monotonic = 1400;
        jest.advanceTimersByTime(1);
        expect(failureOf(await outcome).code).toBe('FRAMEWORK_TIMEOUT');
        expect(messagesOf(second)).toContainEqual({
          type: 'cancel',
          requestId: 'req-1',
          code: 'FRAMEWORK_TIMEOUT',
        });
        expect(
          h.logs().find((line) => line.msg === 'request timed out'),
        ).toMatchObject({ durationMs: 400 });
        await h.executor.close();
      });
    });
  });
});

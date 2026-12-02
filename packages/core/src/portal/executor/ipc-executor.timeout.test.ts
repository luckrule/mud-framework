import {
  afterEach,
  beforeEach,
  describe,
  expect,
  jest,
  spyOn,
  test,
} from 'bun:test';

import type { IpcMessage } from '../../ipc/protocol.ts';
import { createJsonLogger } from '../../logging/json-logger.ts';
import { parseFrame } from '../../testing/common.ts';
import {
  failureOf,
  harness,
  messagesOf,
  readyMessage,
  request,
  requestIds,
  requestMessages,
  serverAt,
  started,
  successMessage,
} from '../../testing/ipc-executor.ts';

const resultsPastDeadline: [string, IpcMessage][] = [
  [
    'success',
    {
      type: 'result',
      requestId: 'req-1',
      requestSessionId: 's1',
      ok: true,
      result: 'late',
      sessionChange: { type: 'bind', sessionId: 's-late' },
    },
  ],
  [
    'failure',
    {
      type: 'result',
      requestId: 'req-1',
      requestSessionId: 's1',
      ok: false,
      error: { code: 'INTERNAL_ERROR', message: 'commit failed late' },
    },
  ],
];

describe('IpcExecutor timeout', () => {
  let monotonic = 0;
  beforeEach(() => {
    jest.useFakeTimers();
    monotonic = 0;
    spyOn(performance, 'now').mockImplementation(() => monotonic);
  });
  afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
  });
  const advance = (ms: number): void => {
    monotonic += ms;
    jest.advanceTimersByTime(ms);
  };
  const elapseWithoutRunningTimers = (ms: number): void => {
    monotonic += ms;
  };

  test('times out, cancels, and discards the late result', async () => {
    const h = harness({ timeoutMs: 30 });
    const server = await started(h);

    const pending = h.executor.execute(
      request({ requestId: 'req-1', sessionId: 's1' }),
    );
    advance(30);
    const outcome = await pending;

    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    expect(failureOf(outcome).message).toContain('timed out');
    const timedOut = h.logs().find((line) => line.msg === 'request timed out');
    expect(timedOut).toMatchObject({
      level: 'warn',
      requestId: 'req-1',
      connectionId: 'c1',
      clientRequestId: 'client-1',
      sessionId: 's1',
      code: 'FRAMEWORK_TIMEOUT',
    });
    // The Server is told to stop working on a request Portal already settled.
    expect(messagesOf(server)).toContainEqual({
      type: 'cancel',
      requestId: 'req-1',
      code: 'FRAMEWORK_TIMEOUT',
    });

    // A result that arrives after the terminal state must be dropped quietly.
    // The Session in the log comes from the result's echo of the entry Session:
    // the pending entry that held it is gone.
    server.send({
      type: 'result',
      requestId: 'req-1',
      requestSessionId: 's1',
      ok: true,
      result: 'too late',
      sessionChange: { type: 'bind', sessionId: 's-late' },
    });
    expect(h.logs().some((line) => line.msg === 'late result discarded')).toBe(
      true,
    );
    expect(
      h
        .logs()
        .some(
          (line) =>
            line.msg === 'late result discarded' &&
            line.level === 'debug' &&
            line.sessionId === 's1',
        ),
    ).toBe(true);
    await h.executor.close();
  });

  test('a late result does not settle the request a second time', async () => {
    const h = harness({ timeoutMs: 30 });
    const server = await started(h);
    let settles = 0;

    const pending = h.executor
      .execute(request({ requestId: 'req-1' }))
      .then((value) => {
        settles += 1;
        return value;
      });
    advance(30);
    const outcome = await pending;

    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    server.send(successMessage('req-1', 'too late'));

    expect(settles).toBe(1);
    // Still the timeout: the late result must not replace the settled outcome.
    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    // An unbound result has no session to report: absence must stay absence,
    // not become an empty string.
    const late = h.logs().find((line) => line.msg === 'late result discarded');
    expect(late).toBeDefined();
    expect(late).not.toHaveProperty('sessionId');
    await h.executor.close();
  });

  test('takes the backend ceiling when it is below the portal ceiling', async () => {
    const h = harness({ timeoutMs: 1000 });
    const server = await started(h, 30);

    const pending = h.executor.execute(request({ requestId: 'req-1' }));
    advance(30);
    const outcome = await pending;

    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    const timeoutMs = requestMessages(server)[0]?.timeoutMs;
    expect(timeoutMs).toBeGreaterThan(0);
    expect(timeoutMs).toBeLessThanOrEqual(30);
    await h.executor.close();
  });

  test('keeps the portal ceiling when it is below the backend ceiling', async () => {
    const h = harness({ timeoutMs: 25 });
    const server = await started(h, 60_000);

    const pending = h.executor.execute(request({ requestId: 'req-1' }));
    advance(25);
    const outcome = await pending;

    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    const timeoutMs = requestMessages(server)[0]?.timeoutMs;
    expect(timeoutMs).toBeGreaterThan(0);
    expect(timeoutMs).toBeLessThanOrEqual(25);
    await h.executor.close();
  });

  test('a later server cannot extend an existing deadline', async () => {
    const lost = Promise.withResolvers<void>();
    const h = harness({
      timeoutMs: 5000,
      restartBackoffMs: 1,
      logger: createJsonLogger({
        sink: (line) => {
          if (parseFrame(line).msg === 'server process lost') lost.resolve();
        },
      }),
    });
    const first = await started(h, 100);

    const outcomePromise = h.executor.execute(request({ requestId: 'req-1' }));
    const firstTimeout = requestMessages(first)[0]?.timeoutMs;
    expect(firstTimeout).toBeGreaterThan(0);
    expect(firstTimeout).toBeLessThanOrEqual(100);

    first.crash();
    await first.handle.exited;
    await lost.promise;
    advance(1);
    const second = serverAt(h, 1);
    // A longer ceiling must not reopen the budget the Portal already promised:
    // the replay still gets what is left of the original deadline.
    second.send(readyMessage(60_000));

    const replay = requestMessages(second)[0];
    expect(replay?.replayCount).toBe(1);
    expect(replay?.timeoutMs).toBeGreaterThan(0);
    expect(replay?.timeoutMs).toBeLessThanOrEqual(100);

    second.send(successMessage('req-1', null));
    expect((await outcomePromise).ok).toBe(true);
    await h.executor.close();
  });

  test('does not deliver a buffered request whose deadline a shorter ceiling moved into the past', async () => {
    const h = harness({ timeoutMs: 5000 });
    const startPromise = h.executor.start();
    const server = serverAt(h, 0);

    const outcomePromise = h.executor.execute(request({ requestId: 'req-1' }));
    // Long enough that the 10ms ceiling below is already in the past.
    elapseWithoutRunningTimers(60);

    // The Server declares a ceiling far below the time this request already
    // spent buffered, so tightening the deadline leaves nothing to send.
    server.send(readyMessage(10));
    await startPromise;
    // Even a result arriving in the same turn must not turn the expiry into a
    // successful request.
    server.send(successMessage('req-1', 'done'));

    const outcome = await outcomePromise;

    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    expect(requestMessages(server)).toHaveLength(0);
    expect(
      h.logs().filter((line) => line.msg === 'request timed out'),
    ).toHaveLength(1);
    await h.executor.close();
  });

  test.each(resultsPastDeadline)(
    'a %s result that beats a delayed deadline timer settles as a timeout',
    async (_kind, message) => {
      const h = harness({ timeoutMs: 15 });
      const server = await started(h);

      const outcomePromise = h.executor.execute(
        request({ requestId: 'req-1', sessionId: 's1' }),
      );
      expect(requestIds(server)).toEqual(['req-1']);
      // Advance the clock without firing the overdue timer to model a blocked loop.
      elapseWithoutRunningTimers(40);
      server.send(message);

      // Only the timeout reaches the caller: no result, no Session change.
      const outcome = await outcomePromise;
      expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
      // If the overdue timer still fires, it must not end the request again.
      advance(15);
      const timedOut = h
        .logs()
        .filter((line) => line.msg === 'request timed out');
      expect(timedOut).toHaveLength(1);
      expect(timedOut[0]).toMatchObject({
        level: 'warn',
        requestId: 'req-1',
        sessionId: 's1',
        code: 'FRAMEWORK_TIMEOUT',
      });
      expect(h.logs().some((line) => line.msg === 'result received')).toBe(
        false,
      );
      expect(
        h.logs().find((line) => line.msg === 'late result discarded'),
      ).toMatchObject({ level: 'debug', requestId: 'req-1', sessionId: 's1' });
      // The Server already finished the request: there is nothing to cancel.
      expect(messagesOf(server).map((sent) => sent.type)).toEqual([
        'hello',
        'activate',
        'request',
      ]);
      await h.executor.close();
    },
  );

  test('a request timeoutMs tightens the deadline and cannot extend it', async () => {
    const h = harness({ timeoutMs: 5000 });
    const server = await started(h, 60_000);

    // Smaller than the ceiling: the caller's deadline wins, and the Server is
    // given the same budget so it rolls back at the same instant.
    const pending = h.executor.execute(
      request({ requestId: 'req-1', timeoutMs: 20 }),
    );
    advance(20);
    const outcome = await pending;
    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    const sent = requestMessages(server)[0]?.timeoutMs;
    expect(sent).toBeGreaterThan(0);
    expect(sent).toBeLessThanOrEqual(20);

    // Larger than the ceiling: the executor's own promise is unchanged.
    const second = h.executor.execute(
      request({ requestId: 'req-2', timeoutMs: 60_000 }),
    );
    const secondTimeout = requestMessages(server)[1]?.timeoutMs;
    expect(secondTimeout).toBeGreaterThan(20);
    expect(secondTimeout).toBeLessThanOrEqual(5000);
    await h.executor.cancel('req-2', 'TRANSPORT_CLOSED');
    await second;
    await h.executor.close();
  });
});

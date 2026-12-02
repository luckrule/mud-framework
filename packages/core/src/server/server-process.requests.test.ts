import { afterEach, beforeEach, describe, expect, jest, test } from 'bun:test';

import { createJsonLogger } from '../logging/json-logger.ts';
import { BusinessError } from '../shared/wire-codes.ts';
import type { StorageTransaction } from '../storage/types.ts';
import { isRecord, parseFrame } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import {
  echoRegistration,
  requestMessage,
  results,
  startServer as createServer,
} from '../testing/server-process.ts';

function startServer(options: Parameters<typeof createServer>[0] = {}) {
  const ready = Promise.withResolvers<void>();
  const waits = new Map<number, () => void>();
  const logWaits = new Set<{
    readonly code: string;
    readonly count: number;
    readonly resolve: () => void;
  }>();
  const entries: Record<string, unknown>[] = [];
  const logCounts = new Map<string, number>();
  let resultCount = 0;
  const transactions: Promise<unknown>[] = [];
  const backend = options.backend ?? new MemoryStorageBackend();
  const transaction = backend.transaction.bind(backend);
  backend.transaction = <T>(
    run: (tx: StorageTransaction) => Promise<T>,
  ): Promise<T> => {
    const pending = transaction(run);
    transactions.push(
      pending.then(
        () => undefined,
        () => undefined,
      ),
    );
    return pending;
  };
  const logger = createJsonLogger({
    sink: (line) => {
      const entry = parseFrame(line);
      entries.push(entry);
      if (typeof entry.code !== 'string') return;
      const count = (logCounts.get(entry.code) ?? 0) + 1;
      logCounts.set(entry.code, count);
      for (const wait of logWaits) {
        if (wait.code === entry.code && count >= wait.count) {
          logWaits.delete(wait);
          wait.resolve();
        }
      }
    },
  });
  const h = createServer({
    ...options,
    backend,
    logger,
    onPortalMessage: (raw) => {
      options.onPortalMessage?.(raw);
      if (!isRecord(raw)) return;
      if (raw.type === 'ready') ready.resolve();
      if (raw.type === 'result') {
        resultCount += 1;
        for (const [count, resolve] of waits) {
          if (resultCount >= count) {
            waits.delete(count);
            resolve();
          }
        }
      }
    },
  });
  return {
    ...h,
    ready: ready.promise,
    logs: () => [...entries],
    logged: (code: string, count = 1): Promise<void> =>
      (logCounts.get(code) ?? 0) >= count
        ? Promise.resolve()
        : new Promise((resolve) => logWaits.add({ code, count, resolve })),
    received: (count = 1): Promise<void> =>
      resultCount >= count
        ? Promise.resolve()
        : new Promise((resolve) => waits.set(count, resolve)),
    transactionsSettled: (): Promise<unknown[]> => Promise.all(transactions),
  };
}

describe('runServerProcess requests', () => {
  beforeEach(() => jest.useFakeTimers());
  afterEach(() => jest.useRealTimers());

  test('executes a request and answers with a result', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
    });
    // `startServer` already drove the handshake, so the Server is ready here.
    await harness.ready;

    harness.portal.send(requestMessage({ payload: 'ping' }));
    await harness.received();

    expect(results(harness.messages)).toEqual([
      { type: 'result', requestId: 'req-1', ok: true, result: 'ping' },
    ]);
    await harness.stop();
  });

  test('maps a thrown handler error to a failure result with its code', async () => {
    const harness = startServer({
      extensions: [
        {
          name: 'failures',
          register: (dispatcher) => {
            dispatcher.register(
              'explode',
              () => Promise.reject(new Error('business failure')),
              { access: 'public' },
            );
            dispatcher.register(
              'denied',
              () =>
                Promise.reject(
                  new BusinessError('BUSINESS_DENIED', 'not allowed'),
                ),
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'explode' }));
    harness.portal.send(
      requestMessage({ requestId: 'req-2', method: 'denied' }),
    );
    await harness.received(2);

    expect(results(harness.messages)).toEqual([
      {
        type: 'result',
        requestId: 'req-1',
        ok: false,
        error: { code: 'INTERNAL_ERROR', message: 'business failure' },
      },
      {
        type: 'result',
        requestId: 'req-2',
        ok: false,
        error: { code: 'BUSINESS_DENIED', message: 'not allowed' },
      },
    ]);
    await harness.stop();
  });

  test('maps an event overflow to INTERNAL_ERROR with the configured limit', async () => {
    const harness = startServer({
      maxEventsPerRequest: 2,
      extensions: [
        {
          name: 'events',
          register: (dispatcher) => {
            dispatcher.register(
              'spam',
              (ctx) => {
                ctx.emit('one', 1);
                ctx.emit('two', 2);
                ctx.emit('three', 3);
                return Promise.resolve('ok');
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'spam' }));
    await harness.received();

    const [outcome] = results(harness.messages);
    expect(outcome).toMatchObject({
      type: 'result',
      requestId: 'req-1',
      ok: false,
      error: { code: 'INTERNAL_ERROR' },
    });
    if (outcome === undefined || outcome.ok) {
      throw new Error('expected a failed result');
    }
    expect(outcome.error.message).toContain('at most 2 events');
    await harness.stop();
  });

  test('maps an unknown method to UNKNOWN_METHOD', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'missing' }));
    await harness.received();

    const [outcome] = results(harness.messages);
    expect(outcome).toMatchObject({
      ok: false,
      error: { code: 'UNKNOWN_METHOD' },
    });
    await harness.stop();
  });

  test('carries the session change a handler bound into the result message', async () => {
    const harness = startServer({
      extensions: [
        {
          name: 'auth',
          register: (dispatcher) => {
            dispatcher.register(
              'login',
              async (ctx) => {
                ctx.bindSession('session-1');
                return 'welcome';
              },
              { access: 'public', mayChangeSession: true },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'login' }));
    await harness.received();

    expect(results(harness.messages)).toEqual([
      {
        type: 'result',
        requestId: 'req-1',
        ok: true,
        result: 'welcome',
        sessionChange: { type: 'bind', sessionId: 'session-1' },
      },
    ]);
    await harness.stop();
  });

  test('omits the session change from the result when the handler changes nothing', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
    });
    await harness.ready;

    harness.portal.send(requestMessage());
    await harness.received();

    expect(results(harness.messages)).toEqual([
      {
        type: 'result',
        requestId: 'req-1',
        ok: true,
        result: 'hi',
      },
    ]);
    // `DispatcherExecutor` omits the key entirely for an unbound success, so
    // "absent" is literally what "unbound" looks like in the result.
    // `toBeUndefined` would also pass on a present-but-undefined key, i.e. on
    // the shape this asserts against, so the assertion is on the key's
    // presence.
    const raw = harness.messages.find(
      (message) => isRecord(message) && message.type === 'result',
    );
    if (!isRecord(raw)) {
      throw new Error('expected a raw result message');
    }
    expect(raw).not.toHaveProperty('sessionChange');
    await harness.stop();
  });

  test('maps a request timeout to FRAMEWORK_TIMEOUT', async () => {
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const harness = startServer({
      timeoutMs: 10,
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async () => {
                entered.resolve();
                await gate.promise;
                return 'late';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'slow' }));
    await entered.promise;
    jest.advanceTimersByTime(10);
    await harness.received();

    const [outcome] = results(harness.messages);
    expect(outcome).toMatchObject({
      ok: false,
      error: { code: 'FRAMEWORK_TIMEOUT' },
    });
    // Let the abandoned handler settle before closing the backend.
    gate.resolve();
    await harness.transactionsSettled();
    await harness.stop();
  });

  test('ignores a request that arrives before hello', async () => {
    // Nothing can run before `ready`, and a Portal that delivers
    // early is out of protocol. The fault is logged instead of
    // silently tolerated.
    const harness = startServer({
      autoHandshake: false,
      extensions: [{ name: 'echo', register: echoRegistration }],
    });

    harness.portal.send(requestMessage());
    await harness.logged('REQUEST_BEFORE_READY');

    expect(results(harness.messages)).toEqual([]);
    const warnings = harness
      .logs()
      .filter((line) => line.code === 'REQUEST_BEFORE_READY');
    expect(warnings).toHaveLength(1);
    await harness.stop();
  });

  test('logs REQUEST_BEFORE_READY once, not once per request', async () => {
    // The timing fault stays diagnosable without letting the log volume track
    // the request rate.
    const harness = startServer({
      autoHandshake: false,
      extensions: [{ name: 'echo', register: echoRegistration }],
    });

    for (let index = 0; index < 5; index += 1) {
      harness.portal.send(requestMessage({ requestId: `req-${index}` }));
    }
    await harness.logged('REQUEST_BEFORE_READY');

    expect(results(harness.messages)).toEqual([]);
    const warnings = harness
      .logs()
      .filter((line) => line.code === 'REQUEST_BEFORE_READY');
    expect(warnings).toHaveLength(1);
    await harness.stop();
  });

  test('starts executing requests once ready, without a second warning', async () => {
    const harness = startServer({
      autoHandshake: false,
      extensions: [{ name: 'echo', register: echoRegistration }],
    });

    harness.portal.send(requestMessage({ requestId: 'req-1' }));
    await harness.logged('REQUEST_BEFORE_READY');
    harness.portal.send({ type: 'hello' });
    harness.portal.send({ type: 'activate' });
    await harness.ready;
    harness.portal.send(requestMessage({ requestId: 'req-2' }));
    await harness.received();

    expect(results(harness.messages)).toEqual([
      { type: 'result', requestId: 'req-2', ok: true, result: 'hi' },
    ]);
    const warnings = harness
      .logs()
      .filter((line) => line.code === 'REQUEST_BEFORE_READY');
    expect(warnings).toHaveLength(1);
    await harness.stop();
  });

  test('runs a duplicated request id only once', async () => {
    let calls = 0;
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const harness = startServer({
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async () => {
                calls += 1;
                entered.resolve();
                await gate.promise;
                return 'done';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'slow', replayCount: 0 }));
    await entered.promise;
    harness.portal.send(requestMessage({ method: 'slow', replayCount: 1 }));
    await harness.logged('DUPLICATE_REQUEST');
    gate.resolve();
    await harness.received();

    expect(calls).toBe(1);
    expect(results(harness.messages)).toHaveLength(1);
    const duplicates = harness
      .logs()
      .filter((line) => line.code === 'DUPLICATE_REQUEST');
    expect(duplicates).toHaveLength(1);
    expect(duplicates[0]?.replayCount).toBe(1);
    await harness.stop();
  });

  test('logs DUPLICATE_REQUEST once per request id, not once per replay', async () => {
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const harness = startServer({
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async () => {
                entered.resolve();
                await gate.promise;
                return 'done';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'slow', replayCount: 0 }));
    await entered.promise;
    for (let replayCount = 1; replayCount <= 5; replayCount += 1) {
      harness.portal.send(requestMessage({ method: 'slow', replayCount }));
    }
    await harness.logged('DUPLICATE_REQUEST');
    gate.resolve();
    await harness.received();

    const duplicates = harness
      .logs()
      .filter((line) => line.code === 'DUPLICATE_REQUEST');
    expect(duplicates).toHaveLength(1);
    await harness.stop();
  });

  test('logs each duplicate id once across two replay rounds with 101 requests in flight', async () => {
    const requestIds = Array.from(
      { length: 101 },
      (_, index) => `req-${index}`,
    );
    const calls: string[] = [];
    const allEntered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const harness = startServer({
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async (ctx) => {
                calls.push(ctx.requestId);
                if (calls.length === requestIds.length) allEntered.resolve();
                await gate.promise;
                return 'done';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    for (const requestId of requestIds) {
      harness.portal.send(
        requestMessage({
          requestId,
          connectionId: `connection-${requestId}`,
          method: 'slow',
        }),
      );
    }
    await allEntered.promise;
    for (const replayCount of [1, 2]) {
      for (const requestId of requestIds) {
        harness.portal.send(
          requestMessage({
            requestId,
            connectionId: `connection-${requestId}`,
            method: 'slow',
            replayCount,
          }),
        );
      }
    }
    await harness.logged('DUPLICATE_REQUEST', requestIds.length);
    gate.resolve();
    await harness.received(requestIds.length);
    await harness.transactionsSettled();
    await harness.stop();

    const duplicates = harness
      .logs()
      .filter((line) => line.code === 'DUPLICATE_REQUEST');
    expect(duplicates).toHaveLength(101);
    for (const requestId of requestIds) {
      expect(
        duplicates.find((line) => line.requestId === requestId),
      ).toMatchObject({
        level: 'warn',
        requestId,
        connectionId: `connection-${requestId}`,
        clientRequestId: 'client-1',
        extension: 'slow',
        replayCount: 1,
        reason: 'request is already in flight',
      });
    }
    expect(calls.toSorted()).toEqual(requestIds.toSorted());
    expect(
      results(harness.messages)
        .map((message) => message.requestId)
        .toSorted(),
    ).toEqual(requestIds.toSorted());
  });

  test('logs DUPLICATE_REQUEST again after the id went terminal', async () => {
    let calls = 0;
    let entered = Promise.withResolvers<void>();
    let gate = Promise.withResolvers<void>();
    const harness = startServer({
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async () => {
                calls += 1;
                entered.resolve();
                await gate.promise;
                return 'done';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage({ method: 'slow', replayCount: 0 }));
    await entered.promise;
    harness.portal.send(requestMessage({ method: 'slow', replayCount: 1 }));
    await harness.logged('DUPLICATE_REQUEST');
    gate.resolve();
    await harness.received();

    entered = Promise.withResolvers<void>();
    gate = Promise.withResolvers<void>();
    harness.portal.send(requestMessage({ method: 'slow', replayCount: 2 }));
    await entered.promise;
    harness.portal.send(requestMessage({ method: 'slow', replayCount: 3 }));
    await harness.logged('DUPLICATE_REQUEST', 2);
    gate.resolve();
    await harness.received(2);

    const duplicates = harness
      .logs()
      .filter((line) => line.code === 'DUPLICATE_REQUEST');
    expect(duplicates).toHaveLength(2);
    expect(duplicates).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ requestId: 'req-1', replayCount: 1 }),
        expect.objectContaining({ requestId: 'req-1', replayCount: 3 }),
      ]),
    );
    expect(calls).toBe(2);
    expect(results(harness.messages)).toHaveLength(2);
    await harness.stop();
  });
});

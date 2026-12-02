import { afterEach, beforeEach, describe, expect, jest, test } from 'bun:test';

import { createJsonLogger } from '../logging/json-logger.ts';
import type { StorageTransaction } from '../storage/types.ts';
import { isRecord, parseFrame } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import {
  requestMessage,
  results,
  startServer as createServer,
} from '../testing/server-process.ts';

function startServer(options: Parameters<typeof createServer>[0] = {}) {
  const ready = Promise.withResolvers<void>();
  const replied = Promise.withResolvers<void>();
  const entries: Record<string, unknown>[] = [];
  const waits = new Map<string, () => void>();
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
  const h = createServer({
    ...options,
    backend,
    logger: createJsonLogger({
      sink: (line) => {
        const entry = parseFrame(line);
        entries.push(entry);
        if (typeof entry.msg === 'string') waits.get(entry.msg)?.();
      },
    }),
    onPortalMessage: (raw) => {
      options.onPortalMessage?.(raw);
      if (!isRecord(raw)) return;
      if (raw.type === 'ready') ready.resolve();
      if (raw.type === 'result') replied.resolve();
    },
  });
  return {
    ...h,
    ready: ready.promise,
    replied: replied.promise,
    logs: () => [...entries],
    logged: (message: string): Promise<void> =>
      entries.some((entry) => entry.msg === message)
        ? Promise.resolve()
        : new Promise((resolve) => waits.set(message, resolve)),
    transactionsSettled: (): Promise<unknown[]> => Promise.all(transactions),
  };
}

describe('runServerProcess cancel', () => {
  beforeEach(() => jest.useFakeTimers());
  afterEach(() => jest.useRealTimers());

  test('skips a handler when the cancel arrives in the same delivery batch', async () => {
    let calls = 0;
    const harness = startServer({
      extensions: [
        {
          name: 'echo',
          register: (dispatcher) => {
            dispatcher.register(
              'echo',
              (_ctx, payload) => {
                calls += 1;
                return Promise.resolve(payload);
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await harness.ready;

    harness.portal.send(requestMessage());
    harness.portal.send({
      type: 'cancel',
      requestId: 'req-1',
      code: 'FRAMEWORK_TIMEOUT',
    });
    await harness.logged('cancelled request skipped');

    expect(calls).toBe(0);
    expect(results(harness.messages)).toEqual([]);
    await harness.stop();
  });

  test('does not answer a request cancelled while it runs', async () => {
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

    harness.portal.send(requestMessage({ method: 'slow' }));
    await entered.promise;
    harness.portal.send({
      type: 'cancel',
      requestId: 'req-1',
      code: 'FRAMEWORK_TIMEOUT',
    });
    await harness.logged('cancel applied to a running handler');
    gate.resolve();
    await harness.transactionsSettled();

    // Portal already settled the id when it sent the cancel; a late result
    // could be mistaken for the answer to a replay of the same id.
    expect(calls).toBe(1);
    expect(results(harness.messages)).toEqual([]);
    await harness.stop();
  });

  test('rolls back the writes of a request cancelled while it runs', async () => {
    // The regression this covers: the cancel only muted the result, so the
    // transaction still committed and the Portal's FRAMEWORK_TIMEOUT was a lie.
    let lateWriteError = '';
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const backend = new MemoryStorageBackend();
    const harness = startServer({
      backend,
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async (ctx) => {
                await ctx.storage.execute('INSERT 1');
                entered.resolve();
                await gate.promise;
                try {
                  await ctx.storage.execute('INSERT 2');
                  lateWriteError = 'write was accepted';
                } catch (error) {
                  lateWriteError =
                    error instanceof Error ? error.message : String(error);
                }
                return 'done';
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
    harness.portal.send({
      type: 'cancel',
      requestId: 'req-1',
      code: 'FRAMEWORK_TIMEOUT',
    });
    await harness.logged('cancel applied to a running handler');
    gate.resolve();
    await harness.transactionsSettled();

    const stats = backend.stats();
    expect(stats.committed).toBe(0);
    expect(stats.rolledBack).toBeGreaterThanOrEqual(1);
    expect(lateWriteError).toMatch(/expired/);
    expect(results(harness.messages)).toEqual([]);
    const applied = harness
      .logs()
      .filter((line) => line.msg === 'cancel applied to a running handler');
    expect(applied).toHaveLength(1);
    expect(applied[0]).toMatchObject({
      level: 'warn',
      code: 'FRAMEWORK_TIMEOUT',
      requestId: 'req-1',
    });
    await harness.stop();
  });

  test('honours the request timeoutMs instead of the configured ceiling', async () => {
    // The regression this covers: Portal settled at 10ms, the Server kept going
    // for 60ms and committed, so the player saw a failure for a state change
    // that happened.
    const backend = new MemoryStorageBackend();
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<void>();
    const harness = startServer({
      backend,
      timeoutMs: 5000,
      extensions: [
        {
          name: 'slow',
          register: (dispatcher) => {
            dispatcher.register(
              'slow',
              async (ctx) => {
                await ctx.storage.execute('INSERT 1');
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

    harness.portal.send(requestMessage({ method: 'slow', timeoutMs: 10 }));
    await entered.promise;
    jest.advanceTimersByTime(10);
    await harness.replied;

    const [outcome] = results(harness.messages);
    expect(outcome).toMatchObject({
      ok: false,
      error: { code: 'FRAMEWORK_TIMEOUT' },
    });
    // Let the abandoned handler settle so the rollback is observable.
    gate.resolve();
    await harness.transactionsSettled();
    const stats = backend.stats();
    expect(stats.committed).toBe(0);
    expect(stats.rolledBack).toBeGreaterThanOrEqual(1);
    await harness.stop();
  });

  test('a request timeoutMs larger than the configuration does not extend it', async () => {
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

    // 5000ms on the wire, 10ms configured: the Server's own ceiling wins.
    harness.portal.send(requestMessage({ method: 'slow', timeoutMs: 5000 }));
    await entered.promise;
    jest.advanceTimersByTime(10);
    await harness.replied;

    const [outcome] = results(harness.messages);
    expect(outcome).toMatchObject({
      ok: false,
      error: { code: 'FRAMEWORK_TIMEOUT' },
    });
    gate.resolve();
    await harness.transactionsSettled();
    await harness.stop();
  });
});

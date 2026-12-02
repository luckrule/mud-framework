import { describe, expect, test } from 'bun:test';

import { rejectionOf } from 'mud-framework-test-support';

import { MemoryStorageBackend } from './memory-backend.ts';

describe('MemoryStorageBackend', () => {
  test('declares honest defaults, overridable per test', () => {
    expect(new MemoryStorageBackend().capabilities()).toEqual({
      transactions: 'full',
      concurrency: 'pooled',
      snapshotRead: true,
      uniqueConstraint: false,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    });

    const declared = new MemoryStorageBackend({
      capabilities: { concurrency: 'single', maxTransactionDurationMs: 25 },
    }).capabilities();
    expect(declared).toMatchObject({
      concurrency: 'single',
      maxTransactionDurationMs: 25,
      transactions: 'full',
    });
  });

  test('counts commits and rollbacks', async () => {
    const backend = new MemoryStorageBackend();

    expect(await backend.transaction(async () => 'ok')).toBe('ok');
    const error = await rejectionOf(
      backend.transaction(async () => {
        throw new Error('boom');
      }),
    );

    expect(error.message).toBe('boom');
    expect(backend.stats()).toEqual({ committed: 1, rolledBack: 1 });
  });

  test('routes query and execute through the injected handler', async () => {
    const calls: { sql: string; params: readonly unknown[] }[] = [];
    const backend = new MemoryStorageBackend({
      handler: (sql, params) => {
        calls.push({ sql, params });
        return [{ value: 42 }];
      },
    });

    const rows = await backend.transaction(async (tx) => {
      const found = await tx.query<{ value: number }>('SELECT 42');
      await tx.execute('INSERT 7', [7]);
      return found;
    });

    expect(rows).toEqual([{ value: 42 }]);
    expect(calls).toEqual([
      { sql: 'SELECT 42', params: [] },
      { sql: 'INSERT 7', params: [7] },
    ]);
  });

  test('serializes transactions when concurrency is single', async () => {
    const backend = new MemoryStorageBackend({
      capabilities: { concurrency: 'single' },
    });
    let active = 0;
    let peak = 0;
    const gates = [
      Promise.withResolvers<void>(),
      Promise.withResolvers<void>(),
      Promise.withResolvers<void>(),
    ] as const;
    const started = [
      Promise.withResolvers<void>(),
      Promise.withResolvers<void>(),
      Promise.withResolvers<void>(),
    ] as const;
    const body = async (index: 0 | 1 | 2): Promise<void> => {
      active += 1;
      peak = Math.max(peak, active);
      started[index].resolve();
      await gates[index].promise;
      active -= 1;
    };

    const transactions = [
      backend.transaction(() => body(0)),
      backend.transaction(() => body(1)),
      backend.transaction(() => body(2)),
    ];

    await started[0].promise;
    expect(active).toBe(1);
    gates[0].resolve();
    await started[1].promise;
    expect(active).toBe(1);
    gates[1].resolve();
    await started[2].promise;
    expect(active).toBe(1);
    gates[2].resolve();
    await Promise.all(transactions);

    expect(peak).toBe(1);
    expect(backend.stats().committed).toBe(3);
  });
});

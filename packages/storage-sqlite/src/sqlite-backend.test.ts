import { describe, expect, test } from 'bun:test';

import { createJsonLogger } from 'mud-framework-core';
import type { StorageTransaction } from 'mud-framework-core';
import {
  deferred,
  parseJsonLine,
  rejectionOf,
  throwingLogger,
} from 'mud-framework-test-support';

import { SqliteBackend } from './sqlite-backend.ts';
import type { SqliteBackendOptions } from './sqlite-backend.ts';

/** JSON logger writing into an array, so emitted events can be asserted. */
function captureLogger(): {
  logger: ReturnType<typeof createJsonLogger>;
  entries: () => Record<string, unknown>[];
} {
  const lines: string[] = [];
  const logger = createJsonLogger({
    sink: (line) => {
      lines.push(line);
    },
  });
  return {
    logger,
    entries: () => lines.map((line) => parseJsonLine(line, 'log line')),
  };
}

function errorCode(error: Error): string | undefined {
  if ('code' in error && typeof error.code === 'string') {
    return error.code;
  }
  return undefined;
}

describe('SqliteBackend', () => {
  test('declares full transactions on a single connection', async () => {
    const backend = SqliteBackend.open();
    try {
      expect(backend.capabilities()).toEqual({
        transactions: 'full',
        concurrency: 'single',
        snapshotRead: true,
        uniqueConstraint: true,
        maxTransactionDurationMs: Number.POSITIVE_INFINITY,
      });
    } finally {
      await backend.close();
    }
  });

  test.each(['delete', '', 'WAL', null, 0])(
    'rejects invalid journalMode %p before opening the database',
    (value) => {
      // The assertion models JavaScript callers that bypass the literal union.
      const journalMode = value as SqliteBackendOptions['journalMode'];
      // A directory must not mask a configuration error with an open failure.
      const open = () =>
        SqliteBackend.open({ filename: import.meta.dir, journalMode });
      expect(open).toThrow(RangeError);
      expect(open).toThrow(/journalMode/);
    },
  );

  test('accepts an explicit memory journalMode', async () => {
    const backend = SqliteBackend.open({ journalMode: 'memory' });
    try {
      const journal = await backend.transaction((tx) =>
        tx.query<{ journal_mode: string }>('PRAGMA journal_mode'),
      );
      expect(journal).toEqual([{ journal_mode: 'memory' }]);
    } finally {
      await backend.close();
    }
  });

  test('reports the configured transaction ceiling', async () => {
    const backend = SqliteBackend.open({ maxTransactionDurationMs: 250 });
    try {
      expect(backend.capabilities().maxTransactionDurationMs).toBe(250);
    } finally {
      await backend.close();
    }
  });

  test('creates, inserts and reads rows', async () => {
    const backend = SqliteBackend.open();
    try {
      const rows = await backend.transaction(async (tx) => {
        await tx.execute(
          'CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)',
        );
        await tx.execute('INSERT INTO items (id, name) VALUES (?, ?)', [
          1,
          'a',
        ]);
        await tx.execute('INSERT INTO items (id, name) VALUES (?, ?)', [
          2,
          'b',
        ]);
        return tx.query<{ id: number; name: string }>(
          'SELECT id, name FROM items ORDER BY id',
        );
      });

      expect(rows).toEqual([
        { id: 1, name: 'a' },
        { id: 2, name: 'b' },
      ]);
    } finally {
      await backend.close();
    }
  });

  test('reuses one SQL with varying bindings across transactions', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
        for (let i = 0; i < 8; i++) {
          await tx.execute('INSERT INTO t (id, v) VALUES (?, ?)', [
            i,
            `row-${i}`,
          ]);
        }
      });

      // The same statements run once per transaction: a reused statement must
      // rebind and re-execute cleanly instead of returning stale rows.
      for (let round = 0; round < 8; round++) {
        const rows = await backend.transaction((tx) =>
          tx.query<{ id: number; v: string }>(
            'SELECT id, v FROM t WHERE id = ?',
            [round],
          ),
        );
        expect(rows).toEqual([{ id: round, v: `row-${round}` }]);
      }

      const inserted = await backend.transaction((tx) =>
        tx.query<{ id: number }>('SELECT id FROM t ORDER BY id'),
      );
      expect(inserted).toHaveLength(8);
    } finally {
      await backend.close();
    }
  });

  test('stays correct when many distinct SQL statements are used', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v INTEGER)');
        await tx.execute('INSERT INTO t (v) VALUES (7)');

        const sums: number[] = [];
        for (let i = 0; i < 400; i++) {
          const rows = await tx.query<{ sum: number }>(
            `SELECT v + ${i} AS sum FROM t`,
          );
          sums.push(rows[0].sum);
        }
        const expected: number[] = [];
        for (let i = 0; i < 400; i++) {
          expected.push(7 + i);
        }
        expect(sums).toEqual(expected);

        // The earliest SQL has long left the working set; repeating it must
        // still return the right rows.
        const again = await tx.query<{ sum: number }>(
          'SELECT v + 0 AS sum FROM t',
        );
        expect(again).toEqual([{ sum: 7 }]);
      });
    } finally {
      await backend.close();
    }
  });

  test('a parameterized query with params omitted rejects instead of returning stale rows', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
        await tx.execute('INSERT INTO t (id, v) VALUES (?, ?)', [1, 'a']);
        await tx.execute('INSERT INTO t (id, v) VALUES (?, ?)', [2, 'b']);
      });

      // The first call binds the cached statement with a real parameter.
      const bound = await backend.transaction((tx) =>
        tx.query<{ id: number; v: string }>(
          'SELECT id, v FROM t WHERE id = ?',
          [1],
        ),
      );
      expect(bound).toEqual([{ id: 1, v: 'a' }]);

      // The same SQL without params: Bun reuses the cached statement's
      // previous bindings and would silently return row 1 again, so the guard
      // must reject the call instead.
      const error = await rejectionOf(
        backend.transaction((tx) =>
          tx.query<{ id: number; v: string }>(
            'SELECT id, v FROM t WHERE id = ?',
          ),
        ),
      );
      expect(error).toBeInstanceOf(TypeError);
      expect(error.message).toMatch(/binding/);
    } finally {
      await backend.close();
    }
  });

  test('a query that failed to prepare succeeds once its table exists', async () => {
    const backend = SqliteBackend.open();
    try {
      const error = await rejectionOf(
        backend.transaction((tx) => tx.query('SELECT v FROM t')),
      );
      expect(error.message).toMatch(/no such table/i);

      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v TEXT)');
        await tx.execute("INSERT INTO t (v) VALUES ('kept')");
      });

      const rows = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );
      expect(rows).toEqual([{ v: 'kept' }]);
    } finally {
      await backend.close();
    }
  });

  test('a cached query remains usable after an execution failure', async () => {
    const backend = SqliteBackend.open();
    const sql = 'SELECT abs(?) AS v';
    try {
      const first = await backend.transaction((tx) =>
        tx.query<{ v: number }>(sql, [1n]),
      );
      expect(first).toEqual([{ v: 1 }]);

      // The warmed SQL and valid binding count rule out a prepare or guard
      // failure: abs cannot represent the positive counterpart of this int64.
      const error = await rejectionOf(
        backend.transaction((tx) =>
          tx.query<{ v: number }>(sql, [-9223372036854775808n]),
        ),
      );
      expect(error.message).toMatch(/integer overflow/i);

      const reused = await backend.transaction((tx) =>
        tx.query<{ v: number }>(sql, [2n]),
      );
      expect(reused).toEqual([{ v: 2 }]);
    } finally {
      await backend.close();
    }
  });

  test('a statement cached by a successful query stays correct for later reuse', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
        await tx.execute("INSERT INTO t (id, v) VALUES (1, 'first')");
      });

      // The query succeeds, so its statement stays in the cache.
      const first = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );
      expect(first).toEqual([{ v: 'first' }]);

      // A later transaction reuses the cached statement against changed data.
      await backend.transaction(async (tx) => {
        await tx.execute("UPDATE t SET v = 'second'");
      });
      const second = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );
      expect(second).toEqual([{ v: 'second' }]);
    } finally {
      await backend.close();
    }
  });

  test('close drains cleanly with a warm statement cache', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v TEXT)');
        await tx.execute("INSERT INTO t (v) VALUES ('x')");
      });
      await backend.transaction((tx) => tx.query('SELECT v FROM t'));

      await backend.close();

      expect(() => backend.capabilities()).toThrow(/closed/);
    } finally {
      await backend.close();
    }
  });

  test('commits when the handler returns', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v TEXT)');
      });

      await backend.transaction(async (tx) => {
        await tx.execute("INSERT INTO t (v) VALUES ('kept')");
      });

      const rows = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );

      expect(rows).toEqual([{ v: 'kept' }]);
    } finally {
      await backend.close();
    }
  });

  test('rolls back when the handler throws', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v TEXT)');
      });

      const error = await rejectionOf(
        backend.transaction(async (tx) => {
          await tx.execute("INSERT INTO t (v) VALUES ('dropped')");
          throw new Error('boom');
        }),
      );

      const rows = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );

      expect(error.message).toBe('boom');
      expect(rows).toEqual([]);
    } finally {
      await backend.close();
    }
  });

  test.each(['commit', 'rollback'])(
    'a facade from a %s cannot access a later transaction',
    async (outcome) => {
      const backend = SqliteBackend.open();
      const saved = deferred<StorageTransaction>();
      try {
        await backend.transaction((tx) =>
          tx.execute('CREATE TABLE t (v TEXT)'),
        );
        const first = backend.transaction(async (tx) => {
          saved.resolve(tx);
          if (outcome === 'rollback') {
            throw new Error('first transaction failed');
          }
        });
        if (outcome === 'rollback') {
          expect((await rejectionOf(first)).message).toBe(
            'first transaction failed',
          );
        } else {
          await first;
        }
        const stale = await saved.promise;

        const { accesses: attempts, rows: actualRows } =
          await backend.transaction(async (tx) => {
            await tx.execute("INSERT INTO t (v) VALUES ('second')");
            const accesses = await Promise.allSettled([
              Promise.resolve().then(() =>
                stale.execute("INSERT INTO t (v) VALUES ('stale')"),
              ),
              Promise.resolve().then(() => stale.query('SELECT v FROM t')),
            ]);
            const rows = await tx.query<{ v: string }>('SELECT v FROM t');
            return { accesses, rows };
          });

        expect(attempts.map((access) => access.status)).toEqual([
          'rejected',
          'rejected',
        ]);
        expect(actualRows).toEqual([{ v: 'second' }]);
      } finally {
        await backend.close();
      }
    },
  );

  test('serializes transactions instead of interleaving them', async () => {
    const gate = deferred<void>();
    const backend = SqliteBackend.open();
    try {
      const events: string[] = [];
      const firstStarted = deferred<void>();

      const first = backend.transaction(async (tx) => {
        events.push('first:start');
        firstStarted.resolve();
        await gate.promise;
        await tx.execute('CREATE TABLE t (v TEXT)');
        events.push('first:end');
      });
      const second = backend.transaction(async (tx) => {
        events.push('second:start');
        await tx.execute("INSERT INTO t (v) VALUES ('second')");
        events.push('second:end');
      });

      await firstStarted.promise;
      // The second handler is queued behind the first, so it must not have run
      // even though the first is parked on an await.
      expect(events).toEqual(['first:start']);

      gate.resolve();
      await Promise.all([first, second]);

      expect(events).toEqual([
        'first:start',
        'first:end',
        'second:start',
        'second:end',
      ]);
    } finally {
      gate.resolve();
      await backend.close();
    }
  });

  test('a rollback does not erase a concurrent transaction', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE t (v TEXT)');
      });

      const failing = backend.transaction(async (tx) => {
        await tx.execute("INSERT INTO t (v) VALUES ('rolled-back')");
        throw new Error('boom');
      });
      const succeeding = backend.transaction(async (tx) => {
        await tx.execute("INSERT INTO t (v) VALUES ('committed')");
      });

      const outcomes = await Promise.allSettled([failing, succeeding]);
      const rows = await backend.transaction((tx) =>
        tx.query<{ v: string }>('SELECT v FROM t'),
      );

      expect(outcomes.map((outcome) => outcome.status)).toEqual([
        'rejected',
        'fulfilled',
      ]);
      expect(rows).toEqual([{ v: 'committed' }]);
    } finally {
      await backend.close();
    }
  });

  test('close is idempotent and every caller observes the same result', async () => {
    const backend = SqliteBackend.open();
    try {
      const first = backend.close();
      const second = backend.close();

      expect(second).toBe(first);
      await first;
      await second;
      expect(() => backend.capabilities()).toThrow(/closed/);
    } finally {
      await backend.close();
    }
  });

  test('rejects every call after close', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.close();

      expect(() => backend.capabilities()).toThrow(/closed/);
      expect(() => backend.transaction(async () => undefined)).toThrow(
        /closed/,
      );
    } finally {
      await backend.close();
    }
  });

  test('applies the pragmas it was opened with', async () => {
    const backend = SqliteBackend.open({ busyTimeoutMs: 1234 });
    try {
      const journal = await backend.transaction((tx) =>
        tx.query<{ journal_mode: string }>('PRAGMA journal_mode'),
      );
      const timeout = await backend.transaction((tx) =>
        tx.query<{ timeout: number }>('PRAGMA busy_timeout'),
      );
      const foreignKeys = await backend.transaction((tx) =>
        tx.query<{ foreign_keys: number }>('PRAGMA foreign_keys'),
      );

      // An in-memory database cannot use WAL; SQLite reports `memory`.
      expect(journal).toEqual([{ journal_mode: 'memory' }]);
      expect(timeout).toEqual([{ timeout: 1234 }]);
      expect(foreignKeys).toEqual([{ foreign_keys: 1 }]);
    } finally {
      await backend.close();
    }
  });

  test('surfaces unique constraint violations with a code', async () => {
    const backend = SqliteBackend.open();
    try {
      await backend.transaction(async (tx) => {
        await tx.execute('CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)');
        await tx.execute('INSERT INTO u (id, name) VALUES (1, ?)', ['first']);
      });

      const error = await rejectionOf(
        backend.transaction(async (tx) => {
          await tx.execute('INSERT INTO u (id, name) VALUES (1, ?)', [
            'second',
          ]);
        }),
      );

      expect(error.message).toMatch(/UNIQUE/i);
      expect(errorCode(error)?.startsWith('SQLITE_CONSTRAINT')).toBe(true);
    } finally {
      await backend.close();
    }
  });

  test('logs a PRAGMA verification failure with expected and actual values', () => {
    const { logger, entries } = captureLogger();

    // An in-memory database cannot use WAL, so the readback disagrees.
    expect(() =>
      SqliteBackend.open({ filename: ':memory:', journalMode: 'wal', logger }),
    ).toThrow(/journal_mode/);

    const failures = entries().filter(
      (entry) => entry.msg === 'PRAGMA verification failed',
    );
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatchObject({
      level: 'error',
      backend: 'sqlite',
      pragma: 'journal_mode',
      expected: 'wal',
      actual: 'memory',
    });
  });

  test('logs a failed ROLLBACK and the reason the backend went unusable', async () => {
    const { logger, entries } = captureLogger();
    const backend = SqliteBackend.open({ logger });
    try {
      await rejectionOf(
        backend.transaction(async (tx) => {
          await tx.execute('CREATE TABLE t (v TEXT)');
          // Committing behind the backend's back makes its ROLLBACK fail.
          await tx.execute('COMMIT');
          throw new Error('handler failed after the commit');
        }),
      );

      const failures = entries().filter(
        (entry) => entry.msg === 'ROLLBACK failed; backend marked unusable',
      );
      expect(failures).toHaveLength(1);
      expect(failures[0]).toMatchObject({ level: 'error', backend: 'sqlite' });
      expect(String(failures[0]?.unusableReason)).toMatch(/rollback failed/);
      expect(() => backend.transaction(async () => undefined)).toThrow(
        /unusable/,
      );
    } finally {
      await backend.close();
    }
  });

  test('keeps the PRAGMA failure when the injected logger throws', () => {
    // The log sits before the throw that reports the same failure. A logger
    // throw must not replace the startup error with the logger's own error.
    expect(() =>
      SqliteBackend.open({
        filename: ':memory:',
        journalMode: 'wal',
        logger: throwingLogger(),
      }),
    ).toThrow(/journal_mode/);
  });
});

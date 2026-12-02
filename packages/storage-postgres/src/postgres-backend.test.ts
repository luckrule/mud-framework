import { drainMicrotasks } from 'bun:jsc';
import { describe, expect, jest, spyOn, test } from 'bun:test';
import { SQL } from 'bun';
import type { TransactionSQL } from 'bun';

import { createJsonLogger } from 'mud-framework-core';
import type { StorageTransaction } from 'mud-framework-core';
import {
  deferred,
  parseJsonLine,
  rejectionOf,
  storageBackendContract,
  withDeadline,
} from 'mud-framework-test-support';

import { PostgresBackend } from './index.ts';
import type {
  PostgresBackendOptions,
  PostgresConnectOptions,
} from './index.ts';

const postgresUrl = process.env.MUD_TEST_POSTGRES_URL;

async function dropTables(tables: readonly string[]): Promise<void> {
  const cleanup = PostgresBackend.open({ url: postgresUrl });
  try {
    await cleanup.transaction((tx) =>
      tx.execute(`DROP TABLE IF EXISTS ${tables.join(', ')}`),
    );
  } finally {
    await cleanup.close();
  }
}

async function withTable<T>(
  run: (backend: PostgresBackend, table: string) => Promise<T>,
  options: PostgresBackendOptions = {},
): Promise<T> {
  const backend = PostgresBackend.open({ url: postgresUrl, ...options });
  const table = `mud_pg_${crypto.randomUUID().replaceAll('-', '')}`;
  let created = false;
  try {
    await backend.transaction((tx) =>
      tx.execute(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, name TEXT)`),
    );
    created = true;
    return await run(backend, table);
  } finally {
    try {
      if (created) {
        await dropTables([table]);
      }
    } finally {
      await backend.close();
    }
  }
}

function captureLogger(): {
  logger: ReturnType<typeof createJsonLogger>;
  entries: () => Record<string, unknown>[];
} {
  const lines: string[] = [];
  return {
    logger: createJsonLogger({ sink: (line) => lines.push(line) }),
    entries: () => lines.map((line) => parseJsonLine(line, 'log line')),
  };
}

function pendingCopy(backend: PostgresBackend, table: string) {
  const { sql } = backend as unknown as { readonly sql: SQL };
  const descriptor = Object.getOwnPropertyDescriptor(sql, 'begin');
  if (descriptor === undefined) throw new Error('SQL.begin must be observable');
  const begin = sql.begin.bind(sql);
  const restore = (): void => {
    Object.defineProperty(sql, 'begin', descriptor);
  };
  let scope: TransactionSQL | undefined;
  // COPY needs the driver's stream, but transaction admission and close stay public.
  Object.defineProperty(sql, 'begin', {
    ...descriptor,
    value: <T>(run: SQL.TransactionContextCallback<T>) =>
      begin((tx) => {
        restore();
        scope = tx;
        return run(tx);
      }),
  });
  const release = deferred<void>();
  // Do not implicitly await COPY startup before the database-state barrier.
  const running = Promise.resolve().then(() =>
    backend.transaction(async () => {
      if (scope === undefined) {
        throw new Error('the transaction scope was not captured');
      }
      const writer = scope
        .unsafe(`COPY ${table} (id) FROM STDIN`)
        .writable()
        .getWriter();
      void writer.closed.catch(() => undefined);
      const aborting = release.promise
        .then(() => writer.abort())
        .catch(() => undefined);
      try {
        await writer.write('1\n');
        // Withhold CopyDone until the test aborts or close terminates the stream.
        await writer.closed;
      } finally {
        release.resolve();
        await aborting;
      }
    }),
  );
  void running.then(restore, restore);
  const settled = Promise.allSettled([running]);
  return {
    running,
    settled,
    release: async (): Promise<void> => {
      release.resolve();
      await settled;
    },
  };
}

async function copyActivity(monitor: PostgresBackend, table: string) {
  const [activity] = await monitor.transaction((tx) =>
    tx.query<{
      pid: number;
      state: string;
      query: string;
      wait_event: string | null;
    }>(
      'SELECT pid, state, query, wait_event FROM pg_stat_activity WHERE datname = current_database() AND query = $1',
      [`COPY ${table} (id) FROM STDIN`],
    ),
  );
  return activity;
}

async function waitForCopyState(
  monitor: PostgresBackend,
  table: string,
  state: 'active' | 'closed',
): Promise<void> {
  const observer = new AbortController();
  try {
    await withDeadline(
      (async () => {
        while (!observer.signal.aborted) {
          const activity = await copyActivity(monitor, table);
          if (
            state === 'closed'
              ? activity === undefined
              : activity?.state === 'active' &&
                activity.wait_event === 'ClientRead'
          ) {
            return;
          }
        }
      })(),
      2000,
      `the COPY did not reach ${state} for ${table}`,
    );
  } finally {
    observer.abort();
  }
}

/** Accepts connections and never answers, so a connect stays pending. */
function silentServer() {
  const firstOpen = Promise.withResolvers<void>();
  let open = 0;
  const onAllClosed: (() => void)[] = [];
  const listener = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open: () => {
        open += 1;
        firstOpen.resolve();
      },
      data: () => undefined,
      close: () => {
        open -= 1;
        if (open === 0) {
          for (const resolve of onAllClosed.splice(0)) {
            resolve();
          }
        }
      },
    },
  });
  return {
    url: `postgresql://test@127.0.0.1:${listener.port}/test`,
    /** Resolves once the client has opened a connection. */
    firstOpen: firstOpen.promise,
    /** Resolves once no connection the client opened is still open. */
    allClosed: (): Promise<void> => {
      if (open === 0) {
        return Promise.resolve();
      }
      const closed = Promise.withResolvers<void>();
      onAllClosed.push(closed.resolve);
      return closed.promise;
    },
    stop: () => {
      listener.stop(true);
    },
  };
}

type ConnectOutcome =
  | { readonly status: 'resolved' }
  | { readonly status: 'rejected'; readonly error: unknown };

/** Connects and closes again, reporting only how the connect ended. */
async function connectOutcome(
  options: PostgresConnectOptions,
): Promise<ConnectOutcome> {
  let backend: PostgresBackend;
  try {
    backend = await PostgresBackend.connect(options);
  } catch (error) {
    return { status: 'rejected', error };
  }
  await backend.close();
  return { status: 'resolved' };
}

describe('PostgresBackend without a database', () => {
  const url = 'postgresql://test@127.0.0.1:1/test';

  test('declares the five PostgreSQL capabilities exactly', async () => {
    const backend = PostgresBackend.open({ url });
    try {
      expect(backend.capabilities()).toEqual({
        transactions: 'full',
        concurrency: 'pooled',
        snapshotRead: false,
        uniqueConstraint: true,
        maxTransactionDurationMs: Number.POSITIVE_INFINITY,
      });
    } finally {
      await backend.close();
    }
  });

  test('rejects unsupported close timeouts before opening a pool', async () => {
    for (const closeTimeoutSeconds of [
      -1,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      2 ** 31,
      Number.MAX_VALUE,
    ]) {
      let backend: PostgresBackend | undefined;
      try {
        expect(() => {
          backend = PostgresBackend.open({ url, closeTimeoutSeconds });
        }).toThrow(RangeError);
      } finally {
        // Cleanup must not mask a missing open() validation.
        await Promise.allSettled([
          Promise.resolve().then(() => backend?.close()),
        ]);
      }
    }
  });

  test('accepts supported close timeout boundaries without connecting', async () => {
    for (const closeTimeoutSeconds of [0, 2 ** 31 - 1]) {
      const backend = PostgresBackend.open({ url, closeTimeoutSeconds });
      expect(await backend.close()).toBeUndefined();
    }
  });

  test('close is idempotent and every caller receives the same Promise', async () => {
    const backend = PostgresBackend.open({ url });
    const first = backend.close();
    const second = backend.close();
    try {
      expect(second).toBe(first);
      await first;
      expect(backend.close()).toBe(first);
    } finally {
      await Promise.allSettled([first, second]);
    }
  });

  test('connect rejects with the reason of an aborted signal without connecting', async () => {
    const server = silentServer();
    try {
      const reason = new Error('stopped before the connect');

      const outcome = await Promise.race([
        connectOutcome({ url: server.url, signal: AbortSignal.abort(reason) }),
        server.firstOpen.then(() => 'reached the server' as const),
      ]);

      if (outcome === 'reached the server' || outcome.status !== 'rejected') {
        throw new Error('connect did not reject before reaching the server');
      }
      expect(outcome.error).toBe(reason);
    } finally {
      server.stop();
    }
  });

  test('connect rejects with the reason of an abort while the server is silent, and closes the pool', async () => {
    const server = silentServer();
    try {
      const controller = new AbortController();
      const connecting = connectOutcome({
        url: server.url,
        signal: controller.signal,
      });
      await withDeadline(
        server.firstOpen,
        1000,
        'connect did not reach the server',
      );

      const reason = new Error('stopped while connecting');
      controller.abort(reason);

      const outcome = await withDeadline(
        connecting,
        1000,
        'connect did not settle after abort',
      );
      if (outcome.status !== 'rejected') {
        throw new Error('connect did not reject after abort');
      }
      expect(outcome.error).toBe(reason);
      const poolClosed = server.allClosed().then(() => 'closed' as const);
      expect(
        await withDeadline(poolClosed, 1000, 'pool did not close after abort'),
      ).toBe('closed');
    } finally {
      server.stop();
    }
  });

  test('connect rejects when the server refuses the connection', async () => {
    expect(await connectOutcome({ url })).toMatchObject({
      status: 'rejected',
      error: { code: 'ERR_POSTGRES_CONNECTION_REFUSED' },
    });
  });
});

describe.skipIf(postgresUrl === undefined || postgresUrl === '')(
  'PostgresBackend',
  () => {
    storageBackendContract(
      'PostgresBackend',
      (tables) => ({
        backend: PostgresBackend.open({ url: postgresUrl, max: 2 }),
        cleanup: () => dropTables(tables),
      }),
      {
        capabilities: {
          transactions: 'full',
          concurrency: 'pooled',
          snapshotRead: false,
          uniqueConstraint: true,
          maxTransactionDurationMs: Number.POSITIVE_INFINITY,
        },
        placeholder: (position) => `$${position}`,
        closing: 'reject-handles',
        closeReturnsSamePromise: true,
        snapshotReadVerification: 'concurrent-writer',
        isUniqueViolation: (error) =>
          error instanceof SQL.PostgresError && error.errno === '23505',
        closeTimeoutMs: 1000,
      },
    );

    test('connect waits for a connection, and a later abort leaves the backend usable', async () => {
      const controller = new AbortController();
      const backend = await PostgresBackend.connect({
        url: postgresUrl,
        max: 1,
        signal: controller.signal,
      });
      try {
        controller.abort(new Error('the start already returned'));

        const rows = await backend.transaction((tx) =>
          tx.query<{ one: number }>('SELECT 1 AS one'),
        );

        expect(rows).toEqual([{ one: 1 }]);
      } finally {
        await backend.close();
      }
    });

    test('commits only after the handler returns, using READ COMMITTED', async () => {
      await withTable(async (backend, table) => {
        const observer = PostgresBackend.open({ url: postgresUrl });
        try {
          const result = await backend.transaction(async (tx) => {
            await tx.execute(
              `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
              [1, 'committed'],
            );
            const visible = await observer.transaction((other) =>
              other.query(`SELECT id FROM ${table}`),
            );
            expect(visible).toEqual([]);
            expect(
              await tx.query<{ transaction_isolation: string }>(
                'SHOW transaction_isolation',
              ),
            ).toEqual([{ transaction_isolation: 'read committed' }]);
            return 'handler result';
          });
          expect(result).toBe('handler result');
          expect(
            await observer.transaction((tx) =>
              tx.query(`SELECT id, name FROM ${table}`),
            ),
          ).toEqual([{ id: 1, name: 'committed' }]);
        } finally {
          await observer.close();
        }
      });
    });

    test('rejects an aborted commit when the handler catches a unique violation', async () => {
      await withTable(async (backend, table) => {
        const error = await rejectionOf(
          backend.transaction(async (tx) => {
            await tx.execute(
              `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
              [1, 'not committed'],
            );
            const conflict = await rejectionOf(
              tx.execute(`INSERT INTO ${table} (id, name) VALUES ($1, $2)`, [
                1,
                'duplicate',
              ]),
            );
            expect(conflict).toMatchObject({
              code: 'ERR_POSTGRES_SERVER_ERROR',
              errno: '23505',
            });
            return 'handler result';
          }),
        );
        expect(error).toMatchObject({
          code: 'ERR_POSTGRES_COMMIT_ROLLED_BACK',
        });
        expect(
          await backend.transaction((tx) =>
            tx.query(`SELECT id FROM ${table}`),
          ),
        ).toEqual([]);
      });
    });

    test('propagates NaN after rollback without disabling new transactions or logging unavailability', async () => {
      const { logger, entries } = captureLogger();
      const failure: unknown = Number.NaN;
      await withTable(
        async (backend, table) => {
          const [result] = await Promise.allSettled([
            backend.transaction(async (tx) => {
              await tx.execute(
                `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
                [1, 'rolled back'],
              );
              throw failure;
            }),
          ]);
          if (result.status !== 'rejected') {
            throw new Error('expected the transaction to reject');
          }
          expect(Number.isNaN(result.reason)).toBe(true);
          expect(
            await backend.transaction((tx) =>
              tx.query(`SELECT id FROM ${table}`),
            ),
          ).toEqual([]);
          expect(
            entries().filter((entry) => entry.unusableReason !== undefined),
          ).toEqual([]);
        },
        { logger },
      );
    });

    test('logs a failed rollback, preserves the original Error and rejects new transactions', async () => {
      const { logger, entries } = captureLogger();
      const credentialSentinel = `test-secret-${crypto.randomUUID()}`;
      const connectionStringSentinel = `host=example.invalid user=test password=${credentialSentinel} dbname=test`;
      const urlSentinel = `postgresql://test:${credentialSentinel}@example.invalid/test`;
      const failure = Object.assign(
        new Error(
          `handler failed after connection loss: ${connectionStringSentinel} ${urlSentinel}`,
        ),
        {
          password: credentialSentinel,
          connectionString: connectionStringSentinel,
          url: urlSentinel,
        },
      );
      await withTable(
        async (backend, table) => {
          const terminator = PostgresBackend.open({ url: postgresUrl });
          try {
            const error = await rejectionOf(
              backend.transaction(async (tx) => {
                await tx.execute(
                  `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
                  [1, 'not committed'],
                );
                const [row] = await tx.query<{ pid: number }>(
                  'SELECT pg_backend_pid() AS pid',
                );
                expect(
                  await terminator.transaction((other) =>
                    other.query(
                      'SELECT pg_terminate_backend($1, 1000) AS terminated',
                      [row.pid],
                    ),
                  ),
                ).toEqual([{ terminated: true }]);
                throw failure;
              }),
            );
            expect(error).toBe(failure);
            const failures = entries().filter(
              (entry) =>
                entry.msg === 'ROLLBACK failed; new transactions disabled',
            );
            expect(failures).toHaveLength(1);
            expect(failures[0]).toMatchObject({
              level: 'error',
              backend: 'postgres',
              code: 'ERR_POSTGRES_SERVER_ERROR',
              errno: '57P01',
            });
            expect(String(failures[0]?.unusableReason)).toMatch(
              /rollback failed/,
            );
            const serializedEntries = JSON.stringify(entries());
            for (const sensitiveValue of [
              credentialSentinel,
              connectionStringSentinel,
              urlSentinel,
              postgresUrl,
            ]) {
              if (sensitiveValue !== undefined && sensitiveValue !== '') {
                expect(serializedEntries.includes(sensitiveValue)).toBe(false);
              }
            }
            const unusableError = await rejectionOf(
              backend.transaction(async () => undefined),
            );
            expect(unusableError.message).toMatch(/unusable/);
            expect(
              await terminator.transaction((tx) =>
                tx.query(`SELECT id FROM ${table}`),
              ),
            ).toEqual([]);
          } finally {
            await terminator.close();
          }
        },
        { logger },
      );
    });

    test.each(['query', 'execute'] as const)(
      '%s propagates a unique violation unchanged with errno 23505',
      async (operation) => {
        await withTable(async (backend, table) => {
          await backend.transaction((tx) =>
            tx.execute(`INSERT INTO ${table} (id, name) VALUES ($1, $2)`, [
              1,
              'kept',
            ]),
          );
          let original: unknown;
          const error = await rejectionOf(
            backend.transaction(async (tx) => {
              try {
                await tx[operation](
                  `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
                  [1, 'duplicate'],
                );
              } catch (failure) {
                original = failure;
                throw failure;
              }
            }),
          );
          expect(error === original).toBe(true);
          expect(error).toBeInstanceOf(SQL.PostgresError);
          if (!(error instanceof SQL.PostgresError)) {
            throw new TypeError('expected a PostgreSQL error');
          }
          expect(error.errno).toBe('23505');
          expect(error.code).toBe('ERR_POSTGRES_SERVER_ERROR');
          expect(error.constraint).toBe(`${table}_pkey`);
          expect(
            await backend.transaction((tx) =>
              tx.query(`SELECT id, name FROM ${table}`),
            ),
          ).toEqual([{ id: 1, name: 'kept' }]);
        });
      },
    );

    test('runs two transactions concurrently on different PostgreSQL connections', async () => {
      await withTable(
        async (backend, table) => {
          const release = deferred<void>();
          const started = [deferred<number>(), deferred<number>()];
          const transactions = started.map((entered, index) =>
            backend.transaction(async (tx) => {
              const [row] = await tx.query<{ pid: number }>(
                'SELECT pg_backend_pid() AS pid',
              );
              entered.resolve(row.pid);
              await release.promise;
              await tx.execute(
                `INSERT INTO ${table} (id, name) VALUES ($1, $2)`,
                [index, 'parallel'],
              );
            }),
          );
          try {
            const pids = await withDeadline(
              Promise.all(started.map((entered) => entered.promise)),
              2000,
              'both transactions must start in parallel',
            );
            expect(new Set(pids).size).toBe(2);
            release.resolve();
            await Promise.all(transactions);
            expect(
              await backend.transaction((tx) =>
                tx.query(`SELECT id FROM ${table} ORDER BY id`),
              ),
            ).toEqual([{ id: 0 }, { id: 1 }]);
          } finally {
            release.resolve();
            await Promise.allSettled(transactions);
          }
        },
        { max: 2 },
      );
    });

    test('close respects its timeout while a PostgreSQL query is running', async () => {
      await withTable(
        async (backend, table) => {
          const copy = pendingCopy(backend, table);
          const settled = copy.settled;
          const monitor = PostgresBackend.open({ url: postgresUrl });
          const { sql } = backend as unknown as { readonly sql: SQL };
          const close = spyOn(sql, 'close');
          try {
            await waitForCopyState(monitor, table, 'active');
            expect(await copyActivity(monitor, table)).toMatchObject({
              state: 'active',
              query: `COPY ${table} (id) FROM STDIN`,
              wait_event: 'ClientRead',
            });
            const events: string[] = [];
            jest.useFakeTimers();
            try {
              const closing = Promise.allSettled([backend.close()]).then(
                (outcomes) => {
                  events.push('close settled');
                  return outcomes;
                },
              );
              expect(close).toHaveBeenCalledTimes(1);
              expect(close).toHaveBeenCalledWith({ timeout: 0.05 });
              jest.advanceTimersByTime(49);
              drainMicrotasks();
              expect(events).toEqual([]);
              jest.advanceTimersByTime(1);
              drainMicrotasks();
              expect(events).toEqual(['close settled']);
              expect(await closing).toEqual([
                { status: 'fulfilled', value: undefined },
              ]);
            } finally {
              jest.runAllTimers();
              jest.useRealTimers();
            }
            events.push('COPY released');
            await copy.release();
            expect(events).toEqual(['close settled', 'COPY released']);
            const [outcome] = await settled;
            expect(outcome).toMatchObject({
              status: 'rejected',
              reason: { code: 'ERR_POSTGRES_CONNECTION_CLOSED' },
            });
            await waitForCopyState(monitor, table, 'closed');
            expect(await copyActivity(monitor, table)).toBeUndefined();
            expect(
              await monitor.transaction((tx) =>
                tx.query(`SELECT id FROM ${table}`),
              ),
            ).toEqual([]);
          } finally {
            close.mockRestore();
            await copy.release();
            await settled;
            await monitor.close();
          }
        },
        { closeTimeoutSeconds: 0.05 },
      );
    }, 10000);

    test('closing immediately rejects acquired transaction handles without side effects', async () => {
      await withTable(async (backend, table) => {
        const saved = deferred<StorageTransaction>();
        const release = deferred<void>();
        const running = backend.transaction(async (tx) => {
          saved.resolve(tx);
          await release.promise;
        });
        const settled = Promise.allSettled([running]);
        let closing: Promise<void> | undefined;
        try {
          const tx = await withDeadline(
            saved.promise,
            2000,
            'the transaction must start',
          );
          const attempts = () =>
            withDeadline(
              Promise.allSettled([
                tx.execute(`INSERT INTO ${table} (id) VALUES ($1)`, [1]),
                tx.query(`SELECT id FROM ${table}`),
              ]),
              500,
              'acquired handles must reject promptly',
            );
          closing = backend.close();
          expect((await attempts()).map((attempt) => attempt.status)).toEqual([
            'rejected',
            'rejected',
          ]);
          release.resolve();
          await closing;
          expect((await attempts()).map((attempt) => attempt.status)).toEqual([
            'rejected',
            'rejected',
          ]);
        } finally {
          release.resolve();
          await settled;
          await closing;
        }
        const observer = PostgresBackend.open({ url: postgresUrl });
        try {
          expect(
            await observer.transaction((tx) =>
              tx.query(`SELECT id FROM ${table}`),
            ),
          ).toEqual([]);
        } finally {
          await observer.close();
        }
      });
    });

    test('rejects new operations during confirmed closing and after close completes', async () => {
      await withTable(async (backend, table) => {
        const copy = pendingCopy(backend, table);
        const settled = copy.settled;
        const monitor = PostgresBackend.open({ url: postgresUrl });
        let closeSettled = false;
        const noteCloseSettled = () => {
          closeSettled = true;
        };
        const expectNewOperationsRejected = async () => {
          expect(() => backend.capabilities()).toThrow(/closing or closed/);
          let invoked = false;
          const error = await withDeadline(
            rejectionOf(
              backend.transaction(async () => {
                invoked = true;
              }),
            ),
            500,
            'new transactions must be rejected',
          );
          expect(error.message).toMatch(/closing or closed/);
          expect(invoked).toBe(false);
        };
        try {
          await waitForCopyState(monitor, table, 'active');
          const closing = backend.close();
          void closing.then(noteCloseSettled, noteCloseSettled);
          expect(await copyActivity(monitor, table)).toMatchObject({
            state: 'active',
            query: `COPY ${table} (id) FROM STDIN`,
            wait_event: 'ClientRead',
          });
          expect(closeSettled).toBe(false);
          expect(backend.close()).toBe(closing);
          await expectNewOperationsRejected();
          expect(closeSettled).toBe(false);
          await copy.release();
          await withDeadline(
            closing,
            2000,
            'close must finish after COPY abort',
          );
          expect(closeSettled).toBe(true);
          await expectNewOperationsRejected();
          const [outcome] = await withDeadline(
            settled,
            2000,
            'the aborted COPY transaction must settle',
          );
          expect(outcome.status).toBe('rejected');
          expect(await copyActivity(monitor, table)).toBeUndefined();
          expect(
            await monitor.transaction((tx) =>
              tx.query(`SELECT id FROM ${table}`),
            ),
          ).toEqual([]);
        } finally {
          try {
            await copy.release();
          } finally {
            await Promise.allSettled([backend.close(), copy.running]);
            await monitor.close();
          }
        }
      });
    }, 10000);
  },
);

import { describe, expect, test } from 'bun:test';

import type {
  StorageBackend,
  StorageCapabilities,
  StorageTransaction,
} from 'mud-framework-core';

import { withDeadline } from './assertions.ts';
import { deferred, tick } from './timing.ts';

export interface StorageContractFixture {
  backend: StorageBackend;
  /**
   * Persistent databases need independent cleanup after the backend closes,
   * dropping every table the factory received.
   */
  cleanup?: () => Promise<void>;
}

export interface StorageContractOptions {
  capabilities: StorageCapabilities;
  placeholder: (position: number) => string;
  closing: 'drain-admitted' | 'reject-handles';
  closeReturnsSamePromise: boolean;
  snapshotReadVerification: 'concurrent-writer' | { unverifiable: string };
  isUniqueViolation: (error: unknown) => boolean;
  operationTimeoutMs?: number;
  closeTimeoutMs?: number;
}

export type StorageContractFactory = (
  tables: readonly string[],
) => StorageContractFixture | Promise<StorageContractFixture>;

interface Row {
  id: number;
  name: string;
}

const select = (table: string): string =>
  `SELECT id, name FROM ${table} ORDER BY id`;

const createTable = (table: string): string =>
  `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, name TEXT UNIQUE)`;

export function storageBackendContract(
  name: string,
  create: StorageContractFactory,
  options: StorageContractOptions,
): void {
  const operationTimeoutMs = options.operationTimeoutMs ?? 2000;
  const closeTimeoutMs = options.closeTimeoutMs ?? 1000;
  const { capabilities, placeholder: bind } = options;

  const bounded = <T>(promise: Promise<T>, contract: string): Promise<T> =>
    withDeadline(promise, operationTimeoutMs, `contract: ${contract}`);

  const rejected = async (
    operation: () => unknown,
    contract: string,
  ): Promise<unknown> => {
    const [outcome] = await bounded(
      Promise.allSettled([Promise.resolve().then(operation)]),
      contract,
    );
    expect(outcome.status, `contract: ${contract}`).toBe('rejected');
    if (outcome.status !== 'rejected') {
      throw new Error(`contract: ${contract}`);
    }
    const reason: unknown = outcome.reason;
    return reason;
  };

  const close = (backend: StorageBackend): Promise<void> =>
    withDeadline(
      Promise.resolve().then(() => backend.close()),
      closeTimeoutMs,
      'contract: close() must settle within its declared test budget',
    );

  const withBackend = async (
    run: (
      backend: StorageBackend,
      table: string,
      other: string,
    ) => Promise<void>,
  ): Promise<void> => {
    const table = `mud_contract_${crypto.randomUUID().replaceAll('-', '')}`;
    const other = `${table}_other`;
    const fixture = await create([table, other]);
    try {
      await run(fixture.backend, table, other);
    } finally {
      try {
        await close(fixture.backend);
      } finally {
        if (fixture.cleanup !== undefined) {
          await bounded(fixture.cleanup(), 'fixture cleanup must settle');
        }
      }
    }
  };

  const withTable = (
    run: (
      backend: StorageBackend,
      table: string,
      other: string,
    ) => Promise<void>,
  ): Promise<void> =>
    withBackend(async (backend, table, other) => {
      await bounded(
        backend.transaction(async (tx) => {
          await tx.execute(createTable(table));
          await tx.execute(createTable(other));
        }),
        'execute must create tables',
      );
      await run(backend, table, other);
    });

  const insert = (table: string): string =>
    `INSERT INTO ${table} (id, name) VALUES (${bind(1)}, ${bind(2)})`;

  describe(`${name} StorageBackend contract`, () => {
    test('contract: capabilities must contain five legal, declared values', () =>
      withBackend(async (backend) => {
        const declared = backend.capabilities();
        expect(
          Object.keys(declared).toSorted(),
          'contract: capabilities must contain all five fields',
        ).toEqual([
          'concurrency',
          'maxTransactionDurationMs',
          'snapshotRead',
          'transactions',
          'uniqueConstraint',
        ]);
        expect(
          ['full', 'limited', 'none'],
          'contract: transactions must be full, limited or none',
        ).toContain(declared.transactions);
        expect(
          ['single', 'pooled'],
          'contract: concurrency must be single or pooled',
        ).toContain(declared.concurrency);
        expect(
          typeof declared.snapshotRead,
          'contract: snapshotRead must be boolean',
        ).toBe('boolean');
        expect(
          typeof declared.uniqueConstraint,
          'contract: uniqueConstraint must be boolean',
        ).toBe('boolean');
        expect(
          declared.maxTransactionDurationMs === Number.POSITIVE_INFINITY ||
            (Number.isFinite(declared.maxTransactionDurationMs) &&
              declared.maxTransactionDurationMs > 0),
          'contract: maxTransactionDurationMs must be positive or Infinity',
        ).toBe(true);
        expect(
          declared,
          'contract: capabilities must match the caller declaration',
        ).toEqual(capabilities);
      }));

    test('contract: query and execute must bind parameters and preserve every write', () =>
      withTable(async (backend, table) => {
        const rows: Row[] = [
          { id: 1, name: "O'Reilly'); SELECT 'not SQL'; --" },
          { id: 2, name: 'second' },
        ];
        await backend.transaction(async (tx) => {
          const result = await tx.execute(insert(table), [
            rows[0].id,
            rows[0].name,
          ] as const);
          expect(
            result,
            'contract: execute must resolve to undefined',
          ).toBeUndefined();
          await tx.execute(insert(table), [rows[1].id, rows[1].name]);
          expect(
            await tx.query<Row>(select(table)),
            'contract: every write in the same transaction must take effect',
          ).toEqual(rows);
        });
        await backend.transaction(async (tx) => {
          expect(
            await tx.query<Row>(select(table)),
            'contract: every committed write must remain visible',
          ).toEqual(rows);
          const rebound = await Promise.all(
            rows.map((row) =>
              tx.query<Row>(
                `SELECT id, name FROM ${table} WHERE id = ${bind(1)} AND name = ${bind(2)}`,
                [row.id, row.name],
              ),
            ),
          );
          expect(
            rebound,
            'contract: query must rebind every parameter',
          ).toEqual(rows.map((row) => [row]));
        });
      }));

    test('contract: a successful callback must commit and return its original result', () =>
      withTable(async (backend, table, other) => {
        const value = { result: 'original callback result' };
        const result = await backend.transaction(async (tx) => {
          await tx.execute(insert(table), [1, 'committed']);
          await tx.execute(insert(other), [1, 'other entity']);
          return value;
        });
        expect(
          result,
          'contract: callback result must pass through unchanged',
        ).toBe(value);
        expect(
          await backend.transaction(async (tx) => [
            await tx.query<Row>(select(table)),
            await tx.query<Row>(select(other)),
          ]),
          'contract: a successful callback must commit writes to every entity before resolving',
        ).toEqual([
          [{ id: 1, name: 'committed' }],
          [{ id: 1, name: 'other entity' }],
        ]);
      }));

    test.skipIf(capabilities.transactions !== 'full')(
      'contract: a failed full transaction must roll back every write',
      () =>
        withTable(async (backend, table, other) => {
          const failure = new Error(
            'callback failed after writing two entities',
          );
          const error = await rejected(
            () =>
              backend.transaction(async (tx) => {
                await tx.execute(insert(table), [1, 'first']);
                await tx.execute(insert(table), [2, 'second']);
                await tx.execute(insert(other), [1, 'other entity']);
                throw failure;
              }),
            'a failed transaction must reject',
          );
          expect(
            error,
            'contract: the original callback Error must pass through unchanged',
          ).toBe(failure);
          expect(
            await backend.transaction(async (tx) => [
              await tx.query<Row>(select(table)),
              await tx.query<Row>(select(other)),
            ]),
            'contract: a failed full transaction must roll back writes to every entity',
          ).toEqual([[], []]);
        }),
    );

    test.each([
      ['Error', new Error('original failure')],
      ['object', Object.freeze({ failure: true })],
      ['NaN', Number.NaN],
      ['undefined', undefined],
    ] as const)(
      'contract: callback rejection must preserve the original thrown value (%s)',
      (_label, failure: unknown) =>
        withBackend(async (backend) => {
          const error = await rejected(
            () =>
              backend.transaction(async () => {
                throw failure;
              }),
            'a throwing callback must reject',
          );
          expect(
            error,
            'contract: the original callback rejection must pass through unchanged',
          ).toBe(failure);
          await bounded(
            backend.transaction(async () => undefined),
            'callback failure must not disable a healthy backend',
          );
        }),
    );

    test.each(['commit', 'rollback'] as const)(
      'contract: a %s handle must reject reads and writes without side effects',
      (outcome) =>
        withTable(async (backend, table) => {
          const saved = deferred<StorageTransaction>();
          const failure = new Error('first callback failed');
          const first = backend.transaction(async (tx) => {
            saved.resolve(tx);
            if (outcome === 'rollback') {
              throw failure;
            }
          });
          if (outcome === 'rollback') {
            expect(
              await rejected(() => first, 'a throwing callback must reject'),
              'contract: the original callback Error must pass through unchanged',
            ).toBe(failure);
          } else {
            await first;
          }
          const stale = await bounded(
            saved.promise,
            'the callback must receive a transaction handle',
          );
          const attempt = async (): Promise<void> => {
            await rejected(
              () => stale.execute(insert(table), [2, 'stale']),
              'transaction handle must reject after callback settles (execute)',
            );
            await rejected(
              () => stale.query(select(table)),
              'transaction handle must reject after callback settles (query)',
            );
          };
          await attempt();
          await backend.transaction(async (tx) => {
            await tx.execute(insert(table), [1, 'current']);
            await attempt();
            expect(
              await tx.query<Row>(select(table)),
              'contract: a stale handle must not affect a later transaction',
            ).toEqual([{ id: 1, name: 'current' }]);
          });
          expect(
            await backend.transaction((tx) => tx.query<Row>(select(table))),
            'contract: stale handle writes must have no committed side effects',
          ).toEqual([{ id: 1, name: 'current' }]);
        }),
    );

    test.skipIf(!capabilities.uniqueConstraint).each([
      ['query', 'primary key', [1, 'duplicate']],
      ['execute', 'primary key', [1, 'duplicate']],
      ['query', 'UNIQUE constraint', [2, 'kept']],
      ['execute', 'UNIQUE constraint', [2, 'kept']],
    ] as const)(
      'contract: %s must propagate a %s violation as the original driver error',
      (operation, _constraint, conflicting) =>
        withTable(async (backend, table) => {
          await backend.transaction((tx) =>
            tx.execute(insert(table), [1, 'kept']),
          );
          let original: unknown;
          const error = await rejected(
            () =>
              backend.transaction(async (tx) => {
                try {
                  await tx[operation](insert(table), conflicting);
                } catch (failure) {
                  original = failure;
                  throw failure;
                }
              }),
            'a unique constraint violation must reject',
          );
          expect(
            error,
            'contract: a driver error must not be replaced during rollback',
          ).toBe(original);
          expect(
            options.isUniqueViolation(error),
            'contract: a unique violation must retain the native driver error, not a business code',
          ).toBe(true);
          expect(
            await backend.transaction((tx) => tx.query<Row>(select(table))),
            'contract: a unique violation must keep the existing row and not add the conflicting one',
          ).toEqual([{ id: 1, name: 'kept' }]);
        }),
    );

    test(`contract: ${capabilities.concurrency} concurrency must match its declaration`, () =>
      withTable(async (backend, table) => {
        const release = deferred<void>();
        const started = [deferred<void>(), deferred<void>()];
        const events: string[] = [];
        let active = 0;
        let maximum = 0;
        const running = started.map((entered, index) =>
          backend.transaction(async (tx) => {
            active++;
            maximum = Math.max(maximum, active);
            events.push(`${index}:start`);
            entered.resolve();
            try {
              await release.promise;
              await tx.execute(insert(table), [index, `concurrent ${index}`]);
              events.push(`${index}:end`);
            } finally {
              active--;
            }
          }),
        );
        const settled = Promise.allSettled(running);
        try {
          if (capabilities.concurrency === 'single') {
            await bounded(
              started[0].promise,
              'the first single transaction must start',
            );
            await tick();
            expect(
              events,
              'contract: single transactions must not interleave while a callback awaits',
            ).toEqual(['0:start']);
          } else {
            await bounded(
              Promise.all(started.map((entered) => entered.promise)),
              'pooled transactions must start in parallel',
            );
            expect(maximum, 'contract: pooled transactions must overlap').toBe(
              2,
            );
          }
          release.resolve();
          await bounded(
            Promise.all(running),
            'concurrent transactions must finish',
          );
          if (capabilities.concurrency === 'single') {
            expect(
              maximum,
              'contract: single must run at most one transaction at a time',
            ).toBe(1);
            expect(
              events,
              'contract: single transactions must complete in admission order',
            ).toEqual(['0:start', '0:end', '1:start', '1:end']);
          }
          expect(
            await backend.transaction((tx) => tx.query<Row>(select(table))),
            'contract: both concurrent transactions must retain their writes',
          ).toEqual([
            { id: 0, name: 'concurrent 0' },
            { id: 1, name: 'concurrent 1' },
          ]);
        } finally {
          release.resolve();
          await bounded(
            settled,
            'concurrent callbacks must settle during cleanup',
          );
        }
      }));

    test.skipIf(capabilities.transactions !== 'full')(
      'contract: rollback must not erase a concurrently admitted transaction',
      () =>
        withTable(async (backend, table) => {
          const failure = new Error('rollback only this transaction');
          const failing = backend.transaction(async (tx) => {
            await tx.execute(insert(table), [1, 'rolled back']);
            throw failure;
          });
          const succeeding = backend.transaction((tx) =>
            tx.execute(insert(table), [2, 'committed']),
          );
          const outcomes = await bounded(
            Promise.allSettled([failing, succeeding]),
            'concurrently admitted transactions must settle',
          );
          expect(
            outcomes.map((outcome) => outcome.status),
            'contract: one rollback must not reject the other transaction',
          ).toEqual(['rejected', 'fulfilled']);
          expect(
            await backend.transaction((tx) => tx.query<Row>(select(table))),
            'contract: rollback must not erase another transaction write',
          ).toEqual([{ id: 2, name: 'committed' }]);
        }),
    );

    const snapshotLimitation =
      typeof options.snapshotReadVerification === 'object'
        ? options.snapshotReadVerification.unverifiable
        : undefined;
    if (snapshotLimitation?.trim() === '') {
      throw new TypeError('contract: an unverifiable snapshot needs a reason');
    }
    const snapshotUnverifiable =
      capabilities.snapshotRead && snapshotLimitation !== undefined;
    const snapshotDescription = snapshotUnverifiable
      ? `contract: snapshotRead cannot be verified for this backend (${name}): ${snapshotLimitation}`
      : `contract: repeated reads must ${capabilities.snapshotRead ? 'retain a consistent snapshot' : 'remain usable without assuming a snapshot'}`;
    if (snapshotUnverifiable) console.warn(snapshotDescription);
    test.skipIf(snapshotUnverifiable)(snapshotDescription, () =>
      withTable(async (backend, table) => {
        await backend.transaction((tx) =>
          tx.execute(insert(table), [1, 'before']),
        );
        const read = deferred<void>();
        const resume = deferred<void>();
        const reader = backend.transaction(async (tx) => {
          const first = await tx.query<Row>(select(table));
          read.resolve();
          await resume.promise;
          const second = await tx.query<Row>(select(table));
          if (capabilities.snapshotRead) {
            expect(
              second,
              'contract: snapshotRead true must preserve repeated reads',
            ).toEqual(first);
          }
        });
        const readerSettled = Promise.allSettled([reader]);
        let writer: Promise<void> | undefined;
        try {
          await bounded(read.promise, 'the first read must finish');
          writer = backend.transaction((tx) =>
            tx.execute(
              `UPDATE ${table} SET name = ${bind(1)} WHERE id = ${bind(2)}`,
              ['after', 1],
            ),
          );
          if (
            capabilities.snapshotRead ||
            capabilities.concurrency === 'pooled'
          ) {
            await bounded(
              writer,
              'a writer must commit between repeated reads',
            );
          } else {
            await tick();
          }
          resume.resolve();
          await bounded(
            Promise.all([reader, writer]),
            'repeated reads and the writer must finish',
          );
          expect(
            await backend.transaction((tx) => tx.query<Row>(select(table))),
            'contract: the intervening writer must eventually commit',
          ).toEqual([{ id: 1, name: 'after' }]);
        } finally {
          resume.resolve();
          await bounded(
            Promise.allSettled([readerSettled, writer]),
            'snapshot callbacks must settle during cleanup',
          );
        }
      }),
    );

    test('contract: close must be idempotent and bounded', () =>
      withTable(async (backend, table) => {
        await backend.transaction((tx) => tx.query(select(table)));
        const first = backend.close();
        const second = backend.close();
        if (options.closeReturnsSamePromise) {
          expect(
            second,
            'contract: repeated close calls must share the declared Promise identity',
          ).toBe(first);
        }
        await withDeadline(
          Promise.all([first, second]),
          closeTimeoutMs,
          'contract: close() must settle within its declared test budget',
        );
        const third = backend.close();
        if (options.closeReturnsSamePromise) {
          expect(
            third,
            'contract: close after completion must retain the declared Promise identity',
          ).toBe(first);
        }
        await withDeadline(
          third,
          closeTimeoutMs,
          'contract: repeated close must remain safe and bounded',
        );
      }));

    test(`contract: closing must reject new work and ${options.closing}`, () =>
      withTable(async (backend, table) => {
        const entered = deferred<StorageTransaction>();
        const release = deferred<void>();
        const running = backend.transaction(async (tx) => {
          entered.resolve(tx);
          await release.promise;
        });
        const settled = Promise.allSettled([running]);
        let admitted: Promise<Row[]> | undefined;
        let closing: Promise<void> | undefined;
        try {
          const tx = await bounded(
            entered.promise,
            'a transaction must start before closing',
          );
          if (options.closing === 'drain-admitted') {
            admitted = backend.transaction(async (queued) => {
              await queued.execute(insert(table), [3, 'admitted']);
              return queued.query<Row>(select(table));
            });
          }
          closing = backend.close();
          const expectEntrancesRejected = async (): Promise<void> => {
            await rejected(
              () => backend.capabilities(),
              'capabilities must reject during and after close',
            );
            let invoked = false;
            await rejected(
              () =>
                backend.transaction(async (fresh) => {
                  invoked = true;
                  await fresh.execute(insert(table), [99, 'forbidden']);
                }),
              'new transactions must reject during and after close',
            );
            expect(
              invoked,
              'contract: close must reject new work before its callback can write',
            ).toBe(false);
          };
          await expectEntrancesRejected();
          const attempts = await bounded(
            Promise.allSettled([
              Promise.resolve().then(() =>
                tx.execute(insert(table), [1, 'active']),
              ),
              Promise.resolve().then(() => tx.query<Row>(select(table))),
            ]),
            'acquired handles must settle during close',
          );
          const status =
            options.closing === 'drain-admitted' ? 'fulfilled' : 'rejected';
          expect(
            attempts.map((attempt) => attempt.status),
            'contract: acquired handles must follow the declared closing policy',
          ).toEqual([status, status]);
          if (options.closing === 'drain-admitted') {
            const read = attempts[1];
            expect(
              read.status === 'fulfilled' ? read.value : undefined,
              'contract: admitted reads must observe executed writes during close',
            ).toEqual([{ id: 1, name: 'active' }]);
            let closed = false;
            const noteClosed = (): void => {
              closed = true;
            };
            void closing.then(noteClosed, noteClosed);
            await tick();
            expect(
              closed,
              'contract: draining close must wait for admitted callbacks',
            ).toBe(false);
          }
          release.resolve();
          await close(backend);
          await expectEntrancesRejected();
          await rejected(
            () => tx.execute(insert(table), [4, 'after close']),
            'closed transaction handles must reject writes',
          );
          await rejected(
            () => tx.query(select(table)),
            'closed transaction handles must reject reads',
          );
          if (options.closing === 'drain-admitted') {
            expect(
              await bounded(
                admitted ??
                  Promise.reject(
                    new Error('contract: an admitted transaction must exist'),
                  ),
                'admitted transactions must finish before close',
              ),
              'contract: close must drain admitted writes without admitting new writes',
            ).toEqual([
              { id: 1, name: 'active' },
              { id: 3, name: 'admitted' },
            ]);
          }
        } finally {
          release.resolve();
          await bounded(
            Promise.allSettled([settled, admitted, closing]),
            'closing callbacks must settle during cleanup',
          );
        }
      }));
  });
}

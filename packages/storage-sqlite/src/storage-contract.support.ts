import { SQLiteError } from 'bun:sqlite';

import type { StorageBackend, StorageTransaction } from 'mud-framework-core';
import { storageBackendContract } from 'mud-framework-test-support';

import { SqliteBackend } from './sqlite-backend.ts';

/** Each child-process fixture violates only one declared guarantee. */
const defects = new Map<string, () => StorageBackend>([
  ['second entity autocommits', secondEntityAutocommits],
  ['second entity loses its writes', secondEntityLosesWrites],
  ['UNIQUE constraints are not enforced', uniqueConstraintsUnenforced],
  ['unique violations replace the existing row', uniqueViolationsReplaceRows],
]);

const defect = process.env.MUD_STORAGE_CONTRACT_DEFECT ?? '';
const open = defects.get(defect);
if (open === undefined) {
  throw new Error(`unknown storage contract defect: ${JSON.stringify(defect)}`);
}

storageBackendContract(
  `SqliteBackend whose ${defect}`,
  () => ({ backend: open() }),
  {
    capabilities: {
      transactions: 'full',
      concurrency: 'single',
      snapshotRead: true,
      uniqueConstraint: true,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    },
    placeholder: () => '?',
    closing: 'drain-admitted',
    closeReturnsSamePromise: true,
    snapshotReadVerification: {
      unverifiable: 'the same-backend writer is serialized',
    },
    isUniqueViolation: (error) =>
      error instanceof SQLiteError &&
      error.code?.startsWith('SQLITE_CONSTRAINT') === true,
  },
);

function routed(
  backend: StorageBackend,
  route: (tx: StorageTransaction, sql: string) => StorageTransaction,
  close: () => Promise<void> = () => backend.close(),
): StorageBackend {
  return {
    capabilities: () => backend.capabilities(),
    transaction<T>(fn: (tx: StorageTransaction) => Promise<T>): Promise<T> {
      return backend.transaction((tx) =>
        fn({
          query: <Row>(sql: string, params?: readonly unknown[]) =>
            route(tx, sql).query<Row>(sql, params),
          execute: (sql, params) => route(tx, sql).execute(sql, params),
        }),
      );
    },
    close,
  };
}

/** True for statements on any table other than the first one it saw. */
function otherEntityMatcher(): (sql: string) => boolean {
  let first: string | undefined;
  return (sql) => {
    const table = /\b(?:TABLE|INTO|FROM|UPDATE)\s+(\w+)/i.exec(sql)?.[1];
    first ??= table;
    return table !== first;
  };
}

function secondEntityAutocommits(): StorageBackend {
  const backend = SqliteBackend.open();
  const separate = SqliteBackend.open();
  const autocommit: StorageTransaction = {
    query: <Row>(sql: string, params?: readonly unknown[]) =>
      separate.transaction((tx) => tx.query<Row>(sql, params)),
    execute: (sql, params) =>
      separate.transaction((tx) => tx.execute(sql, params)),
  };
  const isOther = otherEntityMatcher();
  let closed: Promise<void> | undefined;
  return routed(
    backend,
    (tx, sql) => (isOther(sql) ? autocommit : tx),
    () => (closed ??= backend.close().then(() => separate.close())),
  );
}

function secondEntityLosesWrites(): StorageBackend {
  const lost: StorageTransaction = {
    query: () => Promise.resolve([]),
    execute: () => Promise.resolve(),
  };
  const isOther = otherEntityMatcher();
  return routed(SqliteBackend.open(), (tx, sql) =>
    isOther(sql) && /^\s*(?:INSERT|UPDATE|DELETE)\b/i.test(sql) ? lost : tx,
  );
}

/** Primary keys stay enforced; only column-level UNIQUE is dropped. */
function uniqueConstraintsUnenforced(): StorageBackend {
  return routed(SqliteBackend.open(), (tx, sql) =>
    /^\s*CREATE\b/i.test(sql)
      ? {
          query: <Row>(ddl: string, params?: readonly unknown[]) =>
            tx.query<Row>(withoutUnique(ddl), params),
          execute: (ddl, params) => tx.execute(withoutUnique(ddl), params),
        }
      : tx,
  );
}

function withoutUnique(sql: string): string {
  return sql.replaceAll(/\bUNIQUE\b/gi, '');
}

function uniqueViolationsReplaceRows(): StorageBackend {
  const backend = SqliteBackend.open();
  return {
    capabilities: () => backend.capabilities(),
    async transaction<T>(
      fn: (tx: StorageTransaction) => Promise<T>,
    ): Promise<T> {
      const conflict: { sql?: string; params?: readonly unknown[] } = {};
      const remember = (sql: string, params?: readonly unknown[]): void => {
        if (/^\s*INSERT\b/i.test(sql)) {
          conflict.sql = sql;
          conflict.params = params;
        }
      };
      try {
        return await backend.transaction((tx) =>
          fn({
            query: <Row>(sql: string, params?: readonly unknown[]) => {
              remember(sql, params);
              return tx.query<Row>(sql, params);
            },
            execute: (sql, params) => {
              remember(sql, params);
              return tx.execute(sql, params);
            },
          }),
        );
      } catch (error) {
        const { sql, params } = conflict;
        if (
          sql !== undefined &&
          error instanceof SQLiteError &&
          error.code?.startsWith('SQLITE_CONSTRAINT') === true
        ) {
          // Corrupt the committed rows without replacing the original error.
          await backend.transaction((tx) =>
            tx.execute(
              sql.replace(/^\s*INSERT\b/i, 'INSERT OR REPLACE'),
              params,
            ),
          );
        }
        throw error;
      }
    },
    close: () => backend.close(),
  };
}

import { expect, spyOn, test } from 'bun:test';

import { SqliteBackend } from 'mud-framework-storage-sqlite';
import { rejectionOf } from 'mud-framework-test-support';

import { openPlayersBackend } from './backend.ts';

test('creates the players table and returns the open backend', async () => {
  const backend = await openPlayersBackend(':memory:');
  try {
    const tables = await backend.transaction((tx) =>
      tx.query<{ name: string }>(
        "SELECT name FROM sqlite_master WHERE type = 'table'",
      ),
    );
    expect(tables.map((table) => table.name)).toEqual(['players']);
  } finally {
    await backend.close();
  }
});

test('a schema failure closes the opened backend and rethrows the original error', async () => {
  const schemaError = new Error('schema failed');
  const transaction = spyOn(
    SqliteBackend.prototype,
    'transaction',
  ).mockRejectedValue(schemaError);
  const close = spyOn(SqliteBackend.prototype, 'close');
  try {
    expect(await rejectionOf(openPlayersBackend(':memory:'))).toBe(schemaError);
    expect(close).toHaveBeenCalledTimes(1);
  } finally {
    transaction.mockRestore();
    close.mockRestore();
  }
});

test('a failing close does not replace the schema error', async () => {
  const schemaError = new Error('schema failed');
  const opened: SqliteBackend[] = [];
  const transaction = spyOn(
    SqliteBackend.prototype,
    'transaction',
  ).mockImplementation(function (this: SqliteBackend) {
    opened.push(this);
    return Promise.reject(schemaError);
  });
  const close = spyOn(SqliteBackend.prototype, 'close').mockRejectedValue(
    new Error('close failed'),
  );
  try {
    expect(await rejectionOf(openPlayersBackend(':memory:'))).toBe(schemaError);
    expect(close).toHaveBeenCalledTimes(1);
  } finally {
    transaction.mockRestore();
    close.mockRestore();
    await Promise.all(opened.map((backend) => backend.close()));
  }
});

import { SqliteBackend } from 'mud-framework-storage-sqlite';

/**
 * Opens the players database and creates its schema. Kept apart from
 * `server.ts`, which starts the Server when imported, so the failure path is
 * testable.
 */
export async function openPlayersBackend(
  filename: string,
): Promise<SqliteBackend> {
  const backend = SqliteBackend.open({ filename });
  try {
    await backend.transaction(async (tx) => {
      await tx.execute(
        `CREATE TABLE IF NOT EXISTS players (
           name TEXT NOT NULL PRIMARY KEY,
           session_id TEXT NOT NULL,
           logged_in_at TEXT NOT NULL
         )`,
      );
    });
  } catch (error) {
    // The schema error is the diagnosis; a failed close must not replace it.
    await backend.close().catch(() => undefined);
    throw error;
  }
  return backend;
}

import { SQL } from 'bun';

import { safeLogger } from 'mud-framework-core';
import type {
  Logger,
  StorageBackend,
  StorageCapabilities,
  StorageTransaction,
} from 'mud-framework-core';

export interface PostgresBackendOptions {
  url?: string;
  host?: string;
  port?: number;
  database?: string;
  username?: string;
  password?: string;
  max?: number;
  closeTimeoutSeconds?: number;
  logger?: Logger;
}

interface TransactionScope {
  active: boolean;
}

export interface PostgresConnectOptions extends PostgresBackendOptions {
  /**
   * Aborts the wait for the first connection: the promise rejects with
   * `signal.reason` and the pool is closed. It covers only the connect; an
   * abort after it resolved leaves the backend alone.
   */
  readonly signal?: AbortSignal;
}

export class PostgresBackend implements StorageBackend {
  private readonly logger: Logger | undefined;
  private unusableReason: string | undefined;
  private closePromise: Promise<void> | undefined;
  private closing = false;

  private constructor(
    private readonly sql: SQL,
    logger: Logger | undefined,
    private readonly closeTimeoutSeconds: number,
  ) {
    this.logger =
      logger === undefined
        ? undefined
        : safeLogger(logger).child({ backend: 'postgres' });
  }

  static open(options: PostgresBackendOptions = {}): PostgresBackend {
    const closeTimeoutSeconds = options.closeTimeoutSeconds ?? 5;
    // Bun checks this range at close; reject it before a pool can be created.
    if (
      !Number.isFinite(closeTimeoutSeconds) ||
      closeTimeoutSeconds < 0 ||
      closeTimeoutSeconds >= 2 ** 31
    ) {
      throw new RangeError(
        'closeTimeoutSeconds must be finite and in [0, 2^31)',
      );
    }
    return new PostgresBackend(
      new SQL({
        adapter: 'postgres',
        url: options.url,
        hostname: options.host,
        port: options.port,
        database: options.database,
        username: options.username,
        password: options.password,
        max: options.max,
      }),
      options.logger,
      closeTimeoutSeconds,
    );
  }

  /**
   * Opens the pool and waits for its first connection, which `open` leaves to
   * the first query. A Server passes its startup signal here, so a stop during
   * `createBackend` does not wait out `connectionTimeout`.
   */
  static async connect(
    options: PostgresConnectOptions = {},
  ): Promise<PostgresBackend> {
    const { signal, ...rest } = options;
    signal?.throwIfAborted();
    const backend = PostgresBackend.open(rest);
    try {
      const reserved = await backend.sql.reserve({ signal });
      await reserved.release();
    } catch (error) {
      // Nothing ran on the pool, so closing at once loses nothing, and a
      // grace period would keep a connection still being opened alive past
      // the abort. The connect failure is the one the caller needs.
      await backend.sql.close({ timeout: 0 }).catch(() => undefined);
      throw error;
    }
    return backend;
  }

  capabilities(): StorageCapabilities {
    this.assertOpen();
    return {
      transactions: 'full',
      concurrency: 'pooled',
      snapshotRead: false,
      uniqueConstraint: true,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    };
  }

  async transaction<T>(fn: (tx: StorageTransaction) => Promise<T>): Promise<T> {
    this.assertOpen();
    this.assertNotUnusable();
    const scope: TransactionScope = { active: true };
    let callbackFailure: { error: unknown } | undefined;
    let callbackStarted = false;
    const callbackFinished = Promise.withResolvers<void>();
    try {
      const result = await this.sql.begin(async (tx) => {
        callbackStarted = true;
        try {
          return {
            value: await fn({
              query: async <Row>(
                statement: string,
                params: readonly unknown[] = [],
              ): Promise<Row[]> => {
                this.assertInTransaction(scope);
                return tx.unsafe<Row[]>(statement, [...params]);
              },
              execute: async (
                statement: string,
                params: readonly unknown[] = [],
              ): Promise<void> => {
                this.assertInTransaction(scope);
                await tx.unsafe<unknown[]>(statement, [...params]);
              },
            }),
          };
        } catch (error) {
          callbackFailure = { error };
          throw error;
        } finally {
          scope.active = false;
          callbackFinished.resolve();
        }
      });
      return result.value;
    } catch (error) {
      scope.active = false;
      // Connection loss can reject begin before the handler settles.
      if (callbackStarted) {
        await callbackFinished.promise;
      }
      if (callbackFailure !== undefined) {
        if (!Object.is(error, callbackFailure.error)) {
          this.unusableReason =
            'rollback failed: transaction cleanup could not be confirmed';
          this.logger?.error(
            {
              unusableReason: this.unusableReason,
              code: error instanceof SQL.PostgresError ? error.code : undefined,
              errno:
                error instanceof SQL.PostgresError ? error.errno : undefined,
            },
            'ROLLBACK failed; new transactions disabled',
          );
        }
        throw callbackFailure.error;
      }
      throw error;
    }
  }

  close(): Promise<void> {
    this.closing = true;
    this.closePromise ??= this.sql.close({ timeout: this.closeTimeoutSeconds });
    return this.closePromise;
  }

  private assertOpen(): void {
    if (this.closing) {
      throw new Error('storage backend is closing or closed');
    }
  }

  private assertInTransaction(scope: TransactionScope): void {
    this.assertOpen();
    // Scope validity is a framework contract, independent of driver versions.
    if (!scope.active) {
      throw new Error('storage transaction is no longer active');
    }
  }

  private assertNotUnusable(): void {
    if (this.unusableReason !== undefined) {
      throw new Error(`storage backend is unusable: ${this.unusableReason}`);
    }
  }
}

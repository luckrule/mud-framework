import { deferred, parseJsonLine, sleep } from 'mud-framework-test-support';

export { deferred };

import { createJsonLogger } from '../logging/json-logger.ts';
import type { LogLevel, Logger } from '../logging/types.ts';
import { Dispatcher } from '../server/dispatcher.ts';
import type {
  StorageBackend,
  StorageCapabilities,
  StorageTransaction,
} from '../storage/types.ts';

/** Parsed log lines, in emission order. */
export function parseLines(
  lines: readonly string[],
): Record<string, unknown>[] {
  return lines.map((line) => parseJsonLine(line, 'log line'));
}

/** Dispatcher whose logs at `level` and above go to `lines` instead of stdout. */
export function quietDispatcher(
  options: ConstructorParameters<typeof Dispatcher>[0],
  lines: string[] = [],
  level: LogLevel = 'info',
): { dispatcher: Dispatcher; lines: string[] } {
  const logger: Logger = createJsonLogger({
    level,
    sink: (line) => {
      lines.push(line);
    },
  });
  return {
    dispatcher: new Dispatcher({ ...options, logger }),
    lines,
  };
}

/**
 * Runs `callback` `hops + 1` microtasks from now, never yielding to the timer
 * queue, so a test can land a call between two steps of a dispatch that awaits
 * no timer.
 */
export function afterMicrotasks(hops: number, callback: () => void): void {
  queueMicrotask(
    hops <= 0
      ? callback
      : () => {
          afterMicrotasks(hops - 1, callback);
        },
  );
}

/**
 * A backend that counts transaction openings. `MemoryStorageBackend.stats()`
 * cannot distinguish "never opened" from "opened and still running", which is
 * exactly the distinction an access refusal has to prove.
 */
export class CountingBackend implements StorageBackend {
  transactions = 0;

  capabilities(): StorageCapabilities {
    return {
      transactions: 'full',
      concurrency: 'pooled',
      snapshotRead: true,
      uniqueConstraint: false,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    };
  }

  async transaction<T>(fn: (tx: StorageTransaction) => Promise<T>): Promise<T> {
    this.transactions += 1;
    const tx: StorageTransaction = {
      query: <R>(): Promise<R[]> => Promise.resolve([]),
      execute: (): Promise<void> => Promise.resolve(),
    };
    return fn(tx);
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

/**
 * A backend whose COMMIT lands a macrotask after the handler returns, like a
 * real database flushing its log. `MemoryStorageBackend` commits in the same
 * turn, which hides the window where a cancel arrives too late to roll back.
 */
export class SlowCommitBackend implements StorageBackend {
  private committed = 0;
  private rolledBack = 0;

  capabilities(): StorageCapabilities {
    return {
      transactions: 'full',
      concurrency: 'pooled',
      snapshotRead: true,
      uniqueConstraint: false,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    };
  }

  async transaction<T>(fn: (tx: StorageTransaction) => Promise<T>): Promise<T> {
    const tx: StorageTransaction = {
      query: <R>(): Promise<R[]> => Promise.resolve([]),
      execute: (): Promise<void> => Promise.resolve(),
    };
    let result: T;
    try {
      result = await fn(tx);
    } catch (error) {
      this.rolledBack += 1;
      throw error;
    }
    await sleep(0);
    this.committed += 1;
    return result;
  }

  close(): Promise<void> {
    return Promise.resolve();
  }

  stats(): { committed: number; rolledBack: number } {
    return { committed: this.committed, rolledBack: this.rolledBack };
  }
}

/**
 * A backend that runs `beforeSettle` once the transaction callback settled,
 * before it counts the COMMIT or the ROLLBACK, so a test can place the
 * settlement at an exact instant on its own clock. A hook that moves the clock
 * past the deadline models a COMMIT that holds the event loop: the deadline
 * passes while the timer cannot fire. It never blocks, so the outcome does not
 * depend on machine speed. With `commitError` the COMMIT fails after the hook
 * and counts as a rollback.
 */
export class HookedCommitBackend implements StorageBackend {
  private committed = 0;
  private rolledBack = 0;

  constructor(
    private readonly beforeSettle: () => void,
    private readonly commitError?: Error,
  ) {}

  capabilities(): StorageCapabilities {
    return {
      transactions: 'full',
      concurrency: 'pooled',
      snapshotRead: true,
      uniqueConstraint: false,
      maxTransactionDurationMs: Number.POSITIVE_INFINITY,
    };
  }

  async transaction<T>(fn: (tx: StorageTransaction) => Promise<T>): Promise<T> {
    const tx: StorageTransaction = {
      query: <R>(): Promise<R[]> => Promise.resolve([]),
      execute: (): Promise<void> => Promise.resolve(),
    };
    let result: T;
    try {
      result = await fn(tx);
    } catch (error) {
      this.beforeSettle();
      this.rolledBack += 1;
      throw error;
    }
    this.beforeSettle();
    if (this.commitError !== undefined) {
      this.rolledBack += 1;
      throw this.commitError;
    }
    this.committed += 1;
    return result;
  }

  close(): Promise<void> {
    return Promise.resolve();
  }

  stats(): { committed: number; rolledBack: number } {
    return { committed: this.committed, rolledBack: this.rolledBack };
  }
}

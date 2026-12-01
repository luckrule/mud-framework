import { describe, expect, test } from 'bun:test';
import { existsSync } from 'node:fs';

import {
  isProcessAlive,
  rejectionOf,
  sleep,
  tempDatabase,
} from 'mud-framework-test-support';

import type { ServerExitStatus } from '../../packages/core/src/index.ts';
import { createInMemoryChannelPair } from '../../packages/core/src/ipc/channel.ts';
import { SqliteBackend } from '../../packages/storage-sqlite/src/index.ts';

import {
  call,
  createPortal,
  REPLY_TIMEOUT_MS,
  realProcessTestTimeout,
  serverPids,
  settleWithin,
  stopQuietly,
  stopQuietlyBudgetMs,
  urlOf,
} from './support/two-process-harness.ts';

const START_TIMEOUT_MS = 10_000;
const STUB_STOP_TIMEOUT_MS = 20;
const START_SETTLE_TIMEOUT_MS = 2000;
const RESTART_WINDOW_MS = 300;
const OBSERVED_EXIT_TIMEOUT_MS = 100;

describe('two-process startup and stop', () => {
  test.each(['throw', 'pending'] as const)(
    'cleanup reports a %s stop without replacing the test failure',
    async (outcome) => {
      const database = tempDatabase({ prefix: 'mud-cleanup-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
        startTimeoutMs: START_TIMEOUT_MS,
      });
      const realStop = portal.layer.stop.bind(portal.layer);
      const original = new Error('original assertion failure');
      const stopFailure = new Error('stop failed');
      let removals = 0;
      try {
        await portal.layer.start();
        const pids = serverPids(portal.logs);
        expect(pids.length).toBeGreaterThan(0);
        portal.layer.stop = () =>
          outcome === 'throw'
            ? Promise.reject(stopFailure)
            : new Promise<void>(() => undefined);
        const error = await rejectionOf(
          stopQuietly(portal, {
            stopTimeoutMs: STUB_STOP_TIMEOUT_MS,
            failure: original,
            remove: () => {
              removals += 1;
              database.remove();
            },
          }),
        );
        expect(error).toBeInstanceOf(AggregateError);
        if (!(error instanceof AggregateError)) {
          throw error;
        }
        expect(error.errors).toContain(original);
        expect(
          error.errors.some(
            (problem: unknown) =>
              problem instanceof Error &&
              (problem.message.includes('stop failed') ||
                problem.message.includes('layer stop')),
          ),
        ).toBe(true);
        expect(pids.every((pid) => !isProcessAlive(pid))).toBe(true);
        expect(removals).toBe(0);
        expect(existsSync(database.directory)).toBe(true);
      } finally {
        portal.layer.stop = realStop;
        await stopQuietly(portal);
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        START_TIMEOUT_MS,
        stopQuietlyBudgetMs({ stopTimeoutMs: STUB_STOP_TIMEOUT_MS }),
      ],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );

  test.each(['late', 'pending', 'unobserved'] as const)(
    'cleanup needs observed exit after kill (%s)',
    async (outcome) => {
      const database = tempDatabase({ prefix: 'mud-cleanup-exit-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
      });
      const [channel] = createInMemoryChannelPair();
      const exited = Promise.withResolvers<ServerExitStatus>();
      const killed = Promise.withResolvers<void>();
      const target = {
        ...portal,
        servers: [
          {
            channel,
            exited: exited.promise,
            lastExit: () => undefined,
            kill: () => killed.resolve(),
          },
        ],
      };
      let readers = 0;
      let removals = 0;
      const stopping = stopQuietly(target, {
        exitTimeoutMs: OBSERVED_EXIT_TIMEOUT_MS,
      }).then(async () => {
        readers += 1;
        const reader = SqliteBackend.open({ filename: database.path });
        await reader.close();
        database.remove();
        removals += 1;
        return undefined;
      });
      void stopping.catch(() => undefined);
      try {
        const first = await Promise.race([
          killed.promise.then(() => 'kill requested'),
          stopping.then(
            () => 'returned',
            () => 'rejected',
          ),
        ]);
        expect(first).toBe('kill requested');
        if (outcome === 'late') {
          exited.resolve({ code: 0, signal: null, observed: true });
          await stopping;
          expect(readers).toBe(1);
          expect(removals).toBe(1);
        } else {
          if (outcome === 'unobserved') {
            exited.resolve({ code: null, signal: null, observed: false });
          }
          const error = await rejectionOf(stopping);
          expect(error.message).toContain(`preserved ${database.directory}`);
          expect(readers).toBe(0);
          expect(removals).toBe(0);
          expect(existsSync(database.directory)).toBe(true);
        }
      } finally {
        exited.resolve({ code: 0, signal: null, observed: true });
        await stopping.catch(() => undefined);
        await portal.layer.stop();
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        stopQuietlyBudgetMs({ exitTimeoutMs: OBSERVED_EXIT_TIMEOUT_MS }),
      ],
      // The finalizer reuses the already-awaited layer stop promise.
      cleanupMs: 0,
    }),
  );

  test.each(['success', 'failure'] as const)(
    'cleanup runs removal after observed exit and preserves removal errors (%s)',
    async (outcome) => {
      const database = tempDatabase({ prefix: 'mud-cleanup-remove-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
      });
      const [channel] = createInMemoryChannelPair();
      const exit: ServerExitStatus = { code: 0, signal: null, observed: true };
      const original = new Error('original assertion failure');
      const removeFailure = new Error('remove failed');
      let kills = 0;
      let removals = 0;
      const target = {
        ...portal,
        servers: [
          {
            channel,
            exited: Promise.resolve(exit),
            lastExit: () => exit,
            kill: () => {
              kills += 1;
            },
          },
        ],
      };
      try {
        const cleaning = stopQuietly(target, {
          failure: original,
          remove: () => {
            removals += 1;
            if (outcome === 'failure') {
              throw removeFailure;
            }
            database.remove();
          },
        });
        if (outcome === 'failure') {
          const error = await rejectionOf(cleaning);
          expect(error).toBeInstanceOf(AggregateError);
          if (!(error instanceof AggregateError)) {
            throw error;
          }
          expect(error.errors).toContain(original);
          expect(error.errors).toContain(removeFailure);
          expect(existsSync(database.directory)).toBe(true);
        } else {
          await cleaning;
          expect(existsSync(database.directory)).toBe(false);
        }
        expect(removals).toBe(1);
        expect(kills).toBe(0);
      } finally {
        await portal.layer.stop();
        database.remove();
      }
    },
  );

  test(
    'a WebSocket request is executed by the Server process and its write lands in SQLite',
    async () => {
      const database = tempDatabase({ prefix: 'mud-two-process-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
        startTimeoutMs: START_TIMEOUT_MS,
      });
      let failure: unknown;
      try {
        await portal.layer.start();
        const url = urlOf(portal);

        const echoed = await call(url, {
          id: 'r1',
          method: 'echo',
          payload: { hello: 'world' },
        });
        expect(echoed).toEqual({
          id: 'r1',
          ok: true,
          result: { hello: 'world' },
        });

        const stored = await call(url, {
          id: 'r2',
          method: 'store',
          payload: 'note-1',
        });
        expect(stored).toEqual({
          id: 'r2',
          ok: true,
          result: { stored: 'note-1' },
        });

        // A failed stop or unobserved exit must not let this reader race a writer.
        await stopQuietly(portal);

        // The Portal never opened the file: this handle is a separate reader, so
        // the row proves the Server's commit outlived its own process.
        const reader = SqliteBackend.open({ filename: database.path });
        try {
          const rows = await reader.transaction((tx) =>
            tx.query<{ body: string }>('SELECT body FROM notes'),
          );
          expect(rows).toEqual([{ body: 'note-1' }]);
        } finally {
          await reader.close();
        }
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await stopQuietly(portal, { failure, remove: () => database.remove() });
      }
    },
    realProcessTestTimeout({
      waitsMs: [START_TIMEOUT_MS, REPLY_TIMEOUT_MS, REPLY_TIMEOUT_MS],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );

  test(
    'stop() returns only after the Server process has exited',
    async () => {
      const database = tempDatabase({ prefix: 'mud-two-process-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
        startTimeoutMs: START_TIMEOUT_MS,
      });
      let failure: unknown;
      try {
        await portal.layer.start();
        const url = urlOf(portal);
        await call(url, { id: 'r1', method: 'echo', payload: 'ping' });

        const pids = serverPids(portal.logs);
        const pid = pids.at(-1);
        if (pid === undefined) {
          throw new Error('the Server never reported a pid');
        }

        await portal.layer.stop();

        // A Server still running here would keep writing to the storage it no
        // longer exclusively owns.
        expect(isProcessAlive(pid)).toBe(false);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await stopQuietly(portal, { failure, remove: () => database.remove() });
      }
    },
    realProcessTestTimeout({
      // A bare `layer.stop()` ends within the layer's own shutdown waits,
      // which stopQuietly's budget sums.
      waitsMs: [START_TIMEOUT_MS, REPLY_TIMEOUT_MS, stopQuietlyBudgetMs()],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );

  test(
    'start() fails within a bounded time when the Server cannot boot',
    async () => {
      const database = tempDatabase({ prefix: 'mud-two-process-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'boot-fail',
        // Shortened from 1500/100 only to cut the fixed wait: with a 25ms base
        // the retries before the 500ms deadline still step through the immediate
        // restart and several backoffs (0, 25, 50, 100, 200, 400), so the same
        // bounded-start path is exercised, not bypassed.
        startTimeoutMs: 500,
        restartBackoffMs: 25,
      });
      const started = portal.layer.start();
      let failure: unknown;
      try {
        const outcome = await settleWithin(started, START_SETTLE_TIMEOUT_MS);
        // A readiness barrier that never lifts must fail the start, not leave the
        // caller waiting forever behind a restart loop.
        expect(outcome).toBe('rejected');
        const attemptsAtFailure = portal.spawns();
        expect(attemptsAtFailure).toBeGreaterThan(0);

        // The restart loop must stop with the failure: continuing to spawn on a
        // configuration error is the "unbounded restart" this scenario is for.
        // 300ms is many retry cycles at this backoff base, so any restart that
        // survived the failure would still be seen here.
        await sleep(RESTART_WINDOW_MS);
        expect(portal.spawns()).toBe(attemptsAtFailure);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        // `close()` rejects a start still waiting for `ready`, so the race above
        // must not leave an unhandled rejection behind.
        started.catch(() => undefined);
        await stopQuietly(portal, { failure, remove: () => database.remove() });
      }
    },
    realProcessTestTimeout({
      waitsMs: [START_SETTLE_TIMEOUT_MS, RESTART_WINDOW_MS],
      cleanupMs: stopQuietlyBudgetMs(),
    }),
  );
});

import { describe, expect, jest, spyOn, test } from 'bun:test';

import { MAX_TIMER_DELAY_MS } from '../shared/validation.ts';
import {
  BusinessError,
  FrameworkTimeoutError,
  RequestCancelledError,
} from '../shared/wire-codes.ts';
import type { StorageBackend } from '../storage/types.ts';
import { rejectionOf } from '../testing/common.ts';
import {
  HookedCommitBackend,
  deferred,
  parseLines,
  quietDispatcher,
} from '../testing/dispatcher.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { Dispatcher } from './dispatcher.ts';
import type { DispatchResult } from './dispatcher.ts';

const DEADLINE_START_MS = 1_000;
const DEADLINE_TIMEOUT_MS = 1_000;
const DISCARDED_FAILURE_MSG =
  'transaction failed but the request ended as a timeout or cancel';

function nextTurn(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

async function withFakeTimers(run: () => Promise<void>): Promise<void> {
  jest.useFakeTimers();
  try {
    await run();
  } finally {
    jest.clearAllTimers();
    jest.useRealTimers();
  }
}

async function withDeadlineClock(
  run: (clock: { now: number }) => Promise<void>,
): Promise<void> {
  jest.useFakeTimers();
  const clock = { now: DEADLINE_START_MS };
  const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
  try {
    await run(clock);
  } finally {
    spy.mockRestore();
    jest.useRealTimers();
  }
}

/**
 * Dispatches a committing handler whose transaction settles `settledAtOffsetMs`
 * after the dispatcher recorded `startedAt`; with `commitError` the COMMIT
 * fails at that instant instead of committing.
 *
 * The dispatcher reads `performance.now()` for `startedAt`, `deadlineAt` and
 * the settlement time, so a stubbed clock pins all three and makes the boundary
 * reachable exactly. Real time never advances, so the deadline timer cannot
 * fire: only the post-race settlement check can time the request out.
 */
async function dispatchAt(
  settledAtOffsetMs: number,
  commitError?: Error,
): Promise<{
  result: DispatchResult | undefined;
  error: Error | undefined;
  stats: { committed: number; rolledBack: number };
  lostCommits: number;
  timeouts: number;
  aborted: boolean | undefined;
  /** Debug lines for a transaction failure the request's terminal state replaced. */
  discarded: Record<string, unknown>[];
}> {
  const clock = { now: DEADLINE_START_MS };
  const backend = new HookedCommitBackend(() => {
    clock.now = DEADLINE_START_MS + settledAtOffsetMs;
  }, commitError);
  const lines: string[] = [];
  const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
  try {
    const { dispatcher } = quietDispatcher(
      { backend, timeoutMs: DEADLINE_TIMEOUT_MS },
      lines,
      'debug',
    );
    let signal: AbortSignal | undefined;
    dispatcher.register(
      'commit-at',
      async (ctx) => {
        signal = ctx.signal;
        ctx.bindSession('session-1');
        ctx.emit('committed', { ok: true });
        return 'done';
      },
      { access: 'public', mayChangeSession: true },
    );
    let result: DispatchResult | undefined;
    let error: Error | undefined;
    try {
      result = await dispatcher.dispatch('commit-at', null);
    } catch (caught) {
      error = caught instanceof Error ? caught : new Error(String(caught));
    }
    const entries = parseLines(lines);
    return {
      result,
      error,
      stats: backend.stats(),
      lostCommits: entries.filter(
        (entry) => entry.code === 'CANCEL_LOST_TO_COMMIT',
      ).length,
      timeouts: entries.filter((entry) => entry.msg === 'request timed out')
        .length,
      aborted: signal?.aborted,
      discarded: entries.filter((entry) => entry.msg === DISCARDED_FAILURE_MSG),
    };
  } finally {
    spy.mockRestore();
  }
}

describe('Dispatcher.timeout', () => {
  test('keeps a 999.75ms budget active at 999ms without inflating the budget', async () => {
    await withDeadlineClock(async (clock) => {
      const backend = new MemoryStorageBackend();
      const { dispatcher, lines } = quietDispatcher({
        backend,
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      const entered = deferred<AbortSignal>();
      const release = deferred<void>();
      dispatcher.register(
        'fractional',
        async (ctx) => {
          entered.resolve(ctx.signal);
          await release.promise;
          return 'in time';
        },
        { access: 'public' },
      );
      const outcome = dispatcher
        .dispatch('fractional', null, { timeoutMs: 999.75 })
        .catch((error: unknown) => error);
      try {
        const signal = await entered.promise;
        clock.now = DEADLINE_START_MS + 999;
        jest.advanceTimersByTime(999);
        expect(signal.aborted).toBe(false);
        expect(
          parseLines(lines).filter(
            (entry) => entry.msg === 'request timed out',
          ),
        ).toHaveLength(0);

        clock.now = DEADLINE_START_MS + 999.5;
        release.resolve();
        expect(await outcome).toEqual({ result: 'in time' });
        expect(backend.stats()).toEqual({ committed: 1, rolledBack: 0 });
        expect(jest.getTimerCount()).toBe(0);
      } finally {
        release.resolve();
        await outcome;
        await dispatcher.close();
      }
    });
  });

  test.each([
    [999.75, 999.5],
    [1000, 999.75],
    [0.25, 0.125],
  ] as const)(
    'rechecks an early timer for a %dms budget before settling',
    async (budget, earlyElapsed) => {
      await withDeadlineClock(async (clock) => {
        const backend = new MemoryStorageBackend();
        const { dispatcher, lines } = quietDispatcher({
          backend,
          timeoutMs: DEADLINE_TIMEOUT_MS,
        });
        const entered = deferred<AbortSignal>();
        const release = deferred<void>();
        const handlerDone = deferred<void>();
        dispatcher.register(
          'fractional',
          async (ctx) => {
            entered.resolve(ctx.signal);
            await release.promise;
            handlerDone.resolve();
            return 'late';
          },
          { access: 'public' },
        );
        const pending = dispatcher.dispatch('fractional', null, {
          timeoutMs: budget,
        });
        let settled = false;
        void pending.then(
          () => {
            settled = true;
            return undefined;
          },
          () => {
            settled = true;
            return undefined;
          },
        );
        const signal = await entered.promise;

        clock.now = DEADLINE_START_MS + earlyElapsed;
        jest.advanceTimersByTime(Math.ceil(budget));
        expect(settled).toBe(false);
        expect(signal.aborted).toBe(false);
        expect(
          parseLines(lines).filter(
            (entry) => entry.msg === 'request timed out',
          ),
        ).toHaveLength(0);
        expect(jest.getTimerCount()).toBe(1);

        clock.now = DEADLINE_START_MS + budget;
        jest.advanceTimersByTime(1);
        const error = await rejectionOf(pending);
        expect(error).toBeInstanceOf(FrameworkTimeoutError);
        expect(error).toMatchObject({
          code: 'FRAMEWORK_TIMEOUT',
          timeoutMs: budget,
        });
        expect(signal.aborted).toBe(true);
        expect(
          parseLines(lines).filter(
            (entry) => entry.msg === 'request timed out',
          ),
        ).toHaveLength(1);
        expect(jest.getTimerCount()).toBe(0);

        release.resolve();
        await handlerDone.promise;
        await Promise.resolve();
        await Promise.resolve();
        expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
        await dispatcher.close();
      });
    },
  );

  test('fails the request at the timeout and invalidates later writes', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend();
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 10 });
      const entered = deferred<void>();
      const release = deferred<void>();
      const handlerDone = deferred<void>();
      let lateWriteError = '';

      dispatcher.register(
        'slow',
        async (ctx) => {
          entered.resolve();
          await release.promise;
          try {
            await ctx.storage.execute('INSERT 1');
            lateWriteError = 'write was accepted';
          } catch (error) {
            lateWriteError =
              error instanceof Error ? error.message : String(error);
          }
          handlerDone.resolve();
          return 'late result';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null);
      await entered.promise;
      jest.advanceTimersByTime(10);
      const error = await rejectionOf(pending);
      release.resolve();
      await handlerDone.promise;
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      expect(lateWriteError).toMatch(/expired/);
      expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
    });
  });

  test.each(['timed out', 'cancelled'] as const)(
    'does not start a queued handler after the request was %s',
    async (terminal) => {
      await withFakeTimers(async () => {
        const writes: string[] = [];
        const backend = new MemoryStorageBackend({
          capabilities: { concurrency: 'single' },
          handler: (sql) => {
            writes.push(sql);
            return [];
          },
        });
        const { dispatcher, lines } = quietDispatcher({
          backend,
          timeoutMs: 1000,
        });
        const entered = deferred<void>();
        const release = deferred<void>();
        const calls: string[] = [];

        dispatcher.register(
          'first',
          async (ctx) => {
            calls.push('first');
            await ctx.storage.execute('first write');
            entered.resolve();
            await release.promise;
            return 'first result';
          },
          { access: 'public' },
        );
        dispatcher.register(
          'second',
          async (ctx) => {
            calls.push('second');
            await ctx.storage.execute('second write');
            return 'second result';
          },
          { access: 'public' },
        );

        const first = dispatcher.dispatch('first', null);
        await entered.promise;
        // Accepted while the backend slot is held; its terminal state is reached
        // before the slot frees up.
        const second = rejectionOf(
          terminal === 'timed out'
            ? dispatcher.dispatch('second', null, { timeoutMs: 10 })
            : dispatcher.dispatch('second', null, { requestId: 'queued' }),
        );
        if (terminal === 'timed out') {
          jest.advanceTimersByTime(10);
        } else {
          // A disconnect for the queued request: its transaction callback has not
          // run yet, so it must not start the handler when the slot frees up.
          expect(dispatcher.cancel('queued', 'TRANSPORT_CLOSED')).toBe(true);
        }
        release.resolve();
        expect(await first).toEqual({ result: 'first result' });
        const error = await second;
        if (terminal === 'cancelled') {
          await nextTurn();
        }

        // The handler must not start after its terminal state; the queued
        // transaction still rolls back instead of committing.
        expect(calls).toEqual(['first']);
        expect(writes).toEqual(['first write']);
        expect(error).toBeInstanceOf(
          terminal === 'timed out'
            ? FrameworkTimeoutError
            : RequestCancelledError,
        );
        expect(backend.stats()).toEqual({ committed: 1, rolledBack: 1 });
        if (terminal === 'timed out') {
          expect(
            parseLines(lines).filter(
              (entry) => entry.msg === 'request timed out',
            ),
          ).toHaveLength(1);

          // The slot is free again and the dispatcher keeps working.
          dispatcher.register('third', async () => 'third result', {
            access: 'public',
          });
          expect(await dispatcher.dispatch('third', null)).toEqual({
            result: 'third result',
          });
          expect(backend.stats()).toEqual({ committed: 2, rolledBack: 1 });
        }
      });
    },
  );

  test.each([
    ['business error', new BusinessError('LOOK_FAILED', 'look failed')],
    ['ordinary error', new Error('handler failed')],
  ] as const)(
    'a %s thrown after the deadline is reported as a timeout',
    async (_kind, handlerError) => {
      const clock = { now: DEADLINE_START_MS };
      const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
      try {
        const backend = new MemoryStorageBackend();
        const { dispatcher } = quietDispatcher({
          backend,
          timeoutMs: DEADLINE_TIMEOUT_MS,
        });
        dispatcher.register(
          'late-failure',
          async () => {
            clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS;
            throw handlerError;
          },
          { access: 'public' },
        );

        const error = await rejectionOf(
          dispatcher.dispatch('late-failure', null),
        );

        expect(error).toBeInstanceOf(FrameworkTimeoutError);
        expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
      } finally {
        spy.mockRestore();
      }
    },
  );

  test('a business error whose ROLLBACK settles past the deadline is reported as a timeout', async () => {
    const clock = { now: DEADLINE_START_MS };
    // The handler fails before the deadline; only the ROLLBACK crosses it, as a
    // synchronous ROLLBACK that holds the event loop would.
    const backend = new HookedCommitBackend(() => {
      clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS;
    });
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      const { dispatcher, lines } = quietDispatcher({
        backend,
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      let signal: AbortSignal | undefined;
      dispatcher.register(
        'look',
        async (ctx) => {
          signal = ctx.signal;
          throw new BusinessError('LOOK_FAILED', 'look failed');
        },
        { access: 'public' },
      );

      const error = await rejectionOf(dispatcher.dispatch('look', null));

      // Any transaction failure first seen at the deadline loses to the
      // timeout, the business code included.
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      expect(signal?.aborted).toBe(true);
      expect(signal?.reason).toBe('timeout');
      expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
      expect(
        parseLines(lines).filter((entry) => entry.msg === 'request timed out'),
      ).toHaveLength(1);
    } finally {
      spy.mockRestore();
    }
  });

  test.each(['returns', 'throws'] as const)(
    'an accepted cancel wins when the handler %s after the deadline',
    async (settlement) => {
      const clock = { now: DEADLINE_START_MS };
      const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
      try {
        const backend = new MemoryStorageBackend();
        const { dispatcher, lines } = quietDispatcher({
          backend,
          timeoutMs: DEADLINE_TIMEOUT_MS,
        });
        let accepted = false;
        let reason: unknown;
        dispatcher.register(
          'cancel-first',
          async (ctx) => {
            accepted = dispatcher.cancel(ctx.requestId, 'TRANSPORT_CLOSED');
            clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS;
            reason = ctx.signal.reason;
            if (settlement === 'throws') {
              throw new BusinessError('LOOK_FAILED', 'look failed');
            }
            return 'late';
          },
          { access: 'public' },
        );

        const error = await rejectionOf(
          dispatcher.dispatch('cancel-first', null),
        );
        await nextTurn();

        expect(accepted).toBe(true);
        expect(error).toBeInstanceOf(RequestCancelledError);
        expect(error).toMatchObject({ code: 'TRANSPORT_CLOSED' });
        expect(reason).toBe('TRANSPORT_CLOSED');
        expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
        expect(
          parseLines(lines).filter(
            (entry) => entry.msg === 'request timed out',
          ),
        ).toHaveLength(0);
      } finally {
        spy.mockRestore();
      }
    },
  );

  test('rolls back when synchronous handler work outlives the timeout', async () => {
    const clock = { now: DEADLINE_START_MS };
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      const backend = new MemoryStorageBackend();
      const { dispatcher, lines } = quietDispatcher({
        backend,
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      let returned = false;
      dispatcher.register(
        'block',
        async () => {
          // Stands in for synchronous work past the deadline: the clock moves,
          // but the timer cannot fire before the handler returns.
          clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS + 30;
          returned = true;
          return 'late';
        },
        { access: 'public' },
      );

      const error = await rejectionOf(dispatcher.dispatch('block', null));

      // The handler did run, but the deadline check before returning from the
      // transaction callback must roll its outcome back, not commit it.
      expect(returned).toBe(true);
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.timeoutMs).toBe(DEADLINE_TIMEOUT_MS);
      }
      expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
      const timedOut = parseLines(lines).filter(
        (entry) => entry.msg === 'request timed out',
      );
      expect(timedOut).toHaveLength(1);
      expect(timedOut[0]).toMatchObject({
        level: 'warn',
        method: 'block',
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
    } finally {
      spy.mockRestore();
    }
  });

  test('times out when a synchronous COMMIT outlives the deadline', async () => {
    // The clock moves only when the COMMIT settles, as it would for a COMMIT
    // that holds the event loop, so real time cannot change the outcome.
    const clock = { now: DEADLINE_START_MS };
    const backend = new HookedCommitBackend(() => {
      clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS + 30;
    });
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      // `session change recorded` is a debug line.
      const { dispatcher, lines } = quietDispatcher(
        { backend, timeoutMs: DEADLINE_TIMEOUT_MS },
        [],
        'debug',
      );
      dispatcher.register(
        'commit-block',
        async (ctx) => {
          ctx.bindSession('session-1');
          ctx.emit('committed', { ok: true });
          return 'done';
        },
        { access: 'public', mayChangeSession: true },
      );

      const error = await rejectionOf(
        dispatcher.dispatch('commit-block', null, {
          requestId: 'r-busy-commit',
        }),
      );

      // The COMMIT cannot be aborted, but the request must still end as a
      // timeout: the deadline passed before the transaction settled.
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.requestId).toBe('r-busy-commit');
        expect(error.code).toBe('FRAMEWORK_TIMEOUT');
        expect(error.timeoutMs).toBe(DEADLINE_TIMEOUT_MS);
      }
      // The commit is durable, so the log must say so instead of implying a
      // rollback.
      expect(backend.stats()).toEqual({ committed: 1, rolledBack: 0 });
      const entries = parseLines(lines);
      expect(
        entries.filter((entry) => entry.msg === 'request timed out'),
      ).toHaveLength(1);
      const lost = entries.filter(
        (entry) => entry.code === 'CANCEL_LOST_TO_COMMIT',
      );
      expect(lost).toHaveLength(1);
      expect(lost[0]).toMatchObject({
        level: 'warn',
        requestId: 'r-busy-commit',
        msg: 'transaction committed but the request ended as a timeout or cancel',
      });
      // The buffered session change and event belong to the success path; the
      // timeout outcome must not hand either back.
      expect(
        entries.filter((entry) => entry.msg === 'session change recorded'),
      ).toHaveLength(0);
      // The request is already terminal, so a later cancel has nothing to
      // accept.
      expect(dispatcher.cancel('r-busy-commit', 'TRANSPORT_CLOSED')).toBe(
        false,
      );
    } finally {
      spy.mockRestore();
    }
  });

  test('times out when a synchronous COMMIT outlives the deadline and then fails', async () => {
    // The clock moves only when the COMMIT settles, as it would for a COMMIT
    // that holds the event loop, so real time cannot change the outcome.
    const clock = { now: DEADLINE_START_MS };
    const backend = new HookedCommitBackend(() => {
      clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS + 30;
    }, new Error('commit failed'));
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      const { dispatcher, lines } = quietDispatcher({
        backend,
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      let signal: AbortSignal | undefined;
      dispatcher.register(
        'commit-fail',
        async (ctx) => {
          signal = ctx.signal;
          ctx.emit('never.sent', null);
          return 'done';
        },
        { access: 'public' },
      );

      const error = await rejectionOf(
        dispatcher.dispatch('commit-fail', null, {
          requestId: 'r-commit-fail',
        }),
      );

      // The deadline passed while the COMMIT held the event loop, so the
      // failure it then reports is not the request's outcome: the timeout is.
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      expect(error).toMatchObject({
        code: 'FRAMEWORK_TIMEOUT',
        requestId: 'r-commit-fail',
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      expect(signal?.aborted).toBe(true);
      expect(signal?.reason).toBe('timeout');
      expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
      const entries = parseLines(lines);
      const timedOut = entries.filter(
        (entry) => entry.msg === 'request timed out',
      );
      expect(timedOut).toHaveLength(1);
      expect(timedOut[0]).toMatchObject({
        level: 'warn',
        requestId: 'r-commit-fail',
        method: 'commit-fail',
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      // Nothing committed, so there is no lost commit to report.
      expect(
        entries.filter((entry) => entry.code === 'CANCEL_LOST_TO_COMMIT'),
      ).toHaveLength(0);
      expect(dispatcher.cancel('r-commit-fail', 'TRANSPORT_CLOSED')).toBe(
        false,
      );
    } finally {
      spy.mockRestore();
    }
  });

  test('a commit that finishes before the deadline still succeeds', async () => {
    // The COMMIT takes 10ms on the pinned clock and still settles well before
    // the deadline: a slow COMMIT is not a late one.
    const clock = { now: DEADLINE_START_MS };
    const backend = new HookedCommitBackend(() => {
      clock.now = DEADLINE_START_MS + 10;
    });
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      const { dispatcher, lines } = quietDispatcher({
        backend,
        timeoutMs: DEADLINE_TIMEOUT_MS,
      });
      dispatcher.register(
        'commit-ok',
        async (ctx) => {
          ctx.bindSession('session-1');
          ctx.emit('committed', { ok: true });
          return 'done';
        },
        { access: 'public', mayChangeSession: true },
      );

      expect(
        await dispatcher.dispatch('commit-ok', null, {
          connectionId: 'conn-1',
        }),
      ).toEqual({
        result: 'done',
        sessionChange: { type: 'bind', sessionId: 'session-1' },
        events: [
          {
            targets: [{ kind: 'connection', connectionId: 'conn-1' }],
            event: 'committed',
            payload: { ok: true },
          },
        ],
      });
      expect(backend.stats()).toEqual({ committed: 1, rolledBack: 0 });
      expect(
        parseLines(lines).filter(
          (entry) => entry.code === 'CANCEL_LOST_TO_COMMIT',
        ),
      ).toHaveLength(0);
    } finally {
      spy.mockRestore();
    }
  });

  describe('commit settlement against the deadline', () => {
    test('settling exactly at the deadline is a timeout', async () => {
      const { result, error, stats, lostCommits } = await dispatchAt(1_000);

      // `>=`, not `>`: a settlement the dispatcher only sees at the deadline is
      // treated as late. The commit is durable, so it must be logged as lost,
      // and no result, session change or event may reach the caller.
      expect(result).toBeUndefined();
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      expect(stats).toEqual({ committed: 1, rolledBack: 0 });
      expect(lostCommits).toBe(1);
    });

    test('settling one millisecond before the deadline succeeds', async () => {
      const { result, error, stats, lostCommits } = await dispatchAt(999);

      expect(error).toBeUndefined();
      expect(result).toEqual({
        result: 'done',
        sessionChange: { type: 'bind', sessionId: 'session-1' },
        events: [
          {
            targets: [{ kind: 'connection', connectionId: '' }],
            event: 'committed',
            payload: { ok: true },
          },
        ],
      });
      expect(stats).toEqual({ committed: 1, rolledBack: 0 });
      expect(lostCommits).toBe(0);
    });

    test('a COMMIT failing exactly at the deadline is a timeout', async () => {
      const { result, error, stats, lostCommits, timeouts, aborted } =
        await dispatchAt(1_000, new Error('commit failed'));

      // The same `>=` as a commit: a failure first seen at the deadline belongs
      // to a request that already timed out.
      expect(result).toBeUndefined();
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      expect(stats).toEqual({ committed: 0, rolledBack: 1 });
      expect(lostCommits).toBe(0);
      expect(timeouts).toBe(1);
      expect(aborted).toBe(true);
    });

    test('logs at debug the COMMIT failure a timeout replaced', async () => {
      const replaced = await dispatchAt(1_000, new Error('commit failed'));
      const kept = await dispatchAt(999, new Error('commit failed'));

      // The timeout carries no trace of why the COMMIT failed, so the failure
      // itself is logged; one that stays the outcome is reported with it.
      expect(replaced.error).toBeInstanceOf(FrameworkTimeoutError);
      expect(replaced.discarded).toHaveLength(1);
      expect(replaced.discarded[0]).toMatchObject({
        level: 'debug',
        reason: 'commit failed',
      });
      expect(kept.discarded).toEqual([]);
    });

    test('a COMMIT failing one millisecond before the deadline keeps its error', async () => {
      const failure = new Error('commit failed');
      const { result, error, timeouts, aborted } = await dispatchAt(
        999,
        failure,
      );

      expect(result).toBeUndefined();
      expect(error).toBe(failure);
      expect(timeouts).toBe(0);
      expect(aborted).toBe(false);
    });
  });

  test('logs no replaced failure when the handler throws synchronously past the deadline', async () => {
    const clock = { now: DEADLINE_START_MS };
    const spy = spyOn(performance, 'now').mockImplementation(() => clock.now);
    try {
      // Hands back the callback's own promise, so the transaction has already
      // failed by the time `transaction()` returns.
      const backend: StorageBackend = {
        capabilities: () => ({
          transactions: 'full',
          concurrency: 'pooled',
          snapshotRead: true,
          uniqueConstraint: false,
          maxTransactionDurationMs: Number.POSITIVE_INFINITY,
        }),
        transaction: (fn) =>
          fn({
            query: () => Promise.resolve([]),
            execute: () => Promise.resolve(),
          }),
        close: () => Promise.resolve(),
      };
      const { dispatcher, lines } = quietDispatcher(
        { backend, timeoutMs: DEADLINE_TIMEOUT_MS },
        [],
        'debug',
      );
      dispatcher.register(
        'late-throw',
        () => {
          clock.now = DEADLINE_START_MS + DEADLINE_TIMEOUT_MS;
          throw new Error('handler failed');
        },
        { access: 'public' },
      );

      const error = await rejectionOf(dispatcher.dispatch('late-throw', null));

      // The callback's expiry check timed the request out before failing the
      // transaction, so that failure replaced nothing.
      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      const entries = parseLines(lines);
      expect(
        entries.filter((entry) => entry.msg === 'request timed out'),
      ).toHaveLength(1);
      expect(
        entries.filter((entry) => entry.msg === DISCARDED_FAILURE_MSG),
      ).toEqual([]);
    } finally {
      spy.mockRestore();
    }
  });

  test('logs no replaced failure when the transaction fails after an accepted cancel', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher, lines } = quietDispatcher(
      { backend, timeoutMs: 1000 },
      [],
      'debug',
    );
    const entered = deferred<void>();
    const release = deferred<void>();
    dispatcher.register(
      'look',
      async () => {
        entered.resolve();
        await release.promise;
        throw new BusinessError('LOOK_FAILED', 'look failed');
      },
      { access: 'public' },
    );

    const pending = dispatcher.dispatch('look', null, { requestId: 'r-first' });
    await entered.promise;
    expect(dispatcher.cancel('r-first', 'TRANSPORT_CLOSED')).toBe(true);
    const error = await rejectionOf(pending);
    release.resolve();
    await nextTurn();

    // The transaction failed only after the cancel ended the request.
    expect(error).toBeInstanceOf(RequestCancelledError);
    expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
    expect(
      parseLines(lines).filter((entry) => entry.msg === DISCARDED_FAILURE_MSG),
    ).toEqual([]);
  });

  test('uses the smaller of the configured timeout and the backend ceiling', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend({
        capabilities: { maxTransactionDurationMs: 5 },
      });
      const dispatcher = new Dispatcher({ backend, timeoutMs: 10_000 });
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null);
      await entered.promise;
      jest.advanceTimersByTime(5);
      const error = await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.timeoutMs).toBe(5);
        expect(error.code).toBe('FRAMEWORK_TIMEOUT');
      }
    });
  });

  test('rejects a non-finite or non-positive timeout', () => {
    const backend = new MemoryStorageBackend();

    expect(
      () => new Dispatcher({ backend, timeoutMs: Number.POSITIVE_INFINITY }),
    ).toThrow(/positive finite/);
    expect(() => new Dispatcher({ backend, timeoutMs: 0 })).toThrow(
      /positive finite/,
    );
    expect(() => new Dispatcher({ backend, timeoutMs: -1 })).toThrow(
      /positive finite/,
    );
    expect(() => new Dispatcher({ backend, timeoutMs: Number.NaN })).toThrow(
      /positive finite/,
    );
    expect(
      () => new Dispatcher({ backend, timeoutMs: '5' as unknown as number }),
    ).toThrow(/positive finite/);
  });

  test('rejects a timeout above the largest setTimeout delay', () => {
    // Bun clamps a timer delay above 2^31-1 to 1ms: the longest
    // request deadline would become the shortest.
    const backend = new MemoryStorageBackend();

    expect(
      () => new Dispatcher({ backend, timeoutMs: MAX_TIMER_DELAY_MS + 1 }),
    ).toThrow(/timeoutMs must not exceed/);
    expect(
      () => new Dispatcher({ backend, timeoutMs: Number.MAX_SAFE_INTEGER }),
    ).toThrow(/timeoutMs must not exceed/);
  });

  test('accepts the largest setTimeout delay', () => {
    expect(
      () =>
        new Dispatcher({
          backend: new MemoryStorageBackend(),
          timeoutMs: MAX_TIMER_DELAY_MS,
        }),
    ).not.toThrow();
  });

  test('logs a timeout at warn with the effective timeout', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend({
        capabilities: { maxTransactionDurationMs: 5 },
      });
      const lines: string[] = [];
      const { dispatcher } = quietDispatcher(
        { backend, timeoutMs: 10_000 },
        lines,
      );
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null, { requestId: 'r1' });
      await entered.promise;
      jest.advanceTimersByTime(5);
      await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      const timedOut = parseLines(lines).filter(
        (entry) => entry.msg === 'request timed out',
      );
      expect(timedOut).toHaveLength(1);
      expect(timedOut[0]).toMatchObject({
        level: 'warn',
        requestId: 'r1',
        method: 'slow',
        timeoutMs: 5,
      });
    });
  });

  test('FrameworkTimeoutError carries the id that was actually used', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend();
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 10 });
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null, {
        requestId: 'given-id',
      });
      await entered.promise;
      jest.advanceTimersByTime(10);
      const error = await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.requestId).toBe('given-id');
      }
    });
  });

  test('meta.timeoutMs tightens the effective timeout', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend();
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 10_000 });
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null, { timeoutMs: 10 });
      await entered.promise;
      jest.advanceTimersByTime(10);
      const error = await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.timeoutMs).toBe(10);
      }
    });
  });

  test('meta.timeoutMs can never relax the configured ceiling', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend({
        capabilities: { maxTransactionDurationMs: 10_000 },
      });
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 15 });
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      // The override is far above the configured ceiling; the smaller value wins.
      const pending = dispatcher.dispatch('slow', null, { timeoutMs: 10_000 });
      await entered.promise;
      jest.advanceTimersByTime(15);
      const error = await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.timeoutMs).toBe(15);
      }
    });
  });

  test('meta.timeoutMs is also bounded by the backend ceiling', async () => {
    await withFakeTimers(async () => {
      const backend = new MemoryStorageBackend({
        capabilities: { maxTransactionDurationMs: 5 },
      });
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 10_000 });
      const entered = deferred<void>();
      const release = deferred<void>();
      dispatcher.register(
        'slow',
        async () => {
          entered.resolve();
          await release.promise;
          return 'late';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null, { timeoutMs: 500 });
      await entered.promise;
      jest.advanceTimersByTime(5);
      const error = await rejectionOf(pending);
      release.resolve();
      await nextTurn();

      expect(error).toBeInstanceOf(FrameworkTimeoutError);
      if (error instanceof FrameworkTimeoutError) {
        expect(error.timeoutMs).toBe(5);
      }
    });
  });
});

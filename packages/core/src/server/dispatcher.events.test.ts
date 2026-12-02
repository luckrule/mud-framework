import { describe, expect, jest, test } from 'bun:test';

import type { BufferedServerEvent } from '../shared/events.ts';
import type { StorageBackend } from '../storage/types.ts';
import { rejectionOf } from '../testing/common.ts';
import { quietDispatcher } from '../testing/dispatcher.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { EXPIRED_MESSAGE } from './dispatcher-scope.ts';
import type { DispatchResult } from './dispatcher.ts';

function eventsOf(result: DispatchResult): readonly BufferedServerEvent[] {
  return result.events ?? [];
}

describe('Dispatcher server events', () => {
  test('buffers ctx.emit for the request connection and returns it on success', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'look',
      (ctx) => {
        ctx.emit('room.description', { text: 'a cave' });
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('look', null, {
      connectionId: 'conn-1',
    });

    expect(outcome.result).toBe('ok');
    expect(eventsOf(outcome)).toEqual([
      {
        targets: [{ kind: 'connection', connectionId: 'conn-1' }],
        event: 'room.description',
        payload: { text: 'a cave' },
      },
    ]);
  });

  test('buffers ctx.emitToSession for a named session', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'tell',
      (ctx) => {
        ctx.emitToSession('session-2', 'chat.message', { text: 'hi' });
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('tell', null, {
      sessionId: 'session-1',
    });

    expect(eventsOf(outcome)).toEqual([
      {
        targets: [{ kind: 'session', sessionId: 'session-2' }],
        event: 'chat.message',
        payload: { text: 'hi' },
      },
    ]);
  });

  test('buffers ctx.emitToSessions as one entry addressed to every named session', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'announce',
      (ctx) => {
        ctx.emitToSessions(['session-2', 'session-3'], 'room.say', {
          text: 'hi',
        });
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('announce', null, {
      sessionId: 'session-1',
    });

    expect(eventsOf(outcome)).toEqual([
      {
        targets: [
          { kind: 'session', sessionId: 'session-2' },
          { kind: 'session', sessionId: 'session-3' },
        ],
        event: 'room.say',
        payload: { text: 'hi' },
      },
    ]);
  });

  test('buffers nothing for an empty target list', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'silent',
      (ctx) => {
        ctx.emitToSessions([], 'room.say', { text: 'nobody here' });
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('silent', null);

    expect(outcome).not.toHaveProperty('events');
  });

  test('keeps duplicate ids so a broadcast can deliver twice to one session', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'echo',
      (ctx) => {
        ctx.emitToSessions(['session-2', 'session-2'], 'ping', null);
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('echo', null, {
      sessionId: 'session-1',
    });

    expect(eventsOf(outcome)).toEqual([
      {
        targets: [
          { kind: 'session', sessionId: 'session-2' },
          { kind: 'session', sessionId: 'session-2' },
        ],
        event: 'ping',
        payload: null,
      },
    ]);
  });

  test('validates the event name and every session id of a broadcast', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    const errors: string[] = [];

    dispatcher.register(
      'invalid',
      (ctx) => {
        const loose = ctx as unknown as {
          emitToSessions: (ids: unknown, event: string) => void;
        };
        try {
          ctx.emitToSessions(['session-2'], '', null);
        } catch (error) {
          errors.push(error instanceof Error ? error.message : String(error));
        }
        try {
          ctx.emitToSessions(['session-2', ''], 'room.say', null);
        } catch (error) {
          errors.push(error instanceof Error ? error.message : String(error));
        }
        try {
          loose.emitToSessions('session-2', 'room.say');
        } catch (error) {
          errors.push(error instanceof Error ? error.message : String(error));
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('invalid', null);

    expect(errors).toEqual([
      'emitToSessions requires a non-empty event name',
      'emitToSessions requires non-empty session ids',
      'emitToSessions requires an array of session ids',
    ]);
    expect(outcome).not.toHaveProperty('events');
  });

  test('rejects non-string event and session targets before buffering', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    const errors: string[] = [];
    const sparseIds: unknown[] = [];
    sparseIds.length = 1;
    const attempt = (emit: () => void): void => {
      try {
        emit();
      } catch (error) {
        errors.push(error instanceof Error ? error.message : String(error));
      }
    };

    dispatcher.register(
      'invalid',
      (ctx) => {
        const loose = ctx as unknown as {
          emit(event: unknown, payload: unknown): void;
          emitToSession(
            sessionId: unknown,
            event: unknown,
            payload: unknown,
          ): void;
          emitToSessions(
            sessionIds: unknown,
            event: unknown,
            payload: unknown,
          ): void;
        };

        attempt(() => loose.emit(42, null));
        attempt(() => loose.emitToSession(42, 'ping', null));
        attempt(() => loose.emitToSession('session-1', 42, null));
        attempt(() => loose.emitToSessions([42], 'ping', null));
        attempt(() => loose.emitToSessions(sparseIds, 'ping', null));
        attempt(() => loose.emitToSessions([], 42, null));
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('invalid', null);

    expect(errors).toEqual([
      'emit requires a non-empty event name',
      'emitToSession requires a non-empty session id',
      'emit requires a non-empty event name',
      'emitToSessions requires non-empty session ids',
      'emitToSessions requires non-empty session ids',
      'emitToSessions requires a non-empty event name',
    ]);
    expect(outcome).not.toHaveProperty('events');
    expect(backend.stats()).toEqual({ committed: 1, rolledBack: 0 });
  });

  test('a broadcast counts as one buffered event against the cap', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({
      backend,
      timeoutMs: 1000,
      maxEventsPerRequest: 2,
    });
    let overflow = '';

    dispatcher.register(
      'wide',
      (ctx) => {
        ctx.emitToSessions(['s2', 's3', 's4'], 'room.say', null);
        ctx.emitToSession('s5', 'chat.message', null);
        try {
          ctx.emitToSessions(['s6'], 'third', null);
        } catch (error) {
          overflow = error instanceof Error ? error.message : String(error);
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('wide', null, {
      connectionId: 'conn-1',
    });

    expect(overflow).toBe('a request may emit at most 2 events');
    expect(eventsOf(outcome)).toHaveLength(2);
  });

  test('a broadcast wider than the cap still buffers as one entry', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'room',
      (ctx) => {
        ctx.emitToSessions(
          Array.from({ length: 1100 }, (_, index) => `session-${index}`),
          'room.say',
          null,
        );
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('room', null, {
      sessionId: 'session-1',
    });

    expect(eventsOf(outcome)).toHaveLength(1);
    expect(eventsOf(outcome)[0]?.targets).toHaveLength(1100);
  });

  test('preserves emission order across both targets', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'both',
      (ctx) => {
        ctx.emit('first', 1);
        ctx.emitToSession('session-2', 'second', 2);
        ctx.emit('third', 3);
        return Promise.resolve(null);
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('both', null, {
      connectionId: 'conn-1',
    });

    expect(eventsOf(outcome).map((event) => event.event)).toEqual([
      'first',
      'second',
      'third',
    ]);
  });

  test('returns no events field when the handler emitted nothing', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register('quiet', () => Promise.resolve('ok'), {
      access: 'public',
    });

    const outcome = await dispatcher.dispatch('quiet', null);

    expect(outcome).not.toHaveProperty('events');
  });

  test('discards buffered events when the handler throws', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'fail',
      (ctx) => {
        ctx.emit('never.sent', null);
        throw new Error('business failure');
      },
      { access: 'public' },
    );

    const error = await rejectionOf(
      dispatcher.dispatch('fail', null, { connectionId: 'conn-1' }),
    );

    expect(error.message).toBe('business failure');
    expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
  });

  test('discards buffered events when the commit fails', async () => {
    const backend: StorageBackend = {
      capabilities: () => ({
        transactions: 'full',
        concurrency: 'pooled',
        snapshotRead: true,
        uniqueConstraint: false,
        maxTransactionDurationMs: Number.POSITIVE_INFINITY,
      }),
      transaction: async (fn) => {
        await fn({
          query: () => Promise.resolve([]),
          execute: () => Promise.resolve(),
        });
        throw new Error('commit failed');
      },
      close: () => Promise.resolve(),
    };
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    dispatcher.register(
      'write',
      (ctx) => {
        ctx.emit('never.sent', null);
        return Promise.resolve('written');
      },
      { access: 'public' },
    );

    const error = await rejectionOf(
      dispatcher.dispatch('write', null, { connectionId: 'conn-1' }),
    );

    expect(error.message).toBe('commit failed');
  });

  test('rejects a post-timeout emit and keeps the request failed', async () => {
    jest.useFakeTimers();
    try {
      const backend = new MemoryStorageBackend();
      const { dispatcher } = quietDispatcher({ backend, timeoutMs: 10 });
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let lateError = '';

      dispatcher.register(
        'slow',
        async (ctx) => {
          entered.resolve();
          await release.promise;
          try {
            ctx.emit('late', null);
          } catch (error) {
            lateError = error instanceof Error ? error.message : String(error);
          }
          return 'late result';
        },
        { access: 'public' },
      );

      const pending = dispatcher.dispatch('slow', null);
      await entered.promise;
      jest.advanceTimersByTime(10);
      await rejectionOf(pending);
      release.resolve();
      await Promise.resolve();

      expect(lateError).toBe(EXPIRED_MESSAGE);
    } finally {
      jest.useRealTimers();
    }
  });

  test('rejects a post-cancel emit', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let lateError = '';

    dispatcher.register(
      'slow',
      async (ctx) => {
        entered.resolve();
        await release.promise;
        try {
          ctx.emit('late', null);
        } catch (error) {
          lateError = error instanceof Error ? error.message : String(error);
        }
        return 'done';
      },
      { access: 'public' },
    );

    const pending = dispatcher.dispatch('slow', null, {
      requestId: 'req-1',
    });
    await entered.promise;
    expect(dispatcher.cancel('req-1', 'TRANSPORT_CLOSED')).toBe(true);
    release.resolve();
    await rejectionOf(pending);
    expect(lateError).toBe(EXPIRED_MESSAGE);
  });

  test('rejects invalid event names and session ids', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    const errors: string[] = [];

    dispatcher.register(
      'invalid',
      (ctx) => {
        try {
          ctx.emit('', null);
        } catch (error) {
          errors.push(error instanceof Error ? error.message : String(error));
        }
        try {
          ctx.emitToSession('', 'chat.message', null);
        } catch (error) {
          errors.push(error instanceof Error ? error.message : String(error));
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('invalid', null);

    expect(errors).toEqual([
      'emit requires a non-empty event name',
      'emitToSession requires a non-empty session id',
    ]);
    expect(outcome).not.toHaveProperty('events');
  });

  test('caps the buffered events per request and lets the handler catch the overflow', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });
    let overflow = '';

    dispatcher.register(
      'spam',
      (ctx) => {
        for (let index = 0; index < 1025; index += 1) {
          try {
            ctx.emit('tick', index);
          } catch (error) {
            overflow = error instanceof Error ? error.message : String(error);
          }
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const outcome = await dispatcher.dispatch('spam', null, {
      connectionId: 'conn-1',
    });

    expect(overflow).toMatch(/at most 1024 events/);
    expect(eventsOf(outcome)).toHaveLength(1024);
  });

  test('overflow fails the request when the handler does not catch it', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({ backend, timeoutMs: 1000 });

    dispatcher.register(
      'spam',
      (ctx) => {
        for (let index = 0; index <= 1024; index += 1) {
          ctx.emit('tick', index);
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const error = await rejectionOf(dispatcher.dispatch('spam', null));

    expect(error.message).toMatch(/at most 1024 events/);
    expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
  });

  test('honours a configured maxEventsPerRequest across both emit paths and requests', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({
      backend,
      timeoutMs: 1000,
      maxEventsPerRequest: 2,
    });
    let overflow = '';

    dispatcher.register(
      'two',
      (ctx) => {
        ctx.emit('first', 1);
        ctx.emitToSession('session-2', 'second', 2);
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );
    dispatcher.register(
      'three',
      (ctx) => {
        for (let index = 0; index < 3; index += 1) {
          try {
            ctx.emit('tick', index);
          } catch (error) {
            overflow = error instanceof Error ? error.message : String(error);
          }
        }
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const first = await dispatcher.dispatch('two', null, {
      connectionId: 'conn-1',
    });
    // A second request starts from zero even though the first filled the cap.
    const second = await dispatcher.dispatch('two', null, {
      connectionId: 'conn-1',
    });
    const caught = await dispatcher.dispatch('three', null, {
      connectionId: 'conn-1',
    });

    expect(eventsOf(first)).toHaveLength(2);
    expect(eventsOf(second)).toHaveLength(2);
    expect(overflow).toBe('a request may emit at most 2 events');
    expect(eventsOf(caught)).toHaveLength(2);
  });

  test('fails a request that exceeds a configured maxEventsPerRequest', async () => {
    const backend = new MemoryStorageBackend();
    const { dispatcher } = quietDispatcher({
      backend,
      timeoutMs: 1000,
      maxEventsPerRequest: 2,
    });

    dispatcher.register(
      'three',
      (ctx) => {
        ctx.emit('one', 1);
        ctx.emit('two', 2);
        ctx.emit('three', 3);
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    const error = await rejectionOf(
      dispatcher.dispatch('three', null, { connectionId: 'conn-1' }),
    );

    expect(error.message).toBe('a request may emit at most 2 events');
    expect(backend.stats()).toEqual({ committed: 0, rolledBack: 1 });
  });
});

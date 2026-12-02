import { describe, expect, test } from 'bun:test';
import { Buffer } from 'node:buffer';

import { withDeadline } from 'mud-framework-test-support';

import type { ServerEvent } from '../shared/events.ts';
import { parseFrame } from '../testing/common.ts';
import { sessionHarness as createSessionHarness } from '../testing/connection-layer.ts';
import { deliverServerEvent } from './connection-events.ts';
import { BACKLOG_CLOSED_REASON } from './connection-state.ts';
import type { EventDeliveryHost } from './event-frame.ts';

function sessionHarness(
  options: Parameters<typeof createSessionHarness>[0] = {},
) {
  const h = createSessionHarness(options);
  const { host } = h.layer as unknown as { readonly host: EventDeliveryHost };
  const deliveries: Promise<void>[] = [];
  const executing = Promise.withResolvers<void>();
  const execute = h.controlled.executor.execute.bind(h.controlled.executor);
  h.controlled.executor.execute = (request) => {
    const outcome = execute(request);
    if (request.method === 'hang') executing.resolve();
    return outcome;
  };
  return {
    ...h,
    executing: executing.promise,
    deliver: (event: ServerEvent): Promise<void> => {
      const delivery = deliverServerEvent(host, event);
      deliveries.push(delivery);
      return delivery;
    },
    eventsSettled: (): Promise<void[]> => Promise.all(deliveries),
    sessionWaitEntered: (connectionId: string): Promise<void> => {
      const entered = Promise.withResolvers<void>();
      const run = host.router.run.bind(host.router);
      host.router.run = (...args) => {
        const pending = run(...args);
        if (args[0] === connectionId) {
          host.router.run = run;
          entered.resolve();
        }
        return pending;
      };
      return entered.promise;
    },
  };
}

function connectionEvent(eventId: string, payload: unknown = 'x'): ServerEvent {
  return {
    eventId,
    targets: [{ kind: 'connection', connectionId: 'c1' }],
    event: 'note',
    payload,
  };
}

function sessionEvent(eventId: string, payload: unknown): ServerEvent {
  return {
    eventId,
    targets: [{ kind: 'session', sessionId: 's1' }],
    event: 'note',
    payload,
  };
}

function dropLines(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'EVENT_DROPPED');
}

function highLines(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'EVENT_BACKLOG_HIGH');
}

/** Wire size of the event frame a test emits with payload `'x'`. */
function eventBytes(eventId: string): number {
  return Buffer.byteLength(
    JSON.stringify({
      kind: 'event',
      eventId,
      event: 'note',
      payload: 'x',
    }),
    'utf8',
  );
}

function frameLabels(frames: readonly (string | Uint8Array)[]): unknown[] {
  return frames.map(parseFrame).map((frame) => frame.id ?? frame.eventId);
}

function disconnectLines(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'EVENT_BACKLOG_DISCONNECTED');
}

interface BoundCase {
  readonly bound: 'frame' | 'byte';
  readonly payload: unknown;
  readonly bounds: (frameBytes: number) => {
    readonly maxQueuedEvents: number;
    readonly maxQueuedEventBytes: number;
  };
}

const connectionBoundCases: readonly BoundCase[] = [
  {
    bound: 'frame',
    payload: 'x',
    bounds: () => ({ maxQueuedEvents: 2, maxQueuedEventBytes: 1_000_000 }),
  },
  {
    bound: 'byte',
    // Non-ASCII payload: its UTF-8 wire size is larger than its code-unit
    // length, so the charged size must follow the bytes the transport sends.
    payload: '洞穴',
    bounds: (frameBytes) => ({
      maxQueuedEvents: 100,
      maxQueuedEventBytes: frameBytes * 2,
    }),
  },
];

const sessionBoundCases: readonly BoundCase[] = [
  {
    bound: 'frame',
    payload: { text: 'held' },
    bounds: () => ({ maxQueuedEvents: 2, maxQueuedEventBytes: 1_000_000 }),
  },
  {
    bound: 'byte',
    // CJK payload: the UTF-8 frame is larger than its code-unit length, so only
    // a byte-based bound can be the one that trips here.
    payload: { text: '洞窟洞窟' },
    bounds: (frameBytes) => ({
      maxQueuedEvents: 100,
      maxQueuedEventBytes: frameBytes * 2,
    }),
  },
];

describe('ConnectionLayer event backlog bounds', () => {
  test.each(connectionBoundCases)(
    'closes the connection at the $bound bound instead of dropping the event',
    async ({ payload, bounds }) => {
      const frameBytes = Buffer.byteLength(
        JSON.stringify({
          kind: 'event',
          eventId: 'e:0',
          event: 'note',
          payload,
        }),
        'utf8',
      );
      const { maxQueuedEvents, maxQueuedEventBytes } = bounds(frameBytes);
      const h = sessionHarness({ maxQueuedEvents, maxQueuedEventBytes });
      await h.layer.start();
      h.transport.connect('c1');
      await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

      // The first event is on the wire but not settled (counted until it is);
      // the second fills the queue, so the third is the one that overflows.
      const held = h.transport.holdSends('c1');
      void h.deliver(connectionEvent('e:0', payload));
      void h.deliver(connectionEvent('e:1', payload));
      await held.entered;
      await h.deliver(connectionEvent('e:2', payload));

      // The frame is not discarded: the connection that could not accept it is
      // closed with the event-backlog reason so the client learns and reconnects.
      expect(h.transport.closedWith('c1')).toEqual({
        reason: 'event-backlog',
      });
      const disconnects = disconnectLines(h.logs());
      expect(disconnects).toHaveLength(1);
      expect(disconnects[0]).toMatchObject({
        level: 'warn',
        connectionId: 'c1',
        buffer: 'connection',
        eventId: 'e:2',
        event: 'note',
        queuedEvents: 2,
        queuedEventBytes: frameBytes * 2,
        maxQueuedEvents,
        maxQueuedEventBytes,
        closeReason: 'event-backlog',
      });
      expect(disconnects[0]).not.toHaveProperty('closeCode');
      expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);

      // The frame already handed to the transport is left to its own outcome;
      // the queued one is never written, because the connection is gone.
      held.release();
      await h.eventsSettled();
      expect(frameLabels(h.transport.sentTo('c1'))).toEqual(['bind', 'e:0']);
    },
  );

  test.each(sessionBoundCases)(
    'closes the Session holder at the Session $bound bound',
    async ({ payload, bounds }) => {
      const frameBytes = Buffer.byteLength(
        JSON.stringify({
          kind: 'event',
          eventId: 'e:1',
          event: 'note',
          payload,
        }),
        'utf8',
      );
      const { maxQueuedEvents, maxQueuedEventBytes } = bounds(frameBytes);
      const h = sessionHarness({ maxQueuedEvents, maxQueuedEventBytes });
      await h.layer.start();
      h.transport.connect('c1');
      await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

      // e:0 is handed to c1's connection queue and held there; e:1 and e:2 fill
      // the Session's own queue, so e:3 is the one the Session bound refuses.
      const held = h.transport.holdSends('c1');
      void h.deliver(sessionEvent('e:0', payload));
      await held.entered;
      void h.deliver(sessionEvent('e:1', payload));
      void h.deliver(sessionEvent('e:2', payload));
      await h.deliver(sessionEvent('e:3', payload));

      // The Session queue has no connection of its own, so the holder is the
      // connection to close.
      expect(h.transport.closedWith('c1')).toMatchObject({
        reason: 'event-backlog',
      });
      const disconnects = disconnectLines(h.logs());
      expect(disconnects).toHaveLength(1);
      expect(disconnects[0]).toMatchObject({
        buffer: 'session',
        connectionId: 'c1',
        sessionId: 's1',
        eventId: 'e:3',
        queuedEvents: 2,
        queuedEventBytes: frameBytes * 2,
        maxQueuedEvents,
        maxQueuedEventBytes,
      });
      expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);

      held.release();
      await h.eventsSettled();
      // Nothing more is written to the connection that overflowed.
      expect(frameLabels(h.transport.sentTo('c1'))).toEqual(['bind', 'e:0']);
    },
  );

  test('drops a Session event with no holder instead of closing anything', async () => {
    const h = sessionHarness({ maxQueuedEvents: 1 });
    await h.layer.start();
    h.transport.connect('c1');

    // No holder exists, so there is no connection to close: the overflow has no
    // target to act on and the event is the ordinary target-missing drop.
    await h.deliver(sessionEvent('e:0', 'x'));
    await h.deliver(sessionEvent('e:1', 'x'));

    expect(h.transport.closedWith('c1')).toBeUndefined();
    expect(disconnectLines(h.logs())).toEqual([]);
    expect(dropLines(h.logs()).map((line) => line.eventId)).toContain('e:1');
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(0);
  });

  test('logs an overflowed Session event when no holder exists', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 occupies the connection writer, so e:1 stays in the Session queue and
    // makes it full. The disconnect then removes the holder while the pump is
    // still blocked on e:0, which is the state the overflow branch handles.
    const held = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:0', 'x'));
    await held.entered;
    void h.deliver(sessionEvent('e:1', 'x'));
    await h.transport.disconnect('c1');
    void h.deliver(sessionEvent('e:2', 'x'));

    // e:2 is refused by the full queue, not delivered, and the refusal is a
    // target-missing drop: there is no holder left to close.
    expect(dropLines(h.logs())).toMatchObject([
      {
        eventId: 'e:2',
        targetKind: 'session',
        sessionId: 's1',
        reason: 'no connection holds the session',
        count: 1,
      },
    ]);
    expect(h.transport.closedWith('c1')).toBeUndefined();
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(0);

    held.release();
    await h.eventsSettled();
  });

  test('lets a request already executing settle instead of cancelling it', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // A hanging request occupies c1's writer and stays in flight while the
    // event that overflows the queue arrives.
    const hanging = h.transport.receive('c1', '{"id":"work","method":"hang"}');
    await h.executing;
    void h.deliver(connectionEvent('e:0'));
    await h.deliver(connectionEvent('e:1'));

    expect(h.transport.closedWith('c1')).toMatchObject({
      reason: 'event-backlog',
    });
    // The backlog close is not a client disconnect: the request keeps running,
    // and the executor was never asked to cancel it.
    expect(h.controlled.started).toContain('hang');
    expect(h.controlled.finished).not.toContain('hang');
    expect(h.controlled.cancelled).toEqual([]);

    h.controlled.release();
    await hanging;
    await h.eventsSettled();

    // It ran to completion; the result simply had nowhere to go.
    expect(h.controlled.finished).toContain('hang');
    expect(h.controlled.cancelled).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'TRANSPORT_SEND_FAILED'),
    ).toHaveLength(1);
  });

  test('a late successful bind after the backlog close cannot steal the live holder route', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
      sessionOf: (method) =>
        method === 'hang' || method === 'bind' ? 's1' : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    h.transport.deferCloseReport('c1');
    // This public login started unbound, so c2 can bind while it is pending.
    const login = h.transport.receive(
      'c1',
      '{"id":"old-login","method":"hang"}',
    );
    await h.executing;
    await h.transport.receive('c2', '{"id":"new-login","method":"bind"}');

    try {
      void h.deliver(connectionEvent('e:0'));
      await h.deliver(connectionEvent('e:1'));
      expect(h.transport.closedWith('c1')).toMatchObject({
        reason: 'event-backlog',
      });
      expect(h.controlled.finished).not.toContain('hang');
      h.controlled.release();
      await login;
      expect(h.controlled.finished).toContain('hang');
      await h.transport.receive('c2', '{"id":"before-report","method":"work"}');
      expect(h.controlled.requests.at(-1)?.sessionId).toBe('s1');

      await h.transport.reportClose('c1');
      await h.transport.receive('c2', '{"id":"after-report","method":"work"}');
      expect(h.controlled.requests.at(-1)?.sessionId).toBe('s1');
      await h.deliver(sessionEvent('e:live', 'live holder'));
      expect(frameLabels(h.transport.sentTo('c2'))).toEqual([
        'new-login',
        'before-report',
        'after-report',
        'e:live',
      ]);
      expect(
        h.logs().filter((line) => line.code === 'TRANSPORT_SEND_FAILED'),
      ).toMatchObject([{ clientRequestId: 'old-login' }]);
      expect(h.logs().filter((line) => line.msg === 'request failed')).toEqual(
        [],
      );
    } finally {
      h.controlled.release();
      await login;
      await h.layer.stop();
    }
  });

  test('does not start a request that was still queued at the overflow', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');

    // The report of the close is withheld, as a transport may deliver it after
    // `close()` returns. The writer's next drain turn is a microtask, so without
    // a fence at the decision the queued request would start in this window.
    h.transport.deferCloseReport('c1');
    const hanging = h.transport.receive('c1', '{"id":"a","method":"hang"}');
    await h.executing;
    const queued = h.transport.receive('c1', '{"id":"b","method":"work"}');
    expect(h.controlled.started).toEqual(['hang']);

    // One frame fills the queue and the next overflows it: the connection is
    // closed for backlog while the request still waits behind `hang`.
    void h.deliver(connectionEvent('e:0'));
    await h.deliver(connectionEvent('e:1'));
    expect(h.transport.closedWith('c1')).toMatchObject({
      reason: 'event-backlog',
    });

    h.controlled.release();
    await hanging;
    await queued;
    await h.eventsSettled();

    // Only the request that had already started ran; the queued one never
    // reached the executor, and it was not answered either: a shutdown refusal
    // would misreport why the layer stopped serving it.
    expect(h.controlled.started).toEqual(['hang']);
    expect(h.controlled.finished).toEqual(['hang']);
    const dropped = h
      .logs()
      .filter((line) => line.msg === 'request dropped before start');
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      requestId: expect.any(String),
      connectionId: 'c1',
      clientRequestId: 'b',
      method: 'work',
      code: 'TRANSPORT_CLOSED',
      reason: BACKLOG_CLOSED_REASON,
    });
    expect(
      h.logs().filter((line) => line.code === 'FRAMEWORK_SHUTDOWN'),
    ).toEqual([]);

    await h.transport.reportClose('c1');
  });

  test('drops a request parked on the Session barrier when the overflow closes it', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    // c2 binds s1 and starts a request that never returns, so its terminal
    // barrier stays open. c1 then takes s1 over and its request parks on that
    // barrier — the path `startAfterGate` reports `false` from, which is
    // different from waiting in the connection's own writer queue.
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"b2","method":"bind"}');
    const hanging = h.transport.receive('c2', '{"id":"h2","method":"hang"}');
    await h.executing;

    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"b1","method":"bind"}');
    h.transport.deferCloseReport('c1');
    const entered = h.sessionWaitEntered('c1');
    const parked = h.transport.receive('c1', '{"id":"p1","method":"work"}');
    await entered;
    expect(h.controlled.started).toEqual(['bind', 'hang', 'bind']);

    // c1's event queue overflows while its request waits on the Session.
    void h.deliver(connectionEvent('e:0', 'c1'));
    await h.deliver(connectionEvent('e:1', 'c1'));
    expect(h.transport.closedWith('c1')).toMatchObject({
      reason: 'event-backlog',
    });

    await withDeadline(
      parked,
      1000,
      'the backlog close should release the Session wait',
    );
    await h.eventsSettled();

    // The wait ended because the layer aborted the connection, not because the
    // Session became available: the parked request never ran, and the refusal
    // did not claim a shutdown that is not happening.
    expect(h.controlled.requests.map((request) => request.method)).toEqual([
      'bind',
      'hang',
      'bind',
    ]);
    expect(
      h.controlled.requests.map((request) => request.clientRequestId),
    ).not.toContain('p1');
    expect(
      h.logs().filter((line) => line.code === 'FRAMEWORK_SHUTDOWN'),
    ).toEqual([]);
    expect(
      h
        .logs()
        .filter((line) => line.msg === 'request dropped before start')
        .map((line) => line.reason),
    ).toEqual([BACKLOG_CLOSED_REASON]);

    h.controlled.release();
    await hanging;
    await h.transport.reportClose('c1');
  });

  test('drops the frames still queued behind the overflow with a backlog reason', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 2,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 is held on the wire, e:1 fills the queue, e:2 overflows it. The close
    // then aborts the queue, so e:1 is dropped unwritten.
    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    const queued = h.deliver(connectionEvent('e:1'));
    await held.entered;
    await h.deliver(connectionEvent('e:2'));
    await queued;

    const drops = dropLines(h.logs());
    expect(drops).toHaveLength(1);
    expect(drops[0]).toMatchObject({
      eventId: 'e:1',
      targetKind: 'connection',
      connectionId: 'c1',
      // Distinguishable from a client that simply left: this drop is the
      // layer's own decision, and the two need different follow-up.
      reason: BACKLOG_CLOSED_REASON,
    });
    expect(drops[0]?.droppedTotal).toBe(1);

    held.release();
    await h.eventsSettled();
  });

  test('serves a reconnected client after a backlog close', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    await h.deliver(connectionEvent('e:1'));
    expect(h.transport.closedWith('c1')).toMatchObject({
      reason: 'event-backlog',
    });
    held.release();
    await h.eventsSettled();

    // The same Session comes back on a fresh connection (ids are never reused)
    // and the layer serves it normally.
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"login","method":"bind"}');
    await h.transport.receive('c2', '{"id":"after","method":"work"}');
    expect(frameLabels(h.transport.sentTo('c2'))).toEqual(['login', 'after']);
    expect(h.transport.closedWith('c2')).toBeUndefined();
  });

  test('reports a close that the transport refuses after an overflow', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 1,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');
    h.transport.failClose('c1', new Error('socket already gone'));

    void h.deliver(connectionEvent('e:0'));
    await h.deliver(connectionEvent('e:1'));

    // The overflow is still recorded, and the failed close is a warning rather
    // than an escaping rejection: there is no caller to hand it to.
    expect(disconnectLines(h.logs())).toHaveLength(1);
    const failed = h
      .logs()
      .filter(
        (line) =>
          line.msg ===
          'connection could not be closed after an event backlog overflow',
      );
    expect(failed).toHaveLength(1);
    expect(failed[0]).toMatchObject({
      level: 'warn',
      connectionId: 'c1',
      reason: 'socket already gone',
    });
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);
  });

  test('reports every event buffer and counts only backlog disconnects', async () => {
    const payload = { text: 'held' };
    const frameBytes = Buffer.byteLength(
      JSON.stringify({
        kind: 'event',
        eventId: 'e:0',
        event: 'note',
        payload,
      }),
      'utf8',
    );
    const h = sessionHarness({
      maxQueuedEvents: 2,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });

    const held = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:0', payload));
    await held.entered;
    void h.deliver(sessionEvent('e:1', payload));
    void h.deliver(sessionEvent('e:2', payload));

    // e:0 is in c1's connection queue (one writing frame), e:1 and e:2 are
    // still in the Session's own queue: the Session contributes frames and
    // bytes but cannot make a connection's queue look non-empty.
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 1,
      frames: 3,
      bytes: frameBytes * 3,
      backlogDisconnects: 0,
    });

    // The Session queue is full, so its holder is closed: the counter counts
    // connections closed for backlog, not events discarded.
    await h.deliver(sessionEvent('e:3', payload));
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);

    // A target that is simply gone is not backpressure: it must not move the
    // counter a probe watches.
    void h.deliver({
      eventId: 'e:lost',
      targets: [{ kind: 'connection', connectionId: 'nobody' }],
      event: 'note',
      payload,
    });
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);

    held.release();
    await h.eventsSettled();
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 1,
    });
  });

  test('keeps counting a queue whose connection was already removed', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    await held.entered;
    await h.transport.disconnect('c1');

    // The connection is gone from the admission table, but a frame it accepted
    // is still in flight: dropping it from the total would under-report the
    // memory the layer still holds.
    expect(h.layer.health().eventBacklog).toMatchObject({
      connections: 1,
      frames: 1,
      backlogDisconnects: 0,
    });

    held.release();
    await h.eventsSettled();
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });

  test('reports one discard summary at shutdown without counting backlog disconnects', async () => {
    const payload = { text: 'held' };
    const frameBytes = Buffer.byteLength(
      JSON.stringify({ kind: 'event', eventId: 'e:1', event: 'note', payload }),
      'utf8',
    );
    const h = sessionHarness({ maxQueuedEvents: 100 });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 is being written, e:1 waits in the Session queue and e:2 waits in
    // c1's connection queue: two of the three buffers hold unwritten frames.
    const held = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:0', payload));
    void h.deliver(sessionEvent('e:1', payload));
    void h.deliver(connectionEvent('e:2', payload));
    await held.entered;

    await h.layer.stop();

    const summary = h
      .logs()
      .filter((line) => line.code === 'EVENT_BACKLOG_DISCARDED');
    expect(summary).toHaveLength(1);
    expect(summary[0]).toMatchObject({
      reason: 'shutdown',
      count: 2,
      connections: 1,
      frames: 2,
      bytes: frameBytes * 2,
    });
    expect(dropLines(h.logs())).toEqual([]);
    // A rolling restart must not look like runtime backpressure to a probe.
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(0);

    held.release();
    await h.eventsSettled();
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });

  test('a frame dropped on disconnect does not reach the shutdown summary', async () => {
    const h = sessionHarness({ maxQueuedEvents: 100 });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 is on the wire; e:1 is still queued when the client leaves. The
    // queued frame is a disconnect drop, so by the time the layer stops there
    // is nothing left for the shutdown discard to report: one frame is
    // accounted for exactly once.
    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    const queued = h.deliver(connectionEvent('e:1'));
    await held.entered;
    await h.transport.disconnect('c1');
    await queued;

    expect(dropLines(h.logs()).map((line) => line.eventId)).toEqual(['e:1']);

    await h.layer.stop();

    expect(
      h.logs().filter((line) => line.code === 'EVENT_BACKLOG_DISCARDED'),
    ).toEqual([]);
    // A disconnect drop is not backpressure either.
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(0);

    held.release();
    await h.eventsSettled();
  });

  test('drops a queued connection event when its connection closes before the write', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 is handed to the transport; e:1 waits behind it in the queue.
    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    void h.deliver(connectionEvent('e:1'));
    await held.entered;

    await h.transport.disconnect('c1');
    held.release();
    await h.eventsSettled();

    // The queued frame targets a closed connection, so it is a drop, exactly
    // as for a Session target; only the frame already on the wire can fail as
    // a transport failure.
    expect(
      h.logs().filter((line) => line.code === 'TRANSPORT_SEND_FAILED'),
    ).toEqual([]);
    const drops = dropLines(h.logs());
    expect(drops).toHaveLength(1);
    expect(drops[0]).toMatchObject({
      eventId: 'e:1',
      event: 'note',
      targetKind: 'connection',
      connectionId: 'c1',
      reason: 'the target connection closed before the event was written',
    });
  });

  test('silently drops an emission delivered after shutdown began', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    const before = h.layer.health().eventBacklog;
    const stopping = h.layer.stop();
    void h.deliver(connectionEvent('e:late'));
    void h.deliver(sessionEvent('e:late', 'x'));
    await stopping;
    await h.eventsSettled();

    expect(h.layer.health().eventBacklog).toEqual(before);
    expect(
      h
        .logs()
        .filter(
          (line) =>
            typeof line.code === 'string' && line.code.startsWith('EVENT'),
        ),
    ).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'TRANSPORT_SEND_FAILED'),
    ).toEqual([]);
  });

  test('applies the documented defaults when no bound is passed', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // Observed through the overflow log, not a private field: the first frame
    // is held on the wire and the next 1023 fill the queue to 1024, so the
    // 1025th event is the one refused.
    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    for (let i = 1; i <= 1023; i += 1) {
      void h.deliver(connectionEvent(`e:${i}`));
    }
    await held.entered;
    expect(disconnectLines(h.logs())).toEqual([]);

    void h.deliver(connectionEvent('e:1024'));
    const disconnects = disconnectLines(h.logs());
    expect(disconnects.map((line) => line.eventId)).toEqual(['e:1024']);
    expect(disconnects[0]).toMatchObject({
      buffer: 'connection',
      queuedEvents: 1024,
      maxQueuedEvents: 1024,
      maxQueuedEventBytes: 4 * 1024 * 1024,
    });

    held.release();
    await h.eventsSettled();
  });

  test('closes the connection once for a flood and leaves the rest of the layer serving', async () => {
    const h = sessionHarness({
      maxQueuedEvents: 2,
      maxQueuedEventBytes: 1_000_000,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');
    await h.transport.receive('c2', '{"id":"bind2","method":"bind2"}');

    // A slow reader: the first frame is held on the wire, the next fills the
    // queue, and the first event after that closes the connection. Later events
    // for the same connection find it gone and are ordinary target-missing
    // drops, not a second close and not a per-event backlog line.
    const held = h.transport.holdSends('c1');
    void h.deliver(connectionEvent('e:0'));
    void h.deliver(connectionEvent('e:1'));
    await held.entered;
    for (let i = 2; i < 200; i += 1) {
      void h.deliver(connectionEvent(`e:${i}`));
    }

    expect(h.transport.closedWith('c1')).toMatchObject({
      reason: 'event-backlog',
    });
    // One line for the close, not one per refused event: the shape that used to
    // write a warn per event.
    const disconnects = disconnectLines(h.logs());
    expect(disconnects).toHaveLength(1);
    expect(disconnects[0]).toMatchObject({
      buffer: 'connection',
      eventId: 'e:2',
      connectionId: 'c1',
    });
    // One connection closed, so the probe sees one, not the event count.
    expect(h.layer.health().eventBacklog.backlogDisconnects).toBe(1);

    // c2 never overflowed: it is untouched and still serves requests.
    expect(h.transport.closedWith('c2')).toBeUndefined();
    await h.transport.receive('c2', '{"id":"after","method":"work"}');
    expect(frameLabels(h.transport.sentTo('c2'))).toContain('after');

    held.release();
    await h.eventsSettled();
  });

  test('counts a redelivered Session event once and clears it after settlement', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"1","method":"bind"}');

    // A hanging request occupies c1's writer, so the Session event that follows
    // stays queued and has not started writing.
    const hanging = h.transport.receive('c1', '{"id":"2","method":"hang"}');
    await h.executing;
    void h.deliver(sessionEvent('e:0', 'first'));

    const accepted = h.layer.health().eventBacklog;
    expect(accepted.frames).toBe(1);
    expect(accepted.connections).toBe(1);
    // Nothing was written: the frame is queued, not in flight.
    expect(
      h.transport
        .sentTo('c1')
        .map(parseFrame)
        .filter((frame) => frame.kind === 'event'),
    ).toEqual([]);

    // c2 takes the Session over while e:0 still waits in c1's queue. The frame
    // moves between buffers, so the totals must not grow.
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"3","method":"bind"}');
    const afterTakeover = h.layer.health().eventBacklog;
    expect(afterTakeover.frames).toBe(accepted.frames);
    expect(afterTakeover.bytes).toBe(accepted.bytes);

    // Releasing the request lets the queued frame's turn arrive: it re-resolves
    // the holder, sees c2, and is redelivered there rather than written to c1.
    h.controlled.release();
    await hanging;
    await h.eventsSettled();

    expect(
      h.transport
        .sentTo('c2')
        .map(parseFrame)
        .filter((frame) => frame.kind === 'event')
        .map((frame) => frame.payload),
    ).toEqual(['first']);
    expect(
      h.transport
        .sentTo('c1')
        .map(parseFrame)
        .filter((frame) => frame.kind === 'event'),
    ).toEqual([]);
    expect(dropLines(h.logs())).toEqual([]);
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });
});

describe('ConnectionLayer aggregate backlog warning', () => {
  test('warns once when the aggregate crosses the threshold and stays crossed', async () => {
    const bytes = eventBytes('e:0');
    const h = sessionHarness({
      maxQueuedEvents: 100,
      maxQueuedEventBytes: 1_000_000,
      eventBacklogWarnBytes: bytes * 2,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    // e:0 is on the wire and held; e:1 and e:2 pile up behind it. The second
    // accepted frame is what reaches the threshold, and the third must not
    // report again.
    const held = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:0', 'x'));
    void h.deliver(sessionEvent('e:1', 'x'));
    void h.deliver(sessionEvent('e:2', 'x'));
    await held.entered;

    const warnings = highLines(h.logs());
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatchObject({
      bytes: bytes * 2,
      frames: 2,
      activeConnections: 1,
      warnBytes: bytes * 2,
    });

    // The warning is an observation: every accepted event is still written.
    held.release();
    await h.eventsSettled();
    expect(
      h.transport
        .sentTo('c1')
        .map(parseFrame)
        .filter((frame) => frame.kind === 'event')
        .map((frame) => frame.eventId),
    ).toEqual(['e:0', 'e:1', 'e:2']);
    expect(dropLines(h.logs())).toEqual([]);
  });

  test('rearms only after the aggregate drains to empty', async () => {
    const bytes = eventBytes('e:0');
    const h = sessionHarness({
      maxQueuedEvents: 100,
      maxQueuedEventBytes: 1_000_000,
      eventBacklogWarnBytes: bytes * 2,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    const held = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:0', 'x'));
    void h.deliver(sessionEvent('e:1', 'x'));
    await held.entered;
    expect(highLines(h.logs())).toHaveLength(1);

    // Draining everything ends the episode; nothing is logged for the recovery
    // itself, only for the next crossing.
    held.release();
    await h.eventsSettled();
    expect(h.layer.health().eventBacklog.frames).toBe(0);
    expect(highLines(h.logs())).toHaveLength(1);

    const again = h.transport.holdSends('c1');
    void h.deliver(sessionEvent('e:2', 'x'));
    void h.deliver(sessionEvent('e:3', 'x'));
    await again.entered;
    expect(highLines(h.logs())).toHaveLength(2);

    again.release();
    await h.eventsSettled();
  });

  test.each([
    { frames: 20, thresholdFrames: 3 },
    // One frame is the whole backlog: it crosses the threshold on entry, then
    // leaves the Session queue for the connection queue in two calls.
    { frames: 1, thresholdFrames: 1 },
  ] as const)(
    'a backlog that stays above the threshold logs once across $frames frame(s)',
    async ({ frames, thresholdFrames }) => {
      const bytes = eventBytes('e:0');
      const h = sessionHarness({
        maxQueuedEvents: 100,
        maxQueuedEventBytes: 1_000_000,
        eventBacklogWarnBytes: bytes * thresholdFrames,
      });
      await h.layer.start();
      h.transport.connect('c1');
      await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

      // Every Session frame is charged to the Session queue and then to the
      // connection queue, so the total dips by one between the two calls. With a
      // rearm rule of "below the threshold" that dip would re-arm and the next add
      // would warn again, once per frame. Only draining to empty may re-arm.
      const held = h.transport.holdSends('c1');
      for (let i = 0; i < frames; i += 1) {
        void h.deliver(sessionEvent(`e:${i}`, 'x'));
      }
      await held.entered;
      expect(highLines(h.logs())).toHaveLength(1);

      held.release();
      await h.eventsSettled();
      // The frames were all written: the warning never blocked a delivery.
      expect(h.layer.health().eventBacklog.frames).toBe(0);
      expect(highLines(h.logs())).toHaveLength(1);
      expect(dropLines(h.logs())).toEqual([]);
    },
  );

  test('does not warn while the aggregate stays below the threshold', async () => {
    const bytes = eventBytes('e:0');
    const h = sessionHarness({
      maxQueuedEvents: 100,
      maxQueuedEventBytes: 1_000_000,
      eventBacklogWarnBytes: bytes * 10,
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"bind","method":"bind"}');

    const held = h.transport.holdSends('c1');
    for (let i = 0; i < 5; i += 1) {
      void h.deliver(sessionEvent(`e:${i}`, 'x'));
    }
    await held.entered;

    expect(highLines(h.logs())).toEqual([]);
    held.release();
    await h.eventsSettled();
    expect(highLines(h.logs())).toEqual([]);
  });
});

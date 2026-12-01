import { describe, expect, test } from 'bun:test';

import { createJsonLogger } from '../logging/json-logger.ts';
import { JsonCodec } from '../shared/codec.ts';
import type { ServerEvent } from '../shared/events.ts';
import { tick } from '../testing/common.ts';
import type { TransportConnection } from '../transport/types.ts';
import { deliverServerEvent } from './connection-events.ts';
import type { ConnectionState } from './connection-state.ts';
import { ConnectionWriter } from './connection-writer.ts';
import { EventBacklog } from './event-backlog.ts';
import { EventDropLog } from './event-drop-log.ts';
import { watchQueuedWrite } from './event-frame.ts';
import type { EventDeliveryHost } from './event-frame.ts';
import { EventWrite } from './event-write.ts';
import { SessionRouter } from './session-router.ts';

function event(eventId: string): ServerEvent {
  return {
    eventId,
    targets: [{ kind: 'connection', connectionId: 'c1' }],
    event: 'room.description',
    payload: { text: 'a cave' },
  };
}

/**
 * A writer wired the way delivery uses it: one connection state, one writer,
 * and the host `watchQueuedWrite` takes. The writer is handed the connection's
 * close signal so the abort walk is the writer's own state, not a per-frame
 * listener.
 */
function dispatchHarness(): {
  state: ConnectionState;
  host: EventDeliveryHost;
  backlog: EventBacklog;
} {
  const logger = createJsonLogger({ sink: () => undefined });
  const backlog = new EventBacklog({
    logger,
    warnBytes: 1 << 30,
    liveConnections: () => 0,
  });
  const dropLog = new EventDropLog({ logger });
  const closed = new AbortController();
  const connection: TransportConnection = {
    id: 'c1',
    send: () => Promise.resolve(),
    close: () => Promise.resolve(),
  };
  const state: ConnectionState = {
    connection,
    writer: new ConnectionWriter({
      maxQueuedEvents: 16,
      maxQueuedEventBytes: 65536,
      backlog,
      logger,
      closed: closed.signal,
    }),
    queued: 0,
    inFlight: new Set(),
    closed,
    backlogClosed: undefined,
  };
  const host = {
    codec: new JsonCodec(),
    logger,
    connections: new Map<string, ConnectionState>([['c1', state]]),
    maxQueuedEvents: 16,
    maxQueuedEventBytes: 65536,
    backlog,
    dropLog,
    router: new SessionRouter({ logger }),
    queueEvent: (target: ConnectionState, write: EventWrite) =>
      target.writer.enqueue(write),
    closeForBacklog: () => true,
    acceptingEvents: () => true,
    sessionQueues: new Map(),
    sendTimeoutMs: 1_000,
  };
  return { state, host, backlog };
}

// Charges can reach zero while the private pending array still owns frames.
function retainedEvents(writer: ConnectionWriter): readonly EventWrite[] {
  return (writer as unknown as { readonly events: readonly EventWrite[] })
    .events;
}

describe('ConnectionWriter abort dispatch', () => {
  test('repeated Session deliveries to an aborted busy writer retain no cancelled frames', async () => {
    const { state, host, backlog } = dispatchHarness();
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const busy = state.writer.submit(
      async () => {
        entered.resolve();
        await release.promise;
      },
      { onDropped: () => undefined },
    );
    await entered.promise;
    host.router.bind('c1', 's1', Promise.resolve());
    state.backlogClosed = 'event-backlog';
    state.closed.abort();
    const offered: EventWrite[] = [];
    const deliveryHost: EventDeliveryHost = {
      ...host,
      queueEvent: (target, write) => {
        offered.push(write);
        return host.queueEvent(target, write);
      },
    };

    try {
      for (let index = 0; index < 20; index += 1) {
        await deliverServerEvent(deliveryHost, {
          ...event(`e:${index}`),
          targets: [{ kind: 'session', sessionId: 's1' }],
        });
      }
      expect(offered).toHaveLength(20);
      expect(offered.every((write) => write.settledAs === 'aborted')).toBe(
        true,
      );
      expect(offered.every((write) => !write.started)).toBe(true);
      expect(retainedEvents(state.writer)).toHaveLength(0);
      expect(host.sessionQueues.size).toBe(0);
      expect(backlog.snapshot()).toEqual({
        connections: 0,
        frames: 0,
        bytes: 0,
        backlogDisconnects: 0,
      });
    } finally {
      release.resolve();
      await busy;
      await tick();
    }
  });

  test('drops a frame queued after the connection already aborted, unwritten', async () => {
    const { state, host, backlog } = dispatchHarness();
    // The backlog close aborts without releasing the route, so delivery can
    // still resolve this holder and queue onto its writer.
    state.closed.abort();

    let writes = 0;
    const write = new EventWrite(10, () => {
      writes += 1;
      return 'settled' as const;
    });
    const queued = state.writer.enqueue(write);
    expect(queued.accepted).toBe(true);

    const outcome = watchQueuedWrite(host, state, write, event('e:0'), {
      targetKind: 'connection',
      connectionId: 'c1',
    });
    expect(await outcome).toBe('aborted');
    expect(write.settledAs).toBe('aborted');
    expect(writes).toBe(0);
    // The frame was accepted and cancelled, so the bound it charged is back.
    expect(backlog.snapshot()).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });

  test('an abort after a frame settled leaves its outcome alone', async () => {
    const { state, backlog } = dispatchHarness();
    const write = new EventWrite(10, () => 'settled' as const);
    state.writer.enqueue(write);
    await write.outcome;
    expect(write.settledAs).toBe('settled');

    state.closed.abort();
    await tick();
    expect(write.settledAs).toBe('settled');
    expect(backlog.snapshot()).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });

  test('the abort cancels the frames still queued and leaves the writing frame alone', async () => {
    const { state, host, backlog } = dispatchHarness();
    let releaseWriting!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseWriting = resolve;
    });
    let writingTurns = 0;
    let queuedTurns = 0;
    const writing = new EventWrite(10, async () => {
      writingTurns += 1;
      await gate;
      return 'settled' as const;
    });
    const queuedFirst = new EventWrite(10, () => {
      queuedTurns += 1;
      return 'settled' as const;
    });
    const queuedSecond = new EventWrite(10, () => {
      queuedTurns += 1;
      return 'settled' as const;
    });

    state.writer.enqueue(writing);
    const writingWatch = watchQueuedWrite(host, state, writing, event('e:0'), {
      targetKind: 'connection',
      connectionId: 'c1',
    });
    state.writer.enqueue(queuedFirst);
    const firstWatch = watchQueuedWrite(
      host,
      state,
      queuedFirst,
      event('e:1'),
      { targetKind: 'connection', connectionId: 'c1' },
    );
    state.writer.enqueue(queuedSecond);
    const secondWatch = watchQueuedWrite(
      host,
      state,
      queuedSecond,
      event('e:2'),
      { targetKind: 'connection', connectionId: 'c1' },
    );
    await tick();
    // The writing frame left the queue before the abort: cancelling it would
    // release a serial slot for bytes that may already be on the wire.
    expect(writing.started).toBe(true);

    state.closed.abort();

    try {
      expect(queuedFirst.settledAs).toBe('aborted');
      expect(queuedSecond.settledAs).toBe('aborted');
      expect(queuedTurns).toBe(0);
      expect(writing.settled).toBe(false);
      expect(retainedEvents(state.writer)).toHaveLength(0);
    } finally {
      releaseWriting();
    }
    expect(await writingWatch).toBe('settled');
    expect(await firstWatch).toBe('aborted');
    expect(await secondWatch).toBe('aborted');
    expect(writingTurns).toBe(1);
    expect(backlog.snapshot()).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });
  });
});

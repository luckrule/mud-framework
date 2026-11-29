import { describe, expect, test } from 'bun:test';

import type { ServerEvent } from '../../shared/events.ts';
import { harness, started } from '../../testing/ipc-executor.ts';

function connectionEvent(eventId = 'req-1:0'): {
  type: 'event';
  eventId: string;
  targets: { kind: 'connection'; connectionId: string }[];
  event: string;
  payload: unknown;
} {
  return {
    type: 'event',
    eventId,
    targets: [{ kind: 'connection', connectionId: 'c1' }],
    event: 'room.description',
    payload: { text: 'a cave' },
  };
}

function sessionBroadcast(
  eventId: string,
  sessionIds: string[],
): {
  type: 'event';
  eventId: string;
  targets: { kind: 'session'; sessionId: string }[];
  event: string;
  payload: unknown;
} {
  return {
    type: 'event',
    eventId,
    targets: sessionIds.map((sessionId) => ({ kind: 'session', sessionId })),
    event: 'room.say',
    payload: { text: 'hi' },
  };
}

describe('IpcExecutor server events', () => {
  test('delivers a parsed server event to every registered listener', async () => {
    const h = harness();
    const server = await started(h);
    const first: ServerEvent[] = [];
    const second: ServerEvent[] = [];

    h.executor.onEvent((event) => first.push(event));
    h.executor.onEvent((event) => second.push(event));
    server.send(connectionEvent());

    const expected: ServerEvent = {
      eventId: 'req-1:0',
      targets: [{ kind: 'connection', connectionId: 'c1' }],
      event: 'room.description',
      payload: { text: 'a cave' },
    };
    expect(first).toEqual([expected]);
    expect(second).toEqual([expected]);
  });

  test('delivers a broadcast as one listener call sharing one id', async () => {
    const h = harness();
    const server = await started(h);
    const received: ServerEvent[] = [];

    h.executor.onEvent((event) => received.push(event));
    server.send(sessionBroadcast('req-2:0', ['s2', 's3', 's4']));

    expect(received).toEqual([
      {
        eventId: 'req-2:0',
        targets: [
          { kind: 'session', sessionId: 's2' },
          { kind: 'session', sessionId: 's3' },
          { kind: 'session', sessionId: 's4' },
        ],
        event: 'room.say',
        payload: { text: 'hi' },
      },
    ]);
  });

  test('drops an event with no listener and logs it', async () => {
    const h = harness();
    const server = await started(h);

    server.send(connectionEvent());

    const dropped = h.logs().filter((line) => line.code === 'EVENT_DROPPED');
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      eventId: 'req-1:0',
      event: 'room.description',
      targetKind: 'connection',
      connectionId: 'c1',
      reason: 'no event listener',
    });
  });

  test('drops an undispatched broadcast naming the first target and the count', async () => {
    const h = harness();
    const server = await started(h);

    server.send(sessionBroadcast('req-3:0', ['s2', 's3', 's4']));

    const dropped = h.logs().filter((line) => line.code === 'EVENT_DROPPED');
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      eventId: 'req-3:0',
      event: 'room.say',
      targetKind: 'sessions',
      targetCount: 3,
      sessionId: 's2',
      reason: 'no event listener',
    });
  });

  test('stops delivering after the listener unsubscribes', async () => {
    const h = harness();
    const server = await started(h);
    const received: ServerEvent[] = [];
    const unsubscribe = h.executor.onEvent((event) => received.push(event));

    server.send(connectionEvent('req-1:0'));
    unsubscribe();
    server.send(connectionEvent('req-1:1'));

    expect(received.map((event) => event.eventId)).toEqual(['req-1:0']);
    const dropped = h.logs().filter((line) => line.code === 'EVENT_DROPPED');
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({ eventId: 'req-1:1' });
  });

  test('a throwing listener does not stop the others and does not escape', async () => {
    const h = harness();
    const server = await started(h);
    const received: ServerEvent[] = [];

    h.executor.onEvent(() => {
      throw new Error('listener exploded');
    });
    h.executor.onEvent((event) => received.push(event));

    expect(() => server.send(connectionEvent())).not.toThrow();
    expect(received).toHaveLength(1);
    const failed = h
      .logs()
      .filter((line) => line.code === 'EVENT_LISTENER_FAILED');
    expect(failed).toHaveLength(1);
    expect(failed[0]).toMatchObject({
      targetKind: 'connection',
      connectionId: 'c1',
      reason: 'listener exploded',
    });
  });

  test('ignores a subscription registered after close', async () => {
    const h = harness();
    await started(h);
    await h.executor.close();

    const unsubscribe = h.executor.onEvent(() => undefined);

    expect(typeof unsubscribe).toBe('function');
    expect(() => unsubscribe()).not.toThrow();
  });
});

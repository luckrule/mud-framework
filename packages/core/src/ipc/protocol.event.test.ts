import { describe, expect, test } from 'bun:test';

import { expectRejected } from './protocol.support.ts';
import { parseIpcMessage } from './protocol.ts';

describe('parseIpcMessage event', () => {
  test('accepts a single connection target', () => {
    const parsed = parseIpcMessage({
      type: 'event',
      eventId: 'req-1:0',
      targets: [{ kind: 'connection', connectionId: 'conn-1' }],
      event: 'room.description',
      payload: { text: 'a cave' },
    });

    expect(parsed).toEqual({
      ok: true,
      message: {
        type: 'event',
        eventId: 'req-1:0',
        targets: [{ kind: 'connection', connectionId: 'conn-1' }],
        event: 'room.description',
        payload: { text: 'a cave' },
      },
    });
  });

  test('accepts a single session target', () => {
    const parsed = parseIpcMessage({
      type: 'event',
      eventId: 'req-1:1',
      targets: [{ kind: 'session', sessionId: 'session-2' }],
      event: 'chat.message',
      payload: 'hello',
    });

    expect(parsed).toEqual({
      ok: true,
      message: {
        type: 'event',
        eventId: 'req-1:1',
        targets: [{ kind: 'session', sessionId: 'session-2' }],
        event: 'chat.message',
        payload: 'hello',
      },
    });
  });

  test('accepts a broadcast to several sessions sharing one id', () => {
    const parsed = parseIpcMessage({
      type: 'event',
      eventId: 'req-1:0',
      targets: [
        { kind: 'session', sessionId: 'session-2' },
        { kind: 'session', sessionId: 'session-3' },
      ],
      event: 'room.say',
      payload: { text: 'hi' },
    });

    expect(parsed).toEqual({
      ok: true,
      message: {
        type: 'event',
        eventId: 'req-1:0',
        targets: [
          { kind: 'session', sessionId: 'session-2' },
          { kind: 'session', sessionId: 'session-3' },
        ],
        event: 'room.say',
        payload: { text: 'hi' },
      },
    });
  });

  test('keeps an undefined payload as absent', () => {
    const parsed = parseIpcMessage({
      type: 'event',
      eventId: 'req-1:0',
      targets: [{ kind: 'connection', connectionId: 'conn-1' }],
      event: 'ping',
    });

    expect(parsed.ok).toBe(true);
    if (parsed.ok && parsed.message.type === 'event') {
      expect(parsed.message.payload).toBeUndefined();
    }
  });

  test('rejects an unusable event id', () => {
    for (const eventId of [undefined, '', 7]) {
      expectRejected(
        {
          type: 'event',
          eventId,
          targets: [{ kind: 'connection', connectionId: 'conn-1' }],
          event: 'ping',
        },
        'eventId',
      );
    }
  });

  test('rejects an unusable event name', () => {
    for (const event of [undefined, '', 7]) {
      expectRejected(
        {
          type: 'event',
          eventId: 'req-1:0',
          targets: [{ kind: 'connection', connectionId: 'conn-1' }],
          event,
        },
        'event',
      );
    }
  });

  test('rejects missing, empty and non-array targets', () => {
    expectRejected(
      { type: 'event', eventId: 'req-1:0', event: 'ping' },
      'targets',
    );
    expectRejected(
      { type: 'event', eventId: 'req-1:0', targets: [], event: 'ping' },
      'targets',
    );
    expectRejected(
      {
        type: 'event',
        eventId: 'req-1:0',
        targets: 'conn-1',
        event: 'ping',
      },
      'targets',
    );
  });

  test('rejects a sparse target list instead of accepting unvalidated holes', () => {
    const targets: unknown[] = [];
    targets.length = 1;
    expectRejected(
      {
        type: 'event',
        eventId: 'req-1:0',
        targets,
        event: 'ping',
      },
      'targets',
    );
  });

  test('rejects a target that is not an object', () => {
    expectRejected(
      {
        type: 'event',
        eventId: 'req-1:0',
        targets: ['connection:conn-1'],
        event: 'ping',
      },
      'targets',
    );
  });

  test('rejects an unknown target kind', () => {
    expectRejected(
      {
        type: 'event',
        eventId: 'req-1:0',
        targets: [{ kind: 'broadcast', connectionId: 'conn-1' }],
        event: 'ping',
      },
      'kind',
    );
  });

  test('rejects a connection target without a usable connection id', () => {
    for (const connectionId of [undefined, '', 7]) {
      expectRejected(
        {
          type: 'event',
          eventId: 'req-1:0',
          targets: [{ kind: 'connection', connectionId }],
          event: 'ping',
        },
        'connectionId',
      );
    }
  });

  test('rejects a session target without a usable session id', () => {
    for (const sessionId of [undefined, '', 7]) {
      expectRejected(
        {
          type: 'event',
          eventId: 'req-1:0',
          targets: [{ kind: 'session', sessionId }],
          event: 'ping',
        },
        'sessionId',
      );
    }
  });

  test('rejects a broadcast where only one element is malformed', () => {
    expectRejected(
      {
        type: 'event',
        eventId: 'req-1:0',
        targets: [
          { kind: 'session', sessionId: 'session-2' },
          { kind: 'session', sessionId: '' },
        ],
        event: 'room.say',
      },
      'sessionId',
    );
  });

  test('drops extra fields from an event', () => {
    const parsed = parseIpcMessage({
      type: 'event',
      eventId: 'req-1:0',
      targets: [{ kind: 'connection', connectionId: 'conn-1', extra: true }],
      event: 'ping',
      payload: null,
      futureField: 'ignored',
    });

    expect(parsed).toEqual({
      ok: true,
      message: {
        type: 'event',
        eventId: 'req-1:0',
        targets: [{ kind: 'connection', connectionId: 'conn-1' }],
        event: 'ping',
        payload: null,
      },
    });
  });
});

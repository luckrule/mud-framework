import { describe, expect, test } from 'bun:test';

import { expectRejected } from './protocol.support.ts';
import { parseIpcMessage } from './protocol.ts';

const lookEvent = {
  targets: [{ kind: 'connection', connectionId: 'conn-1' }],
  event: 'room.description',
  payload: { text: 'a cave' },
};

/** A success result carrying `events`: the only way events cross IPC. */
function resultWith(events: unknown): Record<string, unknown> {
  return { type: 'result', requestId: 'req-1', ok: true, result: null, events };
}

function eventsOf(raw: unknown): unknown {
  const parsed = parseIpcMessage(raw);
  if (!parsed.ok || parsed.message.type !== 'result' || !parsed.message.ok) {
    throw new Error(`expected a success result, got ${JSON.stringify(parsed)}`);
  }
  return parsed.message.events;
}

describe('parseIpcMessage result events', () => {
  test('carries every emission of a success result in emission order', () => {
    const broadcast = {
      targets: [
        { kind: 'session', sessionId: 's1' },
        { kind: 'session', sessionId: 's2' },
      ],
      event: 'room.say',
      payload: 'hi',
    };

    expect(eventsOf(resultWith([lookEvent, broadcast]))).toEqual([
      lookEvent,
      broadcast,
    ]);
  });

  test('leaves events absent when the result carries none', () => {
    expect(
      eventsOf({ type: 'result', requestId: 'req-1', ok: true, result: null }),
    ).toBeUndefined();
  });

  test('keeps an undefined payload as absent', () => {
    expect(
      eventsOf(resultWith([{ targets: lookEvent.targets, event: 'ping' }])),
    ).toEqual([{ targets: lookEvent.targets, event: 'ping' }]);
  });

  test('rejects an events field that is not a non-empty array', () => {
    for (const events of [[], {}, 'ping', null]) {
      expectRejected(resultWith(events), 'field "events" must be');
    }
  });

  test('rejects a sparse events list instead of accepting unvalidated holes', () => {
    const events: unknown[] = [];
    events.length = 1;
    expectRejected(resultWith(events), 'result.events[0]');
  });

  test('rejects an event that is not an object', () => {
    for (const event of [null, 'ping', 7]) {
      expectRejected(resultWith([lookEvent, event]), 'result.events[1]');
    }
  });

  test('rejects an unusable event name', () => {
    for (const event of [undefined, '', 7]) {
      expectRejected(
        resultWith([{ targets: lookEvent.targets, event }]),
        'ipc "result.events[0]" field "event"',
      );
    }
  });

  test('rejects missing, empty and non-array targets', () => {
    for (const targets of [undefined, [], 'conn-1', {}]) {
      expectRejected(
        resultWith([{ targets, event: 'ping' }]),
        'ipc "result.events[0]" field "targets"',
      );
    }
  });

  test('rejects a target without a usable kind or id', () => {
    const malformed = [
      { kind: 'room', roomId: 'r1' },
      { kind: 'connection', connectionId: '' },
      { kind: 'connection' },
      { kind: 'session', sessionId: '' },
      { kind: 'session', sessionId: 7 },
    ];
    for (const target of malformed) {
      expectRejected(
        resultWith([
          {
            targets: [{ kind: 'session', sessionId: 's1' }, target],
            event: 'ping',
          },
        ]),
        'result.events[0].targets[1]',
      );
    }
  });

  test('rejects events it cannot read with the events path instead of throwing', () => {
    expectRejected(
      resultWith([
        {
          targets: lookEvent.targets,
          get event(): string {
            throw new Error('event getter');
          },
        },
      ]),
      'ipc "result" field "events" could not be read: event getter',
    );
  });

  test('drops extra fields from an event and its targets', () => {
    expect(
      eventsOf(
        resultWith([
          {
            targets: [{ kind: 'connection', connectionId: 'conn-1', x: 1 }],
            event: 'ping',
            payload: null,
            eventId: 'req-1:0',
          },
        ]),
      ),
    ).toEqual([
      {
        targets: [{ kind: 'connection', connectionId: 'conn-1' }],
        event: 'ping',
        payload: null,
      },
    ]);
  });

  test('ignores events on a failed result', () => {
    const parsed = parseIpcMessage({
      type: 'result',
      requestId: 'req-1',
      ok: false,
      error: { code: 'FRAMEWORK_TIMEOUT', message: 'timed out' },
      events: 'not even an array',
    });

    expect(parsed).toEqual({
      ok: true,
      message: {
        type: 'result',
        requestId: 'req-1',
        ok: false,
        error: { code: 'FRAMEWORK_TIMEOUT', message: 'timed out' },
      },
    });
    expect(parsed.ok && 'events' in parsed.message).toBe(false);
  });

  test('rejects a standalone event message', () => {
    expectRejected(
      { type: 'event', eventId: 'req-1:0', ...lookEvent },
      'unknown ipc message type "event"',
    );
  });
});

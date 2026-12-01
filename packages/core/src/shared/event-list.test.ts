import { describe, expect, test } from 'bun:test';

import { checkEventList, isEventList } from './event-list.ts';

const toConnection = { kind: 'connection', connectionId: 'conn-1' } as const;
const look = {
  targets: [toConnection],
  event: 'room.look',
  payload: { text: 'a cave' },
};

function check(value: unknown): ReturnType<typeof checkEventList> {
  return checkEventList(value, 'result', 'events');
}

function reasonFor(value: unknown): string {
  const checked = check(value);
  if (checked.ok) {
    throw new Error(`expected a refusal, got ${JSON.stringify(checked)}`);
  }
  return checked.reason;
}

function throwing(message: string): never {
  throw new Error(message);
}

function withHole(): unknown[] {
  const list: unknown[] = [look];
  list.length = 2;
  return list;
}

/** One value per refusal rule; each must also make `isEventList` say no. */
const MALFORMED: readonly (readonly [string, unknown])[] = [
  ['an empty list', []],
  ['a list that is not an array', { 0: look, length: 1 }],
  ['an event that is not an object', [look, null]],
  ['an event list with a hole', withHole()],
  ['targets that are not an array', [{ ...look, targets: toConnection }]],
  ['empty targets', [{ ...look, targets: [] }]],
  ['a target that is not an object', [{ ...look, targets: ['conn-1'] }]],
  ['a target of unknown kind', [{ ...look, targets: [{ kind: 'room' }] }]],
  [
    'a connection target with an empty id',
    [{ ...look, targets: [{ kind: 'connection', connectionId: '' }] }],
  ],
  [
    'a session target without an id',
    [{ ...look, targets: [{ kind: 'session' }] }],
  ],
  ['an empty event name', [look, { ...look, event: '' }]],
];

describe('checkEventList', () => {
  test('accepts every emission in order, single-target and broadcast alike', () => {
    const broadcast = {
      targets: [
        { kind: 'session', sessionId: 's1' },
        { kind: 'session', sessionId: 's2' },
      ],
      event: 'room.say',
      payload: 'hi',
    } as const;

    expect(check([look, broadcast])).toEqual({
      ok: true,
      events: [look, broadcast],
    });
  });

  test('drops extra fields from events and targets instead of refusing them', () => {
    expect(
      check([
        {
          targets: [{ ...toConnection, roomId: 'r1' }],
          event: 'ping',
          payload: null,
          eventId: 'req-1:0',
        },
      ]),
    ).toEqual({
      ok: true,
      events: [{ targets: [toConnection], event: 'ping', payload: null }],
    });
  });

  test('refuses an empty list, since an absent one already means none', () => {
    expect(reasonFor([])).toBe(
      '"result" field "events" must be a non-empty array of events, received array',
    );
  });

  test('refuses a list that is not an array', () => {
    for (const value of [undefined, null, {}, 'ping', 7]) {
      expect(reasonFor(value)).toContain(
        '"result" field "events" must be a non-empty array of events',
      );
    }
  });

  test('refuses an event that is not an object, including a hole', () => {
    for (const event of [null, 'ping', 7, [look]]) {
      expect(reasonFor([look, event])).toContain(
        '"result.events" field "result.events[1]" must be an object',
      );
    }
    expect(reasonFor(withHole())).toBe(
      '"result.events" field "result.events[1]" must be an object, received undefined',
    );
  });

  test('refuses missing, empty and non-array targets', () => {
    for (const targets of [undefined, [], 'conn-1', toConnection]) {
      expect(reasonFor([{ ...look, targets }])).toContain(
        '"result.events[0]" field "targets" must be a non-empty array of targets',
      );
    }
  });

  test('refuses a target without a usable kind or id', () => {
    const cases: readonly (readonly [unknown, string])[] = [
      [
        null,
        '"result.events[0].targets" field "result.events[0].targets[1]" must be an object',
      ],
      [
        { kind: 'room', roomId: 'r1' },
        '"result.events[0].targets[1]" field "kind" must be "connection" or "session"',
      ],
      [
        { kind: 'connection' },
        '"result.events[0].targets[1]" field "connectionId" must be a string',
      ],
      [
        { kind: 'connection', connectionId: '' },
        '"result.events[0].targets[1]" field "connectionId" must be a non-empty string',
      ],
      [
        { kind: 'session', sessionId: 7 },
        '"result.events[0].targets[1]" field "sessionId" must be a string',
      ],
      [
        { kind: 'session', sessionId: '' },
        '"result.events[0].targets[1]" field "sessionId" must be a non-empty string',
      ],
    ];
    for (const [target, reason] of cases) {
      expect(
        reasonFor([{ ...look, targets: [toConnection, target] }]),
      ).toContain(reason);
    }
  });

  test('refuses an unusable event name', () => {
    const cases: readonly (readonly [unknown, string])[] = [
      [undefined, 'must be a string, received undefined'],
      [7, 'must be a string, received number 7'],
      ['', 'must be a non-empty string, received string ""'],
    ];
    for (const [event, reason] of cases) {
      expect(reasonFor([{ ...look, event }])).toBe(
        `"result.events[0]" field "event" ${reason}`,
      );
    }
  });

  test('refuses instead of throwing when reading the list throws', () => {
    const revokedList = Proxy.revocable([look], {});
    revokedList.revoke();
    const revokedEvent = Proxy.revocable({}, {});
    revokedEvent.revoke();
    // What the getter throws cannot even describe itself: the refusal must
    // not depend on reading the thrown value.
    const unreadableThrow = new Proxy(new Error('hidden'), {
      getPrototypeOf() {
        throw new Error('prototype unavailable');
      },
    });
    const hostile: readonly (readonly [string, unknown, string])[] = [
      [
        'an event name getter',
        [
          {
            targets: [toConnection],
            get event(): string {
              return throwing('event getter');
            },
          },
        ],
        'event getter',
      ],
      [
        'a targets getter',
        [
          {
            get targets(): unknown {
              return throwing('targets getter');
            },
            event: 'ping',
          },
        ],
        'targets getter',
      ],
      [
        'a payload getter',
        [
          {
            targets: [toConnection],
            event: 'ping',
            get payload(): unknown {
              return throwing('payload getter');
            },
          },
        ],
        'payload getter',
      ],
      [
        'a target id getter',
        [
          {
            targets: [
              {
                kind: 'connection',
                get connectionId(): string {
                  return throwing('id getter');
                },
              },
            ],
            event: 'ping',
          },
        ],
        'id getter',
      ],
      [
        'a length trap',
        new Proxy([look], {
          get(target, key, receiver): unknown {
            return key === 'length'
              ? throwing('length trap')
              : Reflect.get(target, key, receiver);
          },
        }),
        'length trap',
      ],
      [
        'an own-property trap',
        new Proxy([look], {
          getOwnPropertyDescriptor(): PropertyDescriptor {
            return throwing('descriptor trap');
          },
        }),
        'descriptor trap',
      ],
      [
        'a getter that throws an unreadable value',
        [
          {
            targets: [toConnection],
            get event(): string {
              throw unreadableThrow;
            },
          },
        ],
        'Unknown error',
      ],
    ];
    for (const [label, value, message] of hostile) {
      expect({ label, reason: reasonFor(value) }).toEqual({
        label,
        reason: `"result" field "events" could not be read: ${message}`,
      });
    }
    for (const value of [revokedList.proxy, [look, revokedEvent.proxy]]) {
      expect(reasonFor(value)).toStartWith(
        '"result" field "events" could not be read: ',
      );
    }
  });
});

describe('isEventList', () => {
  test('accepts a well-formed list, extra fields included', () => {
    expect(isEventList([look, { ...look, eventId: 'req-1:0' }])).toBe(true);
  });

  test.each(MALFORMED)('refuses %s', (_label, value) => {
    expect(isEventList(value)).toBe(false);
  });

  test('refuses a list it cannot read instead of throwing', () => {
    const list = [
      {
        targets: [toConnection],
        get event(): string {
          return throwing('event getter');
        },
      },
    ];

    expect(isEventList(list)).toBe(false);
  });
});

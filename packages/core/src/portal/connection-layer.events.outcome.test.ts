import { describe, expect, spyOn, test } from 'bun:test';

import type { Codec } from '../shared/codec.ts';
import { JsonCodec } from '../shared/codec.ts';
import type { BufferedServerEvent } from '../shared/events.ts';
import type { ExecutorOutcome, RequestExecutor } from '../shared/executor.ts';
import { parseFrame } from '../testing/common.ts';
import { harness, sessionHarness } from '../testing/connection-layer.ts';
import type { SessionHarness } from '../testing/connection-layer.ts';
import { FakeTransport } from '../testing/fake-transport.ts';
import { ConnectionLayer } from './connection-layer.ts';
import type { EventDeliveryHost } from './event-frame.ts';

function eventsSettled(layer: ConnectionLayer): Promise<void> {
  if (layer.health().eventBacklog.frames === 0) return Promise.resolve();
  const { host } = layer as unknown as { readonly host: EventDeliveryHost };
  const settled = Promise.withResolvers<void>();
  const removed = host.backlog.connectionFrameRemoved.bind(host.backlog);
  const observe = spyOn(
    host.backlog,
    'connectionFrameRemoved',
  ).mockImplementation((...args) => {
    removed(...args);
    if (layer.health().eventBacklog.frames === 0) {
      observe.mockRestore();
      settled.resolve();
    }
  });
  return settled.promise;
}

function executionEntered(h: SessionHarness): Promise<void> {
  const entered = Promise.withResolvers<void>();
  const execute = h.controlled.executor.execute.bind(h.controlled.executor);
  spyOn(h.controlled.executor, 'execute').mockImplementationOnce((request) => {
    const outcome = execute(request);
    entered.resolve();
    return outcome;
  });
  return entered.promise;
}

/** Request ids in arrival order, so event ids can be asserted exactly. */
function sequentialIds(): () => string {
  let next = 0;
  return () => {
    next += 1;
    return `req-${next}`;
  };
}

function toConnection(
  connectionId: string,
  event: string,
  payload: unknown,
): BufferedServerEvent {
  return { targets: [{ kind: 'connection', connectionId }], event, payload };
}

function toSession(
  sessionId: string,
  event: string,
  payload: unknown,
): BufferedServerEvent {
  return { targets: [{ kind: 'session', sessionId }], event, payload };
}

function framesOf(
  transport: FakeTransport,
  connectionId: string,
): Record<string, unknown>[] {
  return transport.sentTo(connectionId).map(parseFrame);
}

function eventFrames(
  transport: FakeTransport,
  connectionId: string,
): Record<string, unknown>[] {
  return framesOf(transport, connectionId).filter(
    (frame) => frame.kind === 'event',
  );
}

/**
 * Only the success carrying `result` fails, so its fallback and every other
 * frame still encode.
 */
function failingResultCodec(result: string): Codec {
  const json = new JsonCodec();
  return {
    encode: (value) => {
      if ('ok' in value && value.ok && value.result === result) {
        throw new Error('result is not encodable');
      }
      return json.encode(value);
    },
    decode: (raw) => json.decode(raw),
  };
}

describe('ConnectionLayer events carried by the outcome', () => {
  test('a Session the request bound receives the event the request addressed to it', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      sessionOf: (method) => (method === 'login' ? 's1' : undefined),
      eventsOf: (request) =>
        request.method === 'login'
          ? [toSession('s1', 'welcome', 'ann')]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');

    await h.transport.receive('c1', '{"id":"l1","method":"login"}');
    await eventsSettled(h.layer);

    expect(framesOf(h.transport, 'c1')).toEqual([
      { id: 'l1', ok: true, result: 'login' },
      { kind: 'event', eventId: 'req-1:0', event: 'welcome', payload: 'ann' },
    ]);
    await h.layer.stop();
  });

  test('the response precedes the events of its request on the same connection', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      eventsOf: (request) =>
        request.method === 'look'
          ? [
              toConnection('c1', 'room.description', 'a cave'),
              toConnection('c1', 'room.exits', ['north']),
            ]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');

    const held = h.transport.holdSends('c1');
    const handled = h.transport.receive('c1', '{"id":"k1","method":"look"}');
    await held.entered;
    expect(framesOf(h.transport, 'c1')).toEqual([
      { id: 'k1', ok: true, result: 'look' },
    ]);

    held.release();
    await handled;
    await eventsSettled(h.layer);
    expect(framesOf(h.transport, 'c1')).toEqual([
      { id: 'k1', ok: true, result: 'look' },
      {
        kind: 'event',
        eventId: 'req-1:0',
        event: 'room.description',
        payload: 'a cave',
      },
      {
        kind: 'event',
        eventId: 'req-1:1',
        event: 'room.exits',
        payload: ['north'],
      },
    ]);
    await h.layer.stop();
  });

  test('another target receives the events while the response is still being written', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      eventsOf: (request) =>
        request.method === 'say'
          ? [toConnection('c2', 'room.say', 'hi')]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');

    const held = h.transport.holdSends('c1');
    const handled = h.transport.receive('c1', '{"id":"s1","method":"say"}');
    await held.entered;
    await eventsSettled(h.layer);
    expect(framesOf(h.transport, 'c1')).toEqual([
      { id: 's1', ok: true, result: 'say' },
    ]);
    expect(eventFrames(h.transport, 'c2')).toEqual([
      { kind: 'event', eventId: 'req-1:0', event: 'room.say', payload: 'hi' },
    ]);

    held.release();
    await handled;
    await h.layer.stop();
  });

  test('other targets still receive the events when the requester leaves after its success', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      sessionOf: (method) => (method === 'bind' ? 's2' : undefined),
      eventsOf: (request) =>
        request.method === 'say'
          ? [
              {
                targets: [
                  { kind: 'connection', connectionId: 'c1' },
                  { kind: 'session', sessionId: 's2' },
                ],
                event: 'room.say',
                payload: 'hi',
              },
            ]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"b1","method":"bind"}');

    // The response write starts only once the outcome is in, so holding it
    // places the disconnect after the success.
    const held = h.transport.holdSends('c1');
    const handled = h.transport.receive('c1', '{"id":"s1","method":"say"}');
    await held.entered;
    await h.transport.disconnect('c1');
    held.release();
    await handled;
    await eventsSettled(h.layer);

    expect(eventFrames(h.transport, 'c2')).toEqual([
      { kind: 'event', eventId: 'req-2:0', event: 'room.say', payload: 'hi' },
    ]);
    expect(eventFrames(h.transport, 'c1')).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'EVENT_DROPPED'),
    ).toMatchObject([
      { targetKind: 'connection', connectionId: 'c1', eventId: 'req-2:0' },
    ]);
    await h.layer.stop();
  });

  test('other targets still receive the events when the executor ignores the cancel and succeeds', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      eventsOf: (request) =>
        request.method === 'hang'
          ? [toConnection('c2', 'room.say', 'hi')]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');

    const executing = executionEntered(h);
    const handled = h.transport.receive('c1', '{"id":"h1","method":"hang"}');
    await executing;
    await h.transport.disconnect('c1');
    expect(h.controlled.cancelled).toEqual(['req-1']);
    h.controlled.release();
    await handled;
    await eventsSettled(h.layer);

    expect(eventFrames(h.transport, 'c2')).toEqual([
      { kind: 'event', eventId: 'req-1:0', event: 'room.say', payload: 'hi' },
    ]);
    await h.layer.stop();
  });

  test('a request completing during shutdown drops its events with one EVENTS_DROPPED line', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      sessionOf: (method) => (method === 'bind' ? 's2' : undefined),
      eventsOf: (request) =>
        request.method === 'hang'
          ? [
              toConnection('c1', 'room.description', 'a cave'),
              toSession('s2', 'room.say', 'hi'),
            ]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"b1","method":"bind"}');
    const executing = executionEntered(h);
    const handled = h.transport.receive('c1', '{"id":"h1","method":"hang"}');
    await executing;

    // A held response keeps the drain, and with it the transport, open
    // while the frames are read.
    const held = h.transport.holdSends('c1');
    const stopped = h.layer.stop();
    h.controlled.release();
    await held.entered;
    expect(eventFrames(h.transport, 'c1')).toEqual([]);
    expect(eventFrames(h.transport, 'c2')).toEqual([]);

    held.release();
    await stopped;
    await handled;
    expect(
      h.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
    ).toMatchObject([
      { level: 'warn', requestId: 'req-2', count: 2, reason: 'shutdown' },
    ]);
  });

  test('a response that cannot be encoded drops the events of its request with one EVENTS_DROPPED line', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      sessionOf: (method) => (method === 'bind' ? 's2' : undefined),
      codec: failingResultCodec('say'),
      eventsOf: (request) =>
        request.method === 'say'
          ? [
              toConnection('c1', 'room.description', 'a cave'),
              toSession('s2', 'room.say', 'hi'),
            ]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"b1","method":"bind"}');

    await h.transport.receive('c1', '{"id":"s1","method":"say"}');
    await eventsSettled(h.layer);

    expect(framesOf(h.transport, 'c1')).toEqual([
      {
        id: 's1',
        ok: false,
        error: {
          code: 'INTERNAL_ERROR',
          message: 'result could not be encoded',
        },
      },
    ]);
    expect(eventFrames(h.transport, 'c2')).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
    ).toMatchObject([
      {
        level: 'warn',
        requestId: 'req-2',
        connectionId: 'c1',
        clientRequestId: 's1',
        count: 2,
        reason: 'response-encode-failed',
      },
    ]);
    await h.layer.stop();
  });

  test('a Session change survives a response that cannot be encoded', async () => {
    const h = sessionHarness({
      createRequestId: sequentialIds(),
      sessionOf: (method) => (method === 'login' ? 's1' : undefined),
      codec: failingResultCodec('login'),
      eventsOf: (request) =>
        request.method === 'say'
          ? [toSession('s1', 'room.say', 'hi')]
          : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');

    await h.transport.receive('c1', '{"id":"l1","method":"login"}');
    await h.transport.receive('c2', '{"id":"y1","method":"say"}');
    await eventsSettled(h.layer);

    expect(framesOf(h.transport, 'c1')).toEqual([
      {
        id: 'l1',
        ok: false,
        error: {
          code: 'INTERNAL_ERROR',
          message: 'result could not be encoded',
        },
      },
      { kind: 'event', eventId: 'req-2:0', event: 'room.say', payload: 'hi' },
    ]);
    await h.layer.stop();
  });

  test('a fallback that cannot be encoded either writes nothing, drops the events once and settles the request', async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown): void => {
      unhandled.push(reason);
    };
    process.on('unhandledRejection', onUnhandled);
    try {
      const h = sessionHarness({
        createRequestId: sequentialIds(),
        codec: {
          encode: () => {
            throw new Error('no frame is encodable');
          },
          decode: (raw) => new JsonCodec().decode(raw),
        },
        eventsOf: (request) =>
          request.method === 'say'
            ? [
                toConnection('c1', 'room.description', 'a cave'),
                toConnection('c1', 'room.exits', ['north']),
              ]
            : undefined,
      });
      await h.layer.start();
      h.transport.connect('c1');

      // Resolves only once the request work has settled; a rejection fails here.
      await h.transport.receive('c1', '{"id":"s1","method":"say"}');

      expect(h.transport.sentTo('c1')).toEqual([]);
      expect(
        h.logs().filter((line) => line.code === 'TRANSPORT_SEND_FAILED'),
      ).toMatchObject([{ level: 'warn', stage: 'encode', connectionId: 'c1' }]);
      // An attempted delivery would log its own event encode failure.
      expect(h.logs().filter((line) => 'eventId' in line)).toEqual([]);
      expect(
        h.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
      ).toMatchObject([
        {
          level: 'warn',
          requestId: 'req-1',
          connectionId: 'c1',
          clientRequestId: 's1',
          count: 2,
          reason: 'response-encode-failed',
        },
      ]);
      await h.layer.stop();
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
    expect(unhandled).toEqual([]);
  });

  test('delivers the events of an in-process DispatcherExecutor request', async () => {
    const { transport, dispatcher, layer } = await harness({
      createRequestId: () => 'req-1',
    });
    dispatcher.register(
      'login',
      async (ctx) => {
        ctx.bindSession('s1');
        ctx.emitToSession('s1', 'welcome', 'ann');
        ctx.emit('room.description', 'a cave');
        return 'ok';
      },
      { access: 'public', mayChangeSession: true },
    );
    transport.connect('c1');

    await transport.receive('c1', '{"id":"l1","method":"login"}');
    await eventsSettled(layer);

    const [response, ...events] = framesOf(transport, 'c1');
    expect(response).toEqual({ id: 'l1', ok: true, result: 'ok' });
    // Session and connection addressing keep no emission order between them.
    expect(events).toHaveLength(2);
    expect(events).toEqual(
      expect.arrayContaining([
        { kind: 'event', eventId: 'req-1:0', event: 'welcome', payload: 'ann' },
        {
          kind: 'event',
          eventId: 'req-1:1',
          event: 'room.description',
          payload: 'a cave',
        },
      ]),
    );
    await layer.stop();
  });

  const valid = toConnection('c1', 'room.say', 'hi');
  const malformedEvents: readonly (readonly [string, unknown])[] = [
    ['events is not an array', 'room.say'],
    ['events is an empty array', []],
    ['an event is not an object', [null]],
    [
      'targets is not an array',
      [{ ...valid, targets: { kind: 'connection', connectionId: 'c1' } }],
    ],
    ['targets is empty', [{ ...valid, targets: [] }]],
    [
      'a target kind is unknown',
      [{ ...valid, targets: [{ kind: 'room', roomId: 'r1' }] }],
    ],
    [
      'a connection target has an empty id',
      [{ ...valid, targets: [{ kind: 'connection', connectionId: '' }] }],
    ],
    [
      'a session target has no id',
      [{ ...valid, targets: [{ kind: 'session' }] }],
    ],
    ['the event name is empty', [{ ...valid, event: '' }]],
    ['one event of several is malformed', [valid, { ...valid, event: 7 }]],
  ];

  for (const [label, events] of malformedEvents) {
    test(`answers INTERNAL_ERROR and delivers nothing when ${label}`, async () => {
      const transport = new FakeTransport();
      const outcome: unknown = { ok: true, result: null, events };
      const executor: RequestExecutor = {
        start: () => Promise.resolve(),
        execute: () => Promise.resolve(outcome as ExecutorOutcome),
        cancel: () => Promise.resolve(),
        close: () => Promise.resolve(),
        health: () => ({ state: 'ready', ready: true }),
      };
      const layer = new ConnectionLayer({ transport, executor });
      await layer.start();
      transport.connect('c1');

      await transport.receive('c1', '{"id":"r1","method":"say"}');

      expect(framesOf(transport, 'c1')).toEqual([
        {
          id: 'r1',
          ok: false,
          error: {
            code: 'INTERNAL_ERROR',
            message: 'executor returned a malformed outcome',
          },
        },
      ]);
      await layer.stop();
    });
  }
});

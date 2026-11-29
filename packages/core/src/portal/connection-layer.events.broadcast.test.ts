import { describe, expect, test } from 'bun:test';

import type { Codec, Envelope, ServerFrame } from '../shared/codec.ts';
import { JsonCodec } from '../shared/codec.ts';
import type { ServerEvent } from '../shared/events.ts';
import { parseFrame, tick } from '../testing/common.ts';
import { sessionHarness } from '../testing/layer-harness.ts';

/**
 * One Server emission addressed to several Sessions (ADR-0009): one encode,
 * N deliveries, per-target drops, and the serial slot per Session unchanged.
 */

function broadcast(
  eventId: string,
  sessionIds: string[],
  payload: unknown = 'hi',
): ServerEvent {
  return {
    eventId,
    targets: sessionIds.map((sessionId) => ({ kind: 'session', sessionId })),
    event: 'room.say',
    payload,
  };
}

function eventFrames(
  h: Awaited<ReturnType<typeof sessionHarness>>,
  connectionId: string,
): Record<string, unknown>[] {
  return h.transport
    .sentTo(connectionId)
    .map(parseFrame)
    .filter((frame) => frame.kind === 'event');
}

function dropLines(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'EVENT_DROPPED');
}

/** Counts event-frame encodes so a broadcast's shared frame is observable. */
class CountingEventCodec implements Codec {
  eventEncodes = 0;
  private readonly inner = new JsonCodec();

  encode(value: ServerFrame): string | Uint8Array {
    if ('kind' in value && value.kind === 'event') {
      this.eventEncodes += 1;
    }
    return this.inner.encode(value);
  }

  decode(raw: string | Uint8Array): Envelope {
    return this.inner.decode(raw);
  }
}

describe('ConnectionLayer broadcast delivery', () => {
  test('encodes one shared frame for a broadcast across its targets', async () => {
    const codec = new CountingEventCodec();
    const h = sessionHarness({
      sessionOf: (method) =>
        method === 'bind1' ? 's1' : method === 'bind2' ? 's2' : undefined,
      codec,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c1', '{"id":"1","method":"bind1"}');
    await h.transport.receive('c2', '{"id":"2","method":"bind2"}');
    await tick();
    const before = codec.eventEncodes;

    h.controlled.emit(broadcast('b:0', ['s1', 's2']));
    await tick();

    // One payload, one encode, two connections receiving it.
    expect(codec.eventEncodes - before).toBe(1);
    expect(eventFrames(h, 'c1').map((frame) => frame.eventId)).toEqual(['b:0']);
    expect(eventFrames(h, 'c2').map((frame) => frame.eventId)).toEqual(['b:0']);
    expect(eventFrames(h, 'c1')[0]?.payload).toBe('hi');
    expect(dropLines(h.logs())).toEqual([]);
  });

  test('keeps emission order per connection across successive broadcasts', async () => {
    const h = sessionHarness({
      sessionOf: (method) =>
        method === 'bind1' ? 's1' : method === 'bind2' ? 's2' : undefined,
    });
    await h.layer.start();
    h.transport.connect('c1');
    h.transport.connect('c2');
    await h.transport.receive('c1', '{"id":"1","method":"bind1"}');
    await h.transport.receive('c2', '{"id":"2","method":"bind2"}');

    h.controlled.emit(broadcast('b:0', ['s1', 's2'], 'first'));
    h.controlled.emit(broadcast('b:1', ['s1', 's2'], 'second'));
    await tick();

    expect(eventFrames(h, 'c1').map((frame) => frame.payload)).toEqual([
      'first',
      'second',
    ]);
    expect(eventFrames(h, 'c2').map((frame) => frame.payload)).toEqual([
      'first',
      'second',
    ]);
  });

  test('delivers duplicate targets of one broadcast twice, in order', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"1","method":"bind"}');

    h.controlled.emit(broadcast('b:0', ['s1', 's1']));
    await tick();

    expect(eventFrames(h, 'c1').map((frame) => frame.eventId)).toEqual([
      'b:0',
      'b:0',
    ]);
  });

  test('drops a broadcast per target when no holder exists', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');

    h.controlled.emit(broadcast('b:0', ['s9', 's10']));
    await tick();

    const drops = dropLines(h.logs());
    expect(drops).toHaveLength(2);
    expect(drops[0]).toMatchObject({
      eventId: 'b:0',
      event: 'room.say',
      targetKind: 'session',
      sessionId: 's9',
      reason: 'no connection holds the session',
    });
    expect(drops[1]).toMatchObject({
      eventId: 'b:0',
      targetKind: 'session',
      sessionId: 's10',
      reason: 'no connection holds the session',
    });
  });

  test('folds duplicate unheld targets into one drop bucket in arrival order', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');

    h.controlled.emit(broadcast('b:0', ['s9', 's9']));
    await tick();

    const drops = dropLines(h.logs());
    expect(drops).toHaveLength(2);
    expect(drops[0]).toMatchObject({
      sessionId: 's9',
      count: 1,
      droppedTotal: 1,
    });
    expect(drops[1]).toMatchObject({
      sessionId: 's9',
      count: 1,
      droppedTotal: 2,
    });
  });

  test('names the shared frame and the first target when a broadcast cannot encode', async () => {
    // One frame serves every target, so one encode failure loses the emission
    // for all of them: the line says so once, not once per target.
    class FailingEventCodec implements Codec {
      encode(value: ServerFrame): string | Uint8Array {
        if ('kind' in value && value.kind === 'event') {
          throw new Error('payload is not encodable');
        }
        return new JsonCodec().encode(value);
      }

      decode(raw: string | Uint8Array): Envelope {
        return new JsonCodec().decode(raw);
      }
    }
    const h = sessionHarness({
      sessionOf: (method) => (method === 'bind' ? 's1' : undefined),
      codec: new FailingEventCodec(),
    });
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"1","method":"bind"}');

    h.controlled.emit(broadcast('b:0', ['s1', 's2']));
    await tick();

    const failures = h
      .logs()
      .filter((line) => line.code === 'TRANSPORT_SEND_FAILED');
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatchObject({
      eventId: 'b:0',
      event: 'room.say',
      stage: 'encode',
      targetKind: 'sessions',
      targetCount: 2,
      sessionId: 's1',
      reason: 'payload is not encodable',
    });
    expect(eventFrames(h, 'c1')).toEqual([]);
  });
});

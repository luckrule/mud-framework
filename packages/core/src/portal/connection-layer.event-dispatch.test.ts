import { describe, expect, test } from 'bun:test';

import type { ServerEvent } from '../shared/events.ts';
import { parseFrame, sleep, tick } from '../testing/common.ts';
import { controlledExecutor } from '../testing/connection-layer.ts';
import { sessionHarness } from '../testing/connection-layer.ts';
import type {
  Transport,
  TransportConnection,
  TransportHandlers,
} from '../transport/types.ts';
import { ConnectionLayer } from './connection-layer.ts';

function event(overrides: Partial<ServerEvent> = {}): ServerEvent {
  return {
    eventId: 'e:0',
    targets: [{ kind: 'connection', connectionId: 'c1' }],
    event: 'room.description',
    payload: { text: 'a cave' },
    ...overrides,
  };
}

function sessionEvent(
  eventId: string,
  payload: unknown,
  sessionId = 's1',
): ServerEvent {
  return event({
    eventId,
    targets: [{ kind: 'session', sessionId }],
    payload,
  });
}

interface FrameSource {
  sentTo(connectionId: string): readonly (string | Uint8Array)[];
}

/** Event frames written to `connectionId`, in write order. */
function eventFrames(
  source: FrameSource,
  connectionId: string,
): Record<string, unknown>[] {
  return source
    .sentTo(connectionId)
    .map(parseFrame)
    .filter((frame) => frame.kind === 'event');
}

function dropLines(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'EVENT_DROPPED');
}

function sendFailures(
  lines: Record<string, unknown>[],
): Record<string, unknown>[] {
  return lines.filter((line) => line.code === 'TRANSPORT_SEND_FAILED');
}

describe('ConnectionLayer event dispatch under load', () => {
  test('drops every queued frame when its connection closes and keeps the accounting exact', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');

    // e:0 is on the wire, e:1..e:3 wait in the connection's event queue.
    const held = h.transport.holdSends('c1');
    h.controlled.emit(event({ eventId: 'e:0' }));
    h.controlled.emit(event({ eventId: 'e:1' }));
    h.controlled.emit(event({ eventId: 'e:2' }));
    h.controlled.emit(event({ eventId: 'e:3' }));
    await held.entered;
    await tick();
    expect(h.layer.health().eventBacklog).toMatchObject({ frames: 4 });

    // The queued frames die with the connection; the writing frame is not
    // interrupted (it may already be on the wire, SPEC 3.8).
    await h.transport.disconnect('c1');
    await tick();

    expect(
      eventFrames(h.transport, 'c1').map((frame) => frame.eventId),
    ).toEqual(['e:0']);
    expect(h.layer.health().eventBacklog).toMatchObject({ frames: 1 });
    const drops = dropLines(h.logs());
    // Three drops of one reason and target fold into aggregated lines in queue
    // order: the first two flush (the doubling rule), the third folds into the
    // next line, so its release shows up in the accounting below instead.
    expect(drops).toHaveLength(2);
    expect(drops[0]).toMatchObject({
      eventId: 'e:1',
      count: 1,
      droppedTotal: 1,
      reason: 'the target connection closed before the event was written',
    });
    expect(drops[1]).toMatchObject({
      eventId: 'e:2',
      count: 1,
      droppedTotal: 2,
      reason: 'the target connection closed before the event was written',
    });

    held.release();
    await tick();
    await tick();
    // One frame accounted for exactly once, released exactly once.
    expect(h.layer.health().eventBacklog).toEqual({
      connections: 0,
      frames: 0,
      bytes: 0,
      backlogDisconnects: 0,
    });

    // The closed queue left no state behind: a fresh connection delivers.
    h.transport.connect('c2');
    h.controlled.emit(
      event({
        eventId: 'e:9',
        targets: [{ kind: 'connection', connectionId: 'c2' }],
      }),
    );
    await tick();
    expect(
      eventFrames(h.transport, 'c2').map((frame) => frame.eventId),
    ).toEqual(['e:9']);
  });

  test('releases the session serial slot when queued session events die with their holder', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');
    await h.transport.receive('c1', '{"id":"1","method":"bind"}');
    const hanging = h.transport.receive('c1', '{"id":"2","method":"hang"}');
    await sleep(0);

    // se:0 parks in c1's connection queue behind the hung request and holds
    // the Session's serial slot; se:1 waits in the Session queue behind it.
    h.controlled.emit(sessionEvent('se:0', 'first'));
    h.controlled.emit(sessionEvent('se:1', 'second'));
    await tick();
    expect(h.layer.health().eventBacklog).toMatchObject({ frames: 2 });

    await h.transport.disconnect('c1');
    await tick();

    const drops = dropLines(h.logs());
    expect(drops).toHaveLength(2);
    expect(drops[0]).toMatchObject({
      eventId: 'se:0',
      targetKind: 'session',
      sessionId: 's1',
      reason: 'the target connection closed before the event was written',
    });
    expect(drops[1]).toMatchObject({
      eventId: 'se:1',
      targetKind: 'session',
      sessionId: 's1',
      reason: 'no connection holds the session',
    });

    // The abort released the slot, so the next event reaches the new holder
    // instead of hanging behind frames nobody will ever write.
    h.transport.connect('c2');
    await h.transport.receive('c2', '{"id":"3","method":"bind"}');
    h.controlled.emit(sessionEvent('se:2', 'next'));
    await tick();
    expect(
      eventFrames(h.transport, 'c2').map((frame) => frame.eventId),
    ).toEqual(['se:2']);

    h.controlled.release();
    await hanging;
    await tick();
  });

  test('bounds each stuck write at its own deadline across an idle gap', async () => {
    const h = sessionHarness({ eventSendTimeoutMs: 30 });
    await h.layer.start();
    h.transport.connect('c1');

    const first = h.transport.holdSends('c1');
    h.controlled.emit(event({ eventId: 'e:0' }));
    await first.entered;
    await sleep(45);
    // The writer drained after the verdict: an idle gap sits between the two
    // writes, so the second verdict cannot come from the first write's timer.
    expect(sendFailures(h.logs())).toHaveLength(1);

    const second = h.transport.holdSends('c1');
    h.controlled.emit(event({ eventId: 'e:1' }));
    await second.entered;
    await sleep(45);

    const failures = sendFailures(h.logs());
    expect(failures).toHaveLength(2);
    for (const failure of failures) {
      expect(failure).toMatchObject({
        stage: 'send',
        reason: 'the transport did not settle the write within 30ms',
      });
    }
    expect(
      failures
        .map((line) => String(line.eventId))
        .toSorted((a, b) => a.localeCompare(b)),
    ).toEqual(['e:0', 'e:1']);
    second.release();
  });

  test('bounds a stuck write behind a slower predecessor at the successor deadline', async () => {
    const h = sessionHarness({ eventSendTimeoutMs: 80 });
    await h.layer.start();
    h.transport.connect('c1');

    // e:0 holds the wire for 50ms; e:1 (queued behind it) then hangs. The one
    // armed deadline from e:0's turn must not end e:1's write early: e:1's
    // verdict lands at its own bound, 80ms after ITS write started.
    const first = h.transport.holdSends('c1');
    h.controlled.emit(event({ eventId: 'e:0' }));
    h.controlled.emit(event({ eventId: 'e:1' }));
    await first.entered;
    const second = h.transport.holdSends('c1');
    await sleep(50);
    first.release();
    await second.entered;
    h.controlled.emit(event({ eventId: 'e:2' }));
    await tick();

    // 40ms into e:1's own 80ms bound: no verdict yet, so e:2 must not have
    // started. An implementation that lets the stale deadline fire here ends
    // e:1 early and writes e:2 within this window. The probe margin is wide
    // (40ms) so a slow CI sleep overshoot cannot reach e:1's own verdict.
    await sleep(40);
    expect(
      eventFrames(h.transport, 'c1').map((frame) => frame.eventId),
    ).toEqual(['e:0', 'e:1']);
    expect(sendFailures(h.logs())).toEqual([]);

    await sleep(50);
    const failures = sendFailures(h.logs());
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatchObject({
      eventId: 'e:1',
      reason: 'the transport did not settle the write within 80ms',
    });
    expect(
      eventFrames(h.transport, 'c1').map((frame) => frame.eventId),
    ).toEqual(['e:0', 'e:1', 'e:2']);
    second.release();
  });

  test('a late send settle after the verdict is consumed, not reported twice', async () => {
    const h = sessionHarness({ eventSendTimeoutMs: 20 });
    await h.layer.start();
    h.transport.connect('c1');

    const held = h.transport.holdSends('c1');
    h.controlled.emit(event({ eventId: 'e:0' }));
    await held.entered;
    await sleep(40);
    expect(sendFailures(h.logs())).toHaveLength(1);

    // The socket reports failure only after the layer already ended the write:
    // a late rejection belongs to a frame the layer stopped waiting for.
    held.fail(new Error('late socket death'));
    await tick();
    await tick();
    expect(sendFailures(h.logs())).toHaveLength(1);

    // The verdict released the slot, so the queue keeps moving.
    h.controlled.emit(event({ eventId: 'e:1' }));
    await tick();
    expect(
      eventFrames(h.transport, 'c1').map((frame) => frame.eventId),
    ).toEqual(['e:0', 'e:1']);
  });

  test('a stuck reply write is bounded and the writer keeps serving the connection', async () => {
    const h = sessionHarness({ eventSendTimeoutMs: 20 });
    await h.layer.start();
    h.transport.connect('c1');

    const held = h.transport.holdSends('c1');
    const first = h.transport.receive('c1', '{"id":"r1","method":"work"}');
    await held.entered;
    await sleep(40);

    // The response write failed at the same bound an event frame uses; the
    // failure names no eventId because a response frame has none.
    const failures = sendFailures(h.logs());
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatchObject({
      connectionId: 'c1',
      reason: 'the transport did not settle the write within 20ms',
    });
    expect(failures[0]?.eventId).toBeUndefined();
    await first;

    held.release();
    const second = h.transport.receive('c1', '{"id":"r2","method":"work"}');
    await second;
    expect(
      h.transport
        .sentTo('c1')
        .map(parseFrame)
        .filter((frame) => frame.id === 'r2'),
    ).toHaveLength(1);
  });

  test('writes connection-target events in emission order across separate turns', async () => {
    const h = sessionHarness();
    await h.layer.start();
    h.transport.connect('c1');

    h.controlled.emit(event({ eventId: 'e:0' }));
    await tick();
    h.controlled.emit(event({ eventId: 'e:1' }));
    await tick();
    h.controlled.emit(event({ eventId: 'e:2' }));
    await tick();

    expect(
      eventFrames(h.transport, 'c1').map((frame) => frame.eventId),
    ).toEqual(['e:0', 'e:1', 'e:2']);
    expect(dropLines(h.logs())).toEqual([]);
  });

  test('starts no write inside the dispatch call', async () => {
    // The delivery entry point runs on the executor's event-listener stack;
    // a write that starts there would hand a frame to the transport before
    // the emission loop finished.
    const spy = new SendSpyTransport();
    const controlled = controlledExecutor();
    const layer = new ConnectionLayer({
      transport: spy,
      executor: controlled.executor,
    });
    await layer.start();
    spy.connect('c1');

    controlled.emit(event({ eventId: 'e:0' }));
    expect(spy.sendCalls).toBe(0);
    await tick();
    expect(spy.sendCalls).toBe(1);

    await layer.stop();
  });
});

/** A transport that counts `send` entries so tests can pin when writes start. */
class SendSpyTransport implements Transport {
  sendCalls = 0;
  private handlers: TransportHandlers | undefined;

  start(handlers: TransportHandlers): Promise<void> {
    this.handlers = handlers;
    return Promise.resolve();
  }

  stop(): Promise<void> {
    return Promise.resolve();
  }

  connect(id: string): void {
    const connection: TransportConnection = {
      id,
      send: () => {
        this.sendCalls += 1;
        return Promise.resolve();
      },
      close: () => Promise.resolve(),
    };
    void this.handlers?.onConnect(connection);
  }
}

import type { ServerEvent, ServerEventTarget } from '../shared/events.ts';
import { BACKLOG_CLOSED_REASON } from './connection-state.ts';
import type { EncodedEvent, EventDeliveryHost } from './event-frame.ts';
import {
  closedReason,
  encodeEvent,
  eventTargetFields,
  warnDropped,
  watchQueuedWrite,
  writeEventFrame,
} from './event-frame.ts';
import { EventWrite } from './event-write.ts';
import { enqueueSessionEvent } from './session-event-queue.ts';

/**
 * The entry point of event delivery: it dispatches one Server emission by
 * target. A connection-addressed event joins that connection's writer
 * directly; a Session-addressed one goes through the Session's serial queue,
 * so it keeps emission order across a takeover (SPEC 3.8).
 */

/**
 * Delivers one Server emission (ADR-0008), best-effort: every failure is a
 * warn line, none is thrown, and nothing is buffered for a retry. Each target
 * on the emission is delivered on its own path; a broadcast (ADR-0009) is one
 * emission delivered to every Session on its target list.
 *
 * The emission is encoded once before delivery, and every target hands that
 * same frame to its transport: one payload, one string allocation, N
 * deliveries. A failure to encode therefore loses the emission for all
 * targets at once and is reported once, naming the first target and the
 * count (SPEC 7.1); per-target failures later stay per-target.
 *
 * The write joins the target connection's event queue rather than calling
 * `send` directly. The Server sends a result and then its events on IPC, but
 * the result's reply is written by an async continuation; without a queue a
 * later IPC message could win the race and put an event in front of the
 * response it belongs to.
 *
 * Ordering between events is narrower than "the order the Server emitted them".
 * Events addressed to the same Session are serialized by that Session's queue,
 * so they keep emission order even across a takeover (SPEC 3.8). A
 * connection-target event only shares its connection's event queue, so on one
 * connection a connection-target event and a Session-target event are not
 * guaranteed to appear in emission order.
 */
export function deliverServerEvent(
  host: EventDeliveryHost,
  event: ServerEvent,
): Promise<void> {
  if (!host.acceptingEvents()) {
    return Promise.resolve();
  }
  const encoded = encodeEvent(host, event, eventTargetFields(event.targets));
  if (encoded === undefined) {
    return Promise.resolve();
  }
  const deliveries: Promise<void>[] = [];
  for (const target of event.targets) {
    deliveries.push(deliverEncoded(host, event, target, encoded));
  }
  return Promise.all(deliveries).then(() => undefined);
}

function deliverEncoded(
  host: EventDeliveryHost,
  event: ServerEvent,
  target: ServerEventTarget,
  encoded: EncodedEvent,
): Promise<void> {
  if (target.kind === 'connection') {
    const state = host.connections.get(target.connectionId);
    if (state === undefined) {
      warnDropped(
        host,
        event,
        { targetKind: 'connection', connectionId: target.connectionId },
        'target connection is not available',
      );
      return Promise.resolve();
    }
    // A connection id is the address itself (SPEC 5.2), so it stays pinned even
    // when the Session that used to live there moves on.
    if (state.closed.signal.aborted) {
      // Already closed: queuing it would only fail the write later, and SPEC
      // 3.8 calls a closed target a drop rather than a transport failure.
      warnDropped(
        host,
        event,
        { targetKind: 'connection', connectionId: target.connectionId },
        closedReason(state),
      );
      return Promise.resolve();
    }
    const write = new EventWrite(encoded.bytes, async () => {
      await writeEventFrame(host, state, event, encoded.frame);
      return 'settled' as const;
    });
    const queued = host.queueEvent(state, write);
    if (!queued.accepted) {
      const closing = host.closeForBacklog(state, {
        buffer: 'connection',
        queuedEvents: queued.queuedEvents,
        queuedEventBytes: queued.queuedEventBytes,
        maxQueuedEvents: host.maxQueuedEvents,
        maxQueuedEventBytes: host.maxQueuedEventBytes,
        eventId: event.eventId,
        event: event.event,
      });
      if (!closing) {
        // The connection was already being closed for backlog, so this frame
        // has nowhere to go: a closed target is a drop (SPEC 3.8).
        warnDropped(
          host,
          event,
          { targetKind: 'connection', connectionId: target.connectionId },
          BACKLOG_CLOSED_REASON,
        );
      }
      return Promise.resolve();
    }
    return watchQueuedWrite(host, state, write, event, {
      targetKind: 'connection',
      connectionId: target.connectionId,
    }).then(() => undefined);
  }
  // The Session id is the address, not the holder: each event resolves the
  // holder when its turn starts and again right before the write. The Session
  // queue serializes events across a takeover: the holder may change, but the
  // emission order must not.
  return enqueueSessionEvent(host, target.sessionId, event, encoded);
}

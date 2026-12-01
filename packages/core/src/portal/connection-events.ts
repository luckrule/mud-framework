import type { Logger } from '../logging/types.ts';
import type {
  BufferedServerEvent,
  ServerEvent,
  ServerEventTarget,
} from '../shared/events.ts';
import { createEventId } from '../shared/events.ts';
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
 * so it keeps emission order across a takeover.
 */

/**
 * Delivers one Server emission, best-effort: every failure is a
 * warn line, none is thrown, and nothing is buffered for a retry. Each target
 * on the emission is delivered on its own path; a broadcast is one
 * emission delivered to every Session on its target list.
 *
 * The emission is encoded once before delivery, and every target hands that
 * same frame to its transport: one payload, one string allocation, N
 * deliveries. A failure to encode therefore loses the emission for all
 * targets at once and is reported once, naming the first target and the
 * count; per-target failures later stay per-target.
 *
 * The write joins the target connection's event queue rather than calling
 * `send` directly: a request hands its events over while its own work still
 * runs, and only the queue puts them behind the response they belong to.
 *
 * Ordering between events is narrower than "the order the Server emitted them".
 * Events addressed to the same Session are serialized by that Session's queue,
 * so they keep emission order even across a takeover. A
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

/**
 * Delivers the events of one success, numbered `${requestId}:${index}` in
 * emission order. Called after the Session change and before the response,
 * so a Session the request bound already resolves to its new holder.
 */
export function deliverRequestEvents(
  host: EventDeliveryHost,
  requestId: string,
  events: readonly BufferedServerEvent[],
  logger: Logger,
): void {
  if (!host.acceptingEvents()) {
    // The shutdown summary counts only frames already queued, so a request
    // that finishes during the drain reports its own.
    logger.warn(
      { code: 'EVENTS_DROPPED', count: events.length, reason: 'shutdown' },
      'request events dropped at shutdown',
    );
    return;
  }
  for (const [index, event] of events.entries()) {
    // Delivery logs its own failures; this keeps an unexpected rejection off
    // the unhandled-rejection path.
    void deliverServerEvent(host, {
      eventId: createEventId(requestId, index),
      targets: event.targets,
      event: event.event,
      payload: event.payload,
    }).catch(() => undefined);
  }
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
    // A connection id is the address itself, so it stays pinned even
    // when the Session that used to live there moves on.
    if (state.closed.signal.aborted) {
      // Already closed: queuing it would only fail the write later, and a
      // closed target is a drop rather than a transport failure.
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
        // The connection was already being closed for a backlog, so this
        // frame has nowhere to go: a closed target is a drop.
        warnDropped(
          host,
          event,
          { targetKind: 'connection', connectionId: target.connectionId },
          closedReason(state),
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

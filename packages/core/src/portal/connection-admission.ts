import type { Logger } from '../logging/types.ts';
import type { ResponseEnvelope } from '../shared/codec.ts';
import { messageOf } from '../shared/validation.ts';
import {
  FRAMEWORK_QUEUE_FULL,
  FRAMEWORK_SHUTDOWN,
} from '../shared/wire-codes.ts';
import type { TransportConnection } from '../transport/types.ts';
import type { LayerHost } from './connection-host.ts';
import { reply } from './connection-reply.ts';
import type {
  BacklogCloseReason,
  ConnectionState,
} from './connection-state.ts';
import { BACKLOG_CLOSED_REASONS } from './connection-state.ts';
import { ConnectionWriter } from './connection-writer.ts';
import type { BacklogOverflow } from './event-write.ts';
import type { ConnectionLayerStatus } from './health.ts';

/**
 * A hard per-connection cap is required. 1000 absorbs a legitimate burst
 * (a client replaying its backlog after a reconnect) while bounding the memory
 * one connection can pin; a deeper backlog means the client is flooding or the
 * handler is badly behind, and either way a human should hear about it.
 */
export const DEFAULT_MAX_QUEUED_PER_CONNECTION = 1000;

/**
 * A cap on live connections, not on business Session lifetime. A
 * route is held by a connection, so bounding admissions also bounds the
 * routing table without refusing a binding after its handler succeeded.
 * 10k leaves room for a large deployment; an operator with more concurrent
 * players raises it explicitly.
 */
export const DEFAULT_MAX_CONNECTIONS = 10_000;

/**
 * Events allowed to wait in one buffer before the connection owning
 * it is closed. The same bound applies to each connection's event queue and each
 * Session's pending queue. 1024 covers a burst a healthy transport is still
 * draining while capping the memory one slow reader can pin; a deeper backlog
 * means the client is not reading, so the connection is closed rather than
 * silently losing events.
 */
export const DEFAULT_MAX_QUEUED_EVENTS = 1024;

/**
 * Byte side of the same bound. 4 MiB matches the frame cap's order of
 * magnitude: a client that cannot drain a few MiB of events is not going to
 * catch up, and unbounded growth is exactly the failure this bound prevents.
 */
export const DEFAULT_MAX_QUEUED_EVENT_BYTES = 4 * 1024 * 1024;

/**
 * Aggregate event bytes above which the layer warns once. The
 * per-queue bounds only cap one slow reader; many slow readers add up to a
 * number no single bound sees, and the default envelope (connection cap times
 * per-queue bytes) is far larger than any machine. 1 GiB is two orders of
 * magnitude above the few MiB a healthy backlog holds, so crossing it means the
 * deployment is short of capacity rather than applying normal backpressure.
 * Operators size it against container memory; the warning never rejects or
 * drops an event.
 */
export const DEFAULT_EVENT_BACKLOG_WARN_BYTES = 1024 * 1024 * 1024;

/**
 * Refusal writes one connection may have in flight. A refusal (queue full,
 * shutdown) skips the request queue so the client hears it at once, which
 * leaves it outside the writer's one-write-at-a-time bound. A client that reads
 * settles each refusal as soon as the transport takes it, so writes piling up
 * here mean it keeps sending while not reading; past this bound the connection
 * is closed like an overflowing event buffer. 64 absorbs a pipelined burst
 * while keeping the writes, timers and promises one connection can pin small.
 */
export const MAX_REFUSALS_IN_FLIGHT = 64;

/**
 * What admission and the refusal paths need from the layer: fixed limits, the
 * live connection table, the wire format for answering a refused frame, the
 * refusal writes in flight, the backlog closes already started, and the event
 * backlog a new connection's queue reports to. The status is passed per call,
 * because a refusal must observe it at the moment the transport delivers the
 * connection or message.
 */
export type AdmissionHost = Pick<
  LayerHost,
  | 'codec'
  | 'logger'
  | 'connections'
  | 'maxConnections'
  | 'maxQueuedPerConnection'
  | 'refusals'
  | 'backlogCloses'
  | 'maxQueuedEvents'
  | 'maxQueuedEventBytes'
  | 'backlog'
  | 'sendTimeoutMs'
>;

export function onConnect(
  host: AdmissionHost,
  status: ConnectionLayerStatus,
  connection: TransportConnection,
): Promise<void> {
  if (status === 'stopping' || status === 'stopped') {
    // No new connection is admitted once shutdown started.
    // Not registering it is enough: `onMessage` refuses on status before it
    // ever looks the connection up, so nothing is silently dropped.
    return Promise.resolve();
  }
  if (host.connections.size >= host.maxConnections) {
    // Admission is the only point before a request is read, so it is the only
    // place a refusal has no side effect. The client is told to retry rather
    // than left waiting on a connection this layer will not serve.
    host.logger.warn(
      {
        connectionId: connection.id,
        limit: host.maxConnections,
        closeReason: 'connection-limit',
      },
      'connection refused: connection limit reached',
    );
    return closeRefused(host, connection);
  }
  const closed = new AbortController();
  const state: ConnectionState = {
    connection,
    writer: new ConnectionWriter({
      maxQueuedEvents: host.maxQueuedEvents,
      maxQueuedEventBytes: host.maxQueuedEventBytes,
      backlog: host.backlog,
      logger: host.logger,
      closed: closed.signal,
    }),
    queued: 0,
    inFlight: new Set(),
    closed,
    backlogClosed: undefined,
  };
  host.connections.set(connection.id, state);
  return Promise.resolve();
}

/** Best effort: a failed close must not escape into the transport. */
async function closeRefused(
  host: AdmissionHost,
  connection: TransportConnection,
): Promise<void> {
  try {
    await connection.close('connection-limit');
  } catch (error) {
    host.logger.warn(
      { connectionId: connection.id, reason: messageOf(error) },
      'refused connection could not be closed',
    );
  }
}

/**
 * Closes the connection that owns an overflowing event buffer.
 *
 * A close with the `event-backlog` reason is issued at once: waiting for the
 * queue to drain waits for the non-reading client that caused the overflow.
 * Because the overflow is not a client disconnect, `backlogClosed` marks the
 * state before the transport reports the close: `onDisconnect` must release
 * the route and queued frames but leave executing requests alone, and let
 * their result fail to write (`TRANSPORT_SEND_FAILED`).
 *
 * Returns false when this connection is already being closed for a backlog:
 * the caller then treats the frame as a closed-target drop instead of a second
 * close, so a frame refused in that window is still reported rather than
 * silently discarded.
 */
export function closeForBacklog(
  host: AdmissionHost,
  state: ConnectionState,
  overflow: BacklogOverflow,
): boolean {
  if (state.backlogClosed !== undefined) {
    return false;
  }
  host.backlog.recordBacklogDisconnect();
  host.logger.warn(
    {
      connectionId: state.connection.id,
      ...(overflow.sessionId === undefined
        ? {}
        : { sessionId: overflow.sessionId }),
      code: 'EVENT_BACKLOG_DISCONNECTED',
      reason: 'event buffer reached its bound',
      buffer: overflow.buffer,
      eventId: overflow.eventId,
      event: overflow.event,
      queuedEvents: overflow.queuedEvents,
      queuedEventBytes: overflow.queuedEventBytes,
      maxQueuedEvents: overflow.maxQueuedEvents,
      maxQueuedEventBytes: overflow.maxQueuedEventBytes,
      closeReason: 'event-backlog',
    },
    'connection closed: server event backlog reached its bound',
  );
  requestBacklogClose(host, state.connection, state, 'event-backlog');
  return true;
}

/**
 * The close both backlog bounds issue, recorded in `backlogCloses` for the
 * refusal bound and on a tracked state for the fences.
 *
 * The state is marked and its `closed` aborted at the decision, before the
 * transport is asked to close. The interface lets the report arrive inside
 * `close()` or any time after it: a report inside the call must already see the
 * mark, and until a later one arrives the table still holds the state, so a
 * queued request would start and commit writes for a player this layer has
 * already decided to disconnect. Aborting releases a waiter on the Session
 * barrier at once and marks the fence `handle` and `startAfterGate` check.
 *
 * Best effort like `closeRefused`: a transport failure is logged rather than
 * thrown, because there is no caller to hand it to and the connection is
 * unusable either way.
 */
function requestBacklogClose(
  host: AdmissionHost,
  connection: TransportConnection,
  state: ConnectionState | undefined,
  reason: BacklogCloseReason,
): void {
  host.backlogCloses.set(connection, reason);
  if (state !== undefined) {
    state.backlogClosed = reason;
    state.closed.abort();
  }
  void connection.close(reason).catch((error: unknown) => {
    host.logger.warn(
      { connectionId: connection.id, reason: messageOf(error) },
      reason === 'event-backlog'
        ? 'connection could not be closed after an event backlog overflow'
        : 'connection could not be closed after a refusal backlog overflow',
    );
  });
}

export function refuseQueue(
  host: AdmissionHost,
  state: ConnectionState,
  id: string | undefined,
  method?: string,
  requestId?: string,
): Promise<void> {
  host.logger.warn(
    {
      connectionId: state.connection.id,
      ...(requestId === undefined ? {} : { requestId }),
      ...(id === undefined ? {} : { clientRequestId: id }),
      method,
      code: FRAMEWORK_QUEUE_FULL,
      queued: state.queued,
      limit: host.maxQueuedPerConnection,
    },
    'request refused: input queue is full',
  );
  return writeRefusal(
    host,
    state.connection,
    {
      id: id ?? '',
      ok: false,
      error: {
        code: FRAMEWORK_QUEUE_FULL,
        message: `input queue is full (${host.maxQueuedPerConnection} waiting)`,
      },
    },
    requestId,
  );
}

/** Input arriving after shutdown started gets a stable code. */
export async function refuseAfterShutdown(
  host: AdmissionHost,
  connection: TransportConnection,
  payload: string | Uint8Array,
): Promise<void> {
  let id: string | undefined;
  try {
    id = host.codec.decode(payload).id;
    // A custom codec may return an empty id. Shutdown has no INVALID_ENVELOPE
    // path, so treat it like an unreadable frame: answer with an empty id and
    // omit the field from the log instead of reporting it as a correlation key.
    if (id.length === 0) {
      id = undefined;
    }
  } catch {
    // Unreadable frame during shutdown: still answer, with no correlation.
    id = undefined;
  }
  logShutdownRefusal(host, connection, id, undefined);
  await writeRefusal(host, connection, shutdownRefusal(id), undefined);
}

/**
 * Refuses a queued request whose wait shutdown ended. It runs inside the
 * writer's turn, so unlike the other refusals it needs no bound of its own.
 */
export async function refuseWithId(
  host: AdmissionHost,
  connection: TransportConnection,
  id: string | undefined,
  requestId?: string,
): Promise<void> {
  logShutdownRefusal(host, connection, id, requestId);
  await reply(
    host,
    connection,
    shutdownRefusal(id),
    // The request's own logger is not in scope here, so this child is the only
    // correlation a failed write gets.
    host.logger.child({
      connectionId: connection.id,
      ...(requestId === undefined ? {} : { requestId }),
    }),
  );
}

function logShutdownRefusal(
  host: AdmissionHost,
  connection: TransportConnection,
  id: string | undefined,
  requestId: string | undefined,
): void {
  host.logger.warn(
    {
      connectionId: connection.id,
      ...(requestId === undefined ? {} : { requestId }),
      ...(id === undefined ? {} : { clientRequestId: id }),
      code: FRAMEWORK_SHUTDOWN,
      reason: 'request arrived after shutdown started',
    },
    'request refused',
  );
}

/** The failure response a refused frame is answered with. */
type Refusal = Extract<ResponseEnvelope, { ok: false }>;

function shutdownRefusal(id: string | undefined): Refusal {
  return {
    id: id ?? '',
    ok: false,
    error: {
      code: FRAMEWORK_SHUTDOWN,
      message: 'connection layer is shutting down',
    },
  };
}

/**
 * Writes a refusal outside the connection writer, within
 * `MAX_REFUSALS_IN_FLIGHT`. A refusal that finds the bound full is not written.
 */
async function writeRefusal(
  host: AdmissionHost,
  connection: TransportConnection,
  response: Refusal,
  requestId: string | undefined,
): Promise<void> {
  // A refused frame skips the scheduler, so this is the only place its lines
  // can be correlated with the request it answers.
  const logger = host.logger.child({
    connectionId: connection.id,
    ...(requestId === undefined ? {} : { requestId }),
  });
  let writes = host.refusals.get(connection);
  if (writes === undefined) {
    writes = { inFlight: 0 };
    host.refusals.set(connection, writes);
  }
  if (writes.inFlight >= MAX_REFUSALS_IN_FLIGHT) {
    refuseOverBound(host, connection, writes.inFlight, response, logger);
    return;
  }
  writes.inFlight += 1;
  try {
    await reply(host, connection, response, logger);
  } finally {
    writes.inFlight -= 1;
  }
}

/**
 * Records the refusal that found the bound full. A connection this layer is not
 * closing yet is closed with the `refusal-backlog` reason, by the same rules as
 * an event backlog close: executing requests keep running and work that never
 * started stays fenced. One already being closed for either bound is not closed
 * again: the refusal is a drop, as an overflowing event on such a connection
 * is.
 */
function refuseOverBound(
  host: AdmissionHost,
  connection: TransportConnection,
  inFlight: number,
  response: Refusal,
  logger: Logger,
): void {
  const refused = {
    ...(response.id === '' ? {} : { clientRequestId: response.id }),
    refusal: response.error.code,
    refusalsInFlight: inFlight,
    maxRefusalsInFlight: MAX_REFUSALS_IN_FLIGHT,
  };
  const closing = host.backlogCloses.get(connection);
  if (closing !== undefined) {
    logger.warn(
      {
        ...refused,
        code: 'REFUSAL_DROPPED',
        reason: BACKLOG_CLOSED_REASONS[closing],
      },
      'refusal dropped: the connection is already being closed',
    );
    return;
  }
  logger.warn(
    {
      ...refused,
      code: 'REFUSAL_BACKLOG_DISCONNECTED',
      reason: 'refusal writes in flight reached their bound',
      closeReason: 'refusal-backlog',
    },
    'connection closed: refusal backlog reached its bound',
  );
  const state = host.connections.get(connection.id);
  requestBacklogClose(
    host,
    connection,
    state?.connection === connection ? state : undefined,
    'refusal-backlog',
  );
}

export interface DisconnectHooks {
  /** Drops the Session route this connection holds. */
  releaseRoute(connectionId: string): void;
  /** Ends one accepted request whose result nobody can read. */
  cancel(requestId: string, connectionId: string): Promise<void>;
}

export async function onDisconnect(
  host: AdmissionHost,
  connection: TransportConnection,
  hooks: DisconnectHooks,
): Promise<void> {
  const state = host.connections.get(connection.id);
  // The id is the map key, but the connection object is the identity: a stale
  // disconnect that arrives after a replacement reused the id must not delete
  // the new state or cancel its requests. The contract is that transport ids
  // are unique for the life of the layer; this guard keeps a
  // violating transport from corrupting the replacement's routing.
  if (state === undefined || state.connection !== connection) {
    return;
  }
  host.connections.delete(connection.id);
  hooks.releaseRoute(connection.id);
  // Only this connection's wait is released; other holders still wait for its
  // framework request completion, even when cancellation settles later.
  state.closed.abort();
  if (state.backlogClosed !== undefined) {
    // The layer closed this connection itself: requests already
    // executing keep running and settle normally, because the contract keeps
    // their terminal state unchanged. `inFlight` is not cleared here for the
    // same reason — each request removes its own id when it settles. Queued
    // event frames are cancelled by the writer's own abort path.
    return;
  }
  // Default policy: a connection closing mid-request cancels it. The
  // handler may still be running, but nobody can read its result, and letting
  // it commit would leave a state change the player never saw.
  const cancels: Promise<void>[] = [];
  for (const requestId of state.inFlight) {
    cancels.push(hooks.cancel(requestId, connection.id));
  }
  state.inFlight.clear();
  await Promise.all(cancels);
}

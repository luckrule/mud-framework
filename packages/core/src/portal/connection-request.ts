import type { Envelope } from '../shared/codec.ts';
import type { ExecutorOutcome } from '../shared/executor.ts';
import { elapsedMs } from '../shared/timeout.ts';
import { messageOf } from '../shared/validation.ts';
import { TRANSPORT_CLOSED, failureLogLevel } from '../shared/wire-codes.ts';
import type { TransportConnection } from '../transport/types.ts';
import type { AdmissionHost } from './connection-admission.ts';
import {
  refuseAfterShutdown,
  refuseQueue,
  refuseWithId,
} from './connection-admission.ts';
import type { LayerHost } from './connection-host.ts';
import { isExecutorOutcome, toFailure } from './connection-outcome-guards.ts';
import { rawLengthOf, rejectEnvelope, reply } from './connection-reply.ts';
import type { ConnectionState, RequestSeat } from './connection-state.ts';
import { BACKLOG_CLOSED_REASON, acquireSeat } from './connection-state.ts';
import type { ConnectionLayerStatus } from './health.ts';

/**
 * What request handling needs from the layer: the admission view plus the three
 * collaborators a request touches (id minting, Session routing, execution) and
 * the writer hand-off.
 */
export type RequestHost = AdmissionHost &
  Pick<LayerHost, 'createRequestId' | 'router' | 'executor' | 'enqueue'>;

export function onMessage(
  host: RequestHost,
  status: ConnectionLayerStatus,
  connection: TransportConnection,
  payload: string | Uint8Array,
): Promise<void> {
  if (status === 'stopping' || status === 'stopped') {
    // SPEC 6.3 step 1: the layer no longer accepts input. A stable code beats
    // silence, because the client is still waiting for an answer.
    return refuseAfterShutdown(host, connection, payload);
  }
  const state = host.connections.get(connection.id);
  if (state === undefined) {
    // Not a tracked connection (a race with stop, or a transport that
    // reconnects with a fresh object): there is nobody to answer.
    return Promise.resolve();
  }
  // Decode for correlation, but budget every ordered reply, including bad
  // frames: retaining uncounted callbacks would make this queue unbounded.
  let envelope: Envelope;
  try {
    envelope = decodeEnvelope(host, payload);
  } catch (error) {
    if (state.queued >= host.maxQueuedPerConnection) {
      return refuseQueue(host, state, undefined);
    }
    const rawLength = rawLengthOf(payload);
    const reason = messageOf(error);
    const seat = acquireSeat(state);
    return host.enqueue(
      state,
      async () => {
        seat.release();
        await rejectEnvelope(host, connection, rawLength, reason);
      },
      // A frame that could not be decoded never became a Request, so it has no
      // identity to report; only its seat has to be released.
      { onDropped: () => seat.release() },
    );
  }
  // Assigned when the decoded request enters the framework, before the queue
  // cap decides whether it gets a seat: a refusal is still a Request whose log
  // line must be correlatable, while a malformed frame is not and never reaches
  // this point (SPEC 7.3).
  const requestId = host.createRequestId();
  if (state.queued >= host.maxQueuedPerConnection) {
    return refuseQueue(host, state, envelope.id, envelope.method, requestId);
  }
  const seat = acquireSeat(state);
  return host.enqueue(
    state,
    () => startAfterGate(host, state, envelope, requestId, seat),
    {
      identity: {
        requestId,
        method: envelope.method,
        clientRequestId: envelope.id,
      },
      // Shutdown drops the work before it starts, so the release that would
      // have happened inside `startAfterGate` never runs.
      onDropped: () => seat.release(),
    },
  );
}

/**
 * The default codec rejects an empty id, but a replacement is outside code and
 * may not. A frame without an id cannot be correlated, so it takes the same
 * rejection path as a frame that failed to decode instead of becoming a request
 * whose log line would carry `clientRequestId: ''` (SPEC 5.4, 7.3).
 */
function decodeEnvelope(
  host: RequestHost,
  payload: string | Uint8Array,
): Envelope {
  const envelope = host.codec.decode(payload);
  if (envelope.id.length === 0) {
    throw new Error('envelope "id" must be a non-empty string');
  }
  return envelope;
}

async function startAfterGate(
  host: RequestHost,
  state: ConnectionState,
  envelope: Envelope,
  requestId: string,
  seat: RequestSeat,
): Promise<void> {
  const ran = await host.router.run(
    state.connection.id,
    state.closed.signal,
    async (sessionId, terminal) => {
      seat.release();
      await handle(host, state, envelope, sessionId, terminal, requestId);
    },
  );
  if (!ran) {
    seat.release();
    if (state.backlogClosed) {
      // The layer closed this connection itself (SPEC 3.8), so no reply is
      // written: a shutdown refusal would tell the client this layer is
      // shutting down when it is not, and the socket is on its way out anyway.
      logDroppedBeforeStart(
        host,
        state,
        envelope,
        requestId,
        BACKLOG_CLOSED_REASON,
      );
      return;
    }
    // Shutdown can stop waiting, but cannot start overlapping Session work.
    if (host.connections.get(state.connection.id) === state) {
      await refuseWithId(host, state.connection, envelope.id, requestId);
      return;
    }
    // The wait ended because this connection closed before the request could
    // start, or because a shutdown whose drain wait timed out had already
    // cleared the table; either way nobody can read a reply on it.
    logDroppedBeforeStart(host, state, envelope, requestId);
  }
}

/** A queued request that must not start because its connection is gone. */
function logDroppedBeforeStart(
  host: RequestHost,
  state: ConnectionState,
  envelope: Envelope,
  requestId: string,
  reason = 'connection closed',
): void {
  host.logger
    .child({
      requestId,
      connectionId: state.connection.id,
      clientRequestId: envelope.id,
    })
    .warn(
      {
        method: envelope.method,
        code: TRANSPORT_CLOSED,
        reason,
      },
      'request dropped before start',
    );
}

async function handle(
  host: RequestHost,
  state: ConnectionState,
  envelope: Envelope,
  sessionId: string | undefined,
  terminal: Promise<void>,
  requestId: string,
): Promise<void> {
  const connection = state.connection;
  const method = envelope.method;
  const clientRequestId = envelope.id;
  const requestPayload = envelope.payload;

  // The id was minted when the request entered the framework (SPEC 7.3), so
  // every line about it — including the executor's and the replay's — shares
  // it. The Session this connection already holds is read before the request
  // runs: a request that binds a Session still runs as unbound, and the binding
  // it declares is applied only after it succeeds. Every request line carries
  // it (SPEC 7.1), which is why the logger is built after this lookup.
  const logger = host.logger.child({
    requestId,
    connectionId: connection.id,
    clientRequestId,
    ...(sessionId === undefined ? {} : { sessionId }),
  });
  const startedAt = performance.now();

  // The ConnectionState captured when the request took its queue seat is the
  // only identity it may act under: looking the id up again would let a request
  // that waited behind another one run as the replacement that reused the id
  // after this connection closed (SPEC 5.2). Executing it would commit writes
  // for a player who is gone — the same defect as running a cancelled request
  // (SPEC 3.6) — so it ends here, before it acquires a transaction. Shutdown
  // keeps its states tracked while it drains accepted work (SPEC 6.3), so this
  // check rejects only the disconnect/replacement case. Boundary: when the
  // drain wait times out, `doStop` clears the table, so a request still parked
  // behind the Session barrier at that point sees the same mismatch and is
  // logged as TRANSPORT_CLOSED instead of FRAMEWORK_SHUTDOWN; it still does not
  // run.
  //
  // `backlogClosed` is the second half of the same fence (SPEC 3.8): the layer
  // closed this connection itself, and the state stays in the table until the
  // transport reports the close, so the identity check alone would let a queued
  // request start in that window. The Session gate is not enough either: with
  // no unfinished work for the Session it returns without observing the abort.
  if (host.connections.get(connection.id) !== state || state.backlogClosed) {
    logger.warn(
      {
        method,
        code: TRANSPORT_CLOSED,
        reason: state.backlogClosed
          ? BACKLOG_CLOSED_REASON
          : 'connection closed',
      },
      'request dropped before start',
    );
    return;
  }
  // Registered before the executor is called, so a disconnect from this point
  // on cancels the request. A request still waiting behind another at the
  // Session barrier has not reached here and is not in this set: the
  // disconnect drops it before start through the aborted `closed` signal.
  state.inFlight.add(requestId);
  let outcome: ExecutorOutcome;
  try {
    const raw: unknown = await host.executor.execute({
      requestId,
      connectionId: connection.id,
      clientRequestId,
      // The Session this connection already holds: the only source of
      // `RequestContext.sessionId` (SPEC 2) and of the Session ID on every
      // request line (SPEC 7.1). Read before the call, so a request that binds
      // a Session still runs as unbound — the binding it declares is applied
      // only after it succeeds.
      sessionId,
      method,
      payload: requestPayload,
    });
    // The guard exists because the executor is outside code: an outcome
    // without `error` would otherwise produce no frame at all, which is the
    // silent drop SPEC 3.5 forbids. A valid outcome is passed through as is;
    // the guard only checks the shape and rewrites no field.
    outcome = isExecutorOutcome(raw)
      ? raw
      : toFailure(new Error('executor returned a malformed outcome'));
  } catch (error) {
    // The interface forbids throwing, but an executor is outside code. An
    // escaping throw would reject `handle` and leave the client unanswered,
    // which is the silent drop SPEC 3.5 forbids, so it is mapped to the same
    // failure path as a returned `{ok:false}`.
    outcome = toFailure(error);
  } finally {
    state.inFlight.delete(requestId);
  }
  if (outcome.ok) {
    // SPEC 2: a Session change a handler declared takes effect only when the
    // request succeeded, so a failed login leaves no route behind. Applied
    // before the reply so a reconnect sees the new holder as soon as the client
    // can, and so the reply itself is part of the request work a later handoff
    // waits for.
    //
    // Backlog close takes effect before the transport reports disconnect; a
    // late success must not reclaim a route for that logically closed state.
    const change = outcome.sessionChange;
    if (
      change !== undefined &&
      host.connections.get(connection.id) === state &&
      !state.backlogClosed
    ) {
      if (change.type === 'bind') {
        host.router.bind(connection.id, change.sessionId, terminal, logger);
      } else {
        // Deliberately behind the same success check: a failed unbind keeps the
        // existing route. `unbind` leaves the Session's unfinished barrier in
        // place (INV-004). A Session this connection no longer holds belongs to
        // its successor, so the late unbind is dropped instead of silently
        // detaching the new holder (SPEC 3.2).
        const unbound = host.router.unbind(connection.id, sessionId, logger);
        if (unbound === 'held-by-other' && sessionId !== undefined) {
          logger.warn(
            {
              connectionId: connection.id,
              sessionId,
              code: 'SESSION_CHANGE_DROPPED',
              reason: 'session was taken over by another connection',
            },
            'session change dropped',
          );
        }
      }
    }
    await reply(
      host,
      connection,
      { id: clientRequestId, ok: true, result: outcome.result },
      logger,
      // The reply write runs inside this writer's drain turn, so it shares the
      // one lazy bound timer with the connection's event frames.
      state.writer.sendBound,
    );
    return;
  }
  // An untracked (or replaced) connection means `onDisconnect` already ran: the
  // request ended because the client left, which is expected, and nobody can
  // read a reply. Writing one would only add a TRANSPORT_SEND_FAILED error on
  // top of the cancel the executor already logged (SPEC 7.1).
  if (host.connections.get(connection.id) !== state) {
    logger.debug(
      {
        method,
        code: outcome.error.code,
        durationMs: elapsedMs(startedAt),
      },
      'request ended after the connection closed',
    );
    return;
  }
  // warn for a business refusal: it is an expected outcome the Extension decided
  // on, and SPEC 7.1 forbids recording those at error level. The IPC protocol
  // carries no category, so the shared framework-code list is the only judgement
  // both processes can apply (wire-codes.ts).
  logger[failureLogLevel(outcome.error)](
    {
      method,
      code: outcome.error.code,
      durationMs: elapsedMs(startedAt),
      reason: outcome.error.message,
    },
    'request failed',
  );
  await reply(
    host,
    connection,
    {
      id: clientRequestId,
      ok: false,
      // The wire contract is `{code, message}` (SPEC 7.2); the category is
      // internal and must not become a client-visible field.
      error: { code: outcome.error.code, message: outcome.error.message },
    },
    logger,
    state.writer.sendBound,
  );
}

export async function cancelQuietly(
  host: RequestHost,
  requestId: string,
  connectionId: string,
): Promise<void> {
  try {
    await host.executor.cancel(requestId, TRANSPORT_CLOSED);
  } catch (error) {
    // The interface forbids throwing, but an executor is outside code. One
    // failed cancel must not keep the remaining requests on this connection
    // alive, and there is no caller to hand the failure to.
    host.logger.error(
      {
        requestId,
        connectionId,
        code: TRANSPORT_CLOSED,
        reason: messageOf(error),
      },
      'request could not be cancelled',
    );
  }
}

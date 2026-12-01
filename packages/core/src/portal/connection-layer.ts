import { randomUUID } from 'node:crypto';

import { createJsonLogger } from '../logging/json-logger.ts';
import { safeLogger } from '../logging/safe-logger.ts';
import type { Logger } from '../logging/types.ts';
import { JsonCodec } from '../shared/codec.ts';
import type { Codec } from '../shared/codec.ts';
import type { RequestExecutor } from '../shared/executor.ts';
import { settleWithin } from '../shared/timeout.ts';
import {
  assertPositiveInteger,
  assertTimerDelay,
  clampTimerDelay,
  messageOf,
  toError,
} from '../shared/validation.ts';
import type {
  Transport,
  TransportConnection,
  TransportHandlers,
} from '../transport/types.ts';
import {
  DEFAULT_EVENT_BACKLOG_WARN_BYTES,
  DEFAULT_MAX_CONNECTIONS,
  DEFAULT_MAX_QUEUED_EVENTS,
  DEFAULT_MAX_QUEUED_EVENT_BYTES,
  DEFAULT_MAX_QUEUED_PER_CONNECTION,
  closeForBacklog,
  onConnect as admitConnection,
  onDisconnect as disconnectConnection,
} from './connection-admission.ts';
import { deliverServerEvent } from './connection-events.ts';
import type { LayerHost } from './connection-host.ts';
import {
  DEFAULT_STOP_TIMEOUT_MS,
  EXECUTOR_CLOSE_SLACK_MS,
  resolveSendTimeoutMs,
} from './connection-layer-options.ts';
import type { ConnectionLayerOptions } from './connection-layer-options.ts';
import {
  cancelQuietly,
  onMessage as receiveMessage,
} from './connection-request.ts';
import type { ConnectionState } from './connection-state.ts';
import { EventBacklog } from './event-backlog.ts';
import { EventDropLog } from './event-drop-log.ts';
import type { ConnectionHealth, ConnectionLayerStatus } from './health.ts';
import { connectionHealthSnapshot, readExecutorHealth } from './health.ts';
import { discardSessionQueues } from './session-event-queue.ts';
import type { SessionEventQueue } from './session-queue-state.ts';
import { SessionRouter } from './session-router.ts';

/**
 * Wires a transport to an executor. It owns only what sits between the two:
 * decode, per-connection ordering, Session routing, error mapping and encode.
 * The routing table and its ordering gate live in `SessionRouter`;
 * this layer applies the gate at the head of the connection's request queue and
 * carries no business state, which belongs to the business process.
 * Replay is `IpcExecutor`'s and input buffering is the `queued`
 * counter itself.
 */
export class ConnectionLayer implements TransportHandlers {
  private readonly transport: Transport;
  private readonly executor: RequestExecutor;
  private readonly codec: Codec;
  private readonly logger: Logger;
  private readonly createRequestId: () => string;
  private readonly shutdownTimeoutMs: number;
  /** Bound on every downlink write: event frames and response frames. */
  private readonly sendTimeoutMs: number;
  private readonly connections = new Map<string, ConnectionState>();
  /** Per-Session serialization and bounds for Server events. */
  private readonly sessionQueues = new Map<string, SessionEventQueue>();
  /** Every event buffer reports here, so health sees detached queues too. */
  private readonly backlog: EventBacklog;
  /**
   * Aggregates `EVENT_DROPPED` lines. Closed at the end of shutdown so its
   * folded batches are written; a restart is a new layer with a fresh log.
   */
  private readonly dropLog: EventDropLog;
  /** Which connection holds which Session, and the reconnect gate. */
  private readonly router: SessionRouter;
  /** One host object; each module takes the narrow `Pick` it declares. */
  private readonly host: LayerHost;
  /** Set while the layer is subscribed to the executor's event stream. */
  private unsubscribeEvents: (() => void) | undefined;
  /**
   * Memoised unsubscribe outcome, so a failed start and a later stop report the
   * same failure without calling outside code twice.
   */
  private eventsReleased: { readonly failure: Error | undefined } | undefined;
  /** False from the first instant of shutdown; no event is accepted after it. */
  private eventsOpen = true;
  private status: ConnectionLayerStatus = 'idle';
  private executorStart: Promise<void> | undefined;
  private transportStart: Promise<void> | undefined;
  /** Retained after a bounded stop so a late listener is still released once. */
  private transportStop: Promise<void> | undefined;
  /** Memoised executor close, so a failed start and a later stop cannot double-close. */
  private executorClose: Promise<void> | undefined;
  /** Memoised shutdown, so every caller observes the same single run. */
  private closePromise: Promise<void> | undefined;

  constructor(options: ConnectionLayerOptions) {
    const maxConnections = options.maxConnections ?? DEFAULT_MAX_CONNECTIONS;
    assertPositiveInteger(maxConnections, 'maxConnections');
    const maxQueuedPerConnection =
      options.maxQueuedPerConnection ?? DEFAULT_MAX_QUEUED_PER_CONNECTION;
    assertPositiveInteger(maxQueuedPerConnection, 'maxQueuedPerConnection');
    const maxQueuedEvents =
      options.maxQueuedEvents ?? DEFAULT_MAX_QUEUED_EVENTS;
    assertPositiveInteger(maxQueuedEvents, 'maxQueuedEvents');
    const maxQueuedEventBytes =
      options.maxQueuedEventBytes ?? DEFAULT_MAX_QUEUED_EVENT_BYTES;
    assertPositiveInteger(maxQueuedEventBytes, 'maxQueuedEventBytes');
    const eventBacklogWarnBytes =
      options.eventBacklogWarnBytes ?? DEFAULT_EVENT_BACKLOG_WARN_BYTES;
    assertPositiveInteger(eventBacklogWarnBytes, 'eventBacklogWarnBytes');
    const shutdownTimeoutMs =
      options.shutdownTimeoutMs ?? DEFAULT_STOP_TIMEOUT_MS;
    assertTimerDelay(shutdownTimeoutMs, 'shutdownTimeoutMs');
    const sendTimeoutMs = resolveSendTimeoutMs(options);
    this.transport = options.transport;
    this.executor = options.executor;
    this.codec = options.codec ?? new JsonCodec();
    this.logger = safeLogger(
      options.logger ??
        createJsonLogger({ bindings: { component: 'connection-layer' } }),
    );
    this.createRequestId = options.createRequestId ?? randomUUID;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    this.sendTimeoutMs = sendTimeoutMs;
    this.backlog = new EventBacklog({
      logger: this.logger,
      warnBytes: eventBacklogWarnBytes,
      liveConnections: () => this.connections.size,
    });
    this.router = new SessionRouter({ logger: this.logger });
    this.dropLog = new EventDropLog({ logger: this.logger });
    const host: LayerHost = {
      codec: this.codec,
      logger: this.logger,
      connections: this.connections,
      maxConnections,
      maxQueuedPerConnection,
      refusals: new WeakMap(),
      backlogCloses: new WeakMap(),
      maxQueuedEvents,
      maxQueuedEventBytes,
      backlog: this.backlog,
      dropLog: this.dropLog,
      createRequestId: this.createRequestId,
      router: this.router,
      executor: this.executor,
      enqueue: (state, work, queued) => state.writer.submit(work, queued),
      queueEvent: (state, write) => state.writer.enqueue(write),
      closeForBacklog: (state, overflow) =>
        closeForBacklog(host, state, overflow),
      acceptingEvents: () => this.eventsOpen,
      sessionQueues: this.sessionQueues,
      sendTimeoutMs: this.sendTimeoutMs,
    };
    this.host = host;
  }

  async start(): Promise<void> {
    if (this.status !== 'idle') {
      throw new Error(`connection layer cannot start while ${this.status}`);
    }
    this.status = 'starting';
    this.executorStart = Promise.resolve().then(() => this.executor.start());
    // Readiness must precede listener startup.
    try {
      // Subscribed before the transport accepts input, so no request can
      // commit an event that arrives before the sink exists. Best-effort:
      // delivery failures are the delivery module's to log.
      this.unsubscribeEvents = this.executor.onEvent((event) => {
        // Delivery already contains its own failures; this keeps an unexpected
        // rejection out of the process's unhandled-rejection path.
        void deliverServerEvent(this.host, event).catch(() => undefined);
      });
      await this.executorStart;
      if (this.status !== 'starting') {
        throw new Error('connection layer startup interrupted by shutdown');
      }
      this.transportStart = Promise.resolve().then(() =>
        this.transport.start(this),
      );
      await this.transportStart;
    } catch (error) {
      this.releaseEvents();
      if (this.status === 'starting') {
        this.status = 'stopped';
      }
      const executorBudgetMs = this.executorCloseBudgetMs();
      const closed = await settleWithin(this.closeExecutor(), executorBudgetMs);
      if (closed.status === 'timeout') {
        this.logger.error(
          { timeoutMs: executorBudgetMs },
          'executor close did not settle before the shutdown timeout',
        );
      } else if (closed.status === 'rejected') {
        this.logger.error(
          { reason: messageOf(closed.error) },
          'executor close failed',
        );
      }
      await this.cleanupTransportAfterStartFailure();
      throw error;
    }
    if (this.status !== 'starting') {
      await this.cleanupTransportAfterStartFailure();
      throw new Error('connection layer startup interrupted by shutdown');
    }
    this.status = 'started';
  }

  /**
   * Detaches the event sink once. The unsubscribe is outside code, and a throw
   * from it must not cost the executor close and transport stop that follow,
   * so the failure is logged and returned instead of thrown.
   */
  private releaseEvents(): Error | undefined {
    if (this.eventsReleased === undefined) {
      const unsubscribe = this.unsubscribeEvents;
      this.unsubscribeEvents = undefined;
      let failure: Error | undefined;
      try {
        unsubscribe?.();
      } catch (error) {
        failure = toError(error);
        this.logger.error(
          { reason: messageOf(error) },
          'event unsubscribe failed',
        );
      }
      this.eventsReleased = { failure };
    }
    return this.eventsReleased.failure;
  }

  /** One close per executor, whether it comes from a failed start or `stop()`. */
  private closeExecutor(): Promise<void> {
    // Closing before an asynchronous start settles can leak resources that the
    // late start creates after close. Retain the continuation after stop times out.
    this.executorClose ??= (this.executorStart ?? Promise.resolve())
      .catch(() => undefined)
      .then(() => this.executor.close());
    return this.executorClose;
  }

  private executorCloseBudgetMs(): number {
    // The executor must retain its own exit-confirmation budget in either close
    // path. Derived sums are capped so Bun cannot turn an overflow into 1ms.
    return this.executor.closeBudgetMs === undefined
      ? this.shutdownTimeoutMs
      : clampTimerDelay(
          Math.max(
            this.shutdownTimeoutMs,
            this.executor.closeBudgetMs + EXECUTOR_CLOSE_SLACK_MS,
          ),
        );
  }

  /**
   * Memoised transport stop, whether the start succeeded or failed.
   * A start that rejected after registering listeners still holds resources,
   * and `stop` is the only thing that releases them, so the failure branch
   * calls it too. One memoised promise means the failed-start cleanup and a
   * later `stop()` release the transport exactly once.
   */
  private stopTransport(): Promise<void> {
    this.transportStop ??=
      this.transportStart === undefined
        ? Promise.resolve()
        : this.transportStart.then(
            () => this.transport.stop(),
            () => this.transport.stop(),
          );
    return this.transportStop;
  }

  private async cleanupTransportAfterStartFailure(): Promise<void> {
    // A rejected or interrupted start may still own a listener. Keep its
    // memoised stop alive after this wait times out, without masking startup.
    const stopped = await settleWithin(
      this.stopTransport(),
      this.shutdownTimeoutMs,
    );
    if (stopped.status === 'timeout') {
      this.logger.error(
        { timeoutMs: this.shutdownTimeoutMs },
        'transport stop did not settle before the shutdown timeout',
      );
    } else if (stopped.status === 'rejected') {
      this.logger.error(
        { reason: messageOf(stopped.error) },
        'transport stop failed',
      );
    }
  }

  onConnect(connection: TransportConnection): Promise<void> {
    return admitConnection(this.host, this.status, connection);
  }

  onMessage(
    connection: TransportConnection,
    payload: string | Uint8Array,
  ): Promise<void> {
    return receiveMessage(this.host, this.status, connection, payload);
  }

  onDisconnect(connection: TransportConnection): Promise<void> {
    return disconnectConnection(this.host, connection, {
      releaseRoute: (connectionId) => this.router.release(connectionId),
      cancel: (requestId, connectionId) =>
        cancelQuietly(this.host, requestId, connectionId),
    });
  }

  stop(): Promise<void> {
    // Idempotent through the promise, not the status. `start()` can fail after
    // the executor started, and `transport.stop()` can fail after the status
    // already advanced; both paths must still release the executor, because a
    // SQLite handle is a real resource rather than a state-machine artefact.
    this.closePromise ??= this.doStop();
    return this.closePromise;
  }

  private async doStop(): Promise<void> {
    // Stop accepting input. Synchronous so a message that
    // arrives while the drain is running is refused rather than queued.
    this.status = 'stopping';
    // Events are additional, not owed: once the layer stops, an
    // event that would be delivered mid-shutdown is dropped by the executor
    // instead of racing the transport close.
    this.eventsOpen = false;
    const unsubscribeFailure = this.releaseEvents();
    // Queued frames cannot be written any more, and shutdown does not wait for
    // the unreliable event path to drain. A frame already handed to
    // the transport is left to its own send bound.
    const discarded = this.discardEventBacklogs();
    if (discarded.count > 0) {
      this.logger.warn(
        {
          code: 'EVENT_BACKLOG_DISCARDED',
          reason: 'shutdown',
          count: discarded.count,
          connections: discarded.connections,
          frames: discarded.frames,
          bytes: discarded.bytes,
        },
        'server event backlog discarded at shutdown',
      );
    }
    const timeoutMs = this.shutdownTimeoutMs;
    // Waiting requests may fail during shutdown, never bypass their barrier.
    for (const state of this.connections.values()) {
      state.closed.abort();
    }

    // Drain what was already accepted. New input is refused,
    // so the accepted request work can only shrink. Bounded because a handler
    // that never returns would otherwise keep the process alive forever, which
    // is worse than the leak the wait is meant to avoid.
    const drained = await settleWithin(
      Promise.all(
        [...this.connections.values()].map(
          (state) => state.writer.requestsSettled,
        ),
      ),
      timeoutMs,
    );
    if (drained.status === 'timeout') {
      const unfinished = [...this.connections.entries()].filter(
        ([, state]) => state.inFlight.size > 0 || state.queued > 0,
      );
      this.logger.error(
        {
          connectionIds: unfinished.map(([id]) => id),
          count: unfinished.length,
          timeoutMs,
        },
        'in-flight requests did not settle before the shutdown timeout',
      );
    }
    // Requests still waiting for their turn cannot start within what is left of
    // the drain budget: a started event frame can occupy the writer for its own
    // send bound, which exceeds the shutdown budget. Dropping them
    // here, by name, replaces the silent drop that `connections.clear()` used to
    // cause when they woke up on a gone connection. Started work is untouched.
    this.discardQueuedRequests();
    this.connections.clear();
    // Routes outlive neither their connections nor the layer. Leaving
    // them behind would make a restarted layer route a reconnect to a
    // connection id that no longer exists. The Session event queues are cleared
    // with them: a delivery still parked on a dropped queue can never write,
    // and keeping the entry would retain one per Session addressed.
    this.router.clear();
    this.sessionQueues.clear();

    // Close the executor (and with it the Server and storage)
    // before the transport, so no write can land after the connection that
    // would report it is gone. Closing storage while a request still held a
    // transaction is why the drain above comes first.
    const executorBudgetMs = this.executorCloseBudgetMs();
    let executorFailure: Error | undefined;
    const closed = await settleWithin(this.closeExecutor(), executorBudgetMs);
    if (closed.status === 'timeout') {
      executorFailure = new Error(
        'executor close did not settle before the shutdown timeout',
      );
      this.logger.error(
        { timeoutMs: executorBudgetMs },
        'executor close did not settle before the shutdown timeout',
      );
    } else if (closed.status === 'rejected') {
      executorFailure = toError(closed.error);
      this.logger.error(
        { reason: messageOf(closed.error) },
        'executor close failed',
      );
    }

    let transportFailure: Error | undefined;
    // Best-effort transport close, propagated even when the
    // executor step already failed.
    const stopped = await settleWithin(this.stopTransport(), timeoutMs);
    this.status = 'stopped';
    // Last, so drops recorded while shutdown ran are in the final lines too.
    this.dropLog.close();
    if (stopped.status === 'timeout') {
      // An unconfirmed transport close is a failed close, not a
      // logged footnote. Reporting success would tell the caller the listener
      // was released when it may still be running.
      transportFailure = new Error(
        'transport stop did not settle before the shutdown timeout',
      );
      this.logger.error(
        { timeoutMs },
        'transport stop did not settle before the shutdown timeout',
      );
    } else if (stopped.status === 'rejected') {
      transportFailure = toError(stopped.error);
    }
    const failures = [
      unsubscribeFailure,
      executorFailure,
      transportFailure,
    ].filter((failure) => failure !== undefined);
    if (failures.length > 1) {
      throw new AggregateError(failures, 'connection layer failed to close');
    }
    if (failures.length === 1) {
      throw failures[0];
    }
  }

  /**
   * Drops every accepted request that never started, one warn line each.
   * Without this the request would wake up on a cleared table
   * and be reported as `TRANSPORT_CLOSED` — the wrong reason, since the client
   * is still connected and it was shutdown that ended it. Work that already
   * started keeps the existing drain and timeout path.
   */
  private discardQueuedRequests(): void {
    for (const [connectionId, state] of this.connections) {
      for (const identity of state.writer.discardQueuedRequests()) {
        this.logger.warn(
          {
            requestId: identity.requestId,
            method: identity.method,
            ...(identity.clientRequestId === undefined
              ? {}
              : { clientRequestId: identity.clientRequestId }),
            connectionId,
            code: 'REQUEST_DROPPED_AT_SHUTDOWN',
            reason:
              'the request did not start within the shutdown drain budget',
          },
          'request dropped at shutdown',
        );
      }
    }
  }

  /**
   * Drops every accepted event that has not started writing. Frames
   * already handed to the transport are left alone; their send bound ends them.
   * The totals describe what was discarded, so shutdown can report it once.
   */
  private discardEventBacklogs(): {
    count: number;
    connections: number;
    frames: number;
    bytes: number;
  } {
    let connections = 0;
    let frames = 0;
    let bytes = 0;
    for (const buffer of this.backlog.connectionBuffers) {
      const discarded = buffer.discardQueued();
      if (discarded.frames === 0) {
        continue;
      }
      connections += 1;
      frames += discarded.frames;
      bytes += discarded.bytes;
    }
    const sessions = discardSessionQueues(this.sessionQueues, this.backlog);
    frames += sessions.frames;
    bytes += sessions.bytes;
    // One event is one frame, so the count and the frame total coincide today;
    // both are reported because the log contract names both.
    return { count: frames, connections, frames, bytes };
  }

  /**
   * Synchronous snapshot for deployment probes. It has no side
   * effects: it reads the layer's status and admission count and asks the
   * executor once, turning a failing self-report into `unknown` rather than
   * letting it escape the probe.
   */
  health(): ConnectionHealth {
    return connectionHealthSnapshot(
      this.status,
      this.connections.size,
      readExecutorHealth(this.executor),
      this.backlog.snapshot(),
    );
  }
}

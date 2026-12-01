import { parseFrame } from 'mud-framework-test-support';

import { createJsonLogger } from '../logging/json-logger.ts';
import type { Logger, LogLevel } from '../logging/types.ts';
import { deliverServerEvent } from '../portal/connection-events.ts';
import { ConnectionLayer } from '../portal/connection-layer.ts';
import type { EventDeliveryHost } from '../portal/event-frame.ts';
import { DispatcherExecutor } from '../server/dispatcher-executor.ts';
import { Dispatcher } from '../server/dispatcher.ts';
import type { Codec } from '../shared/codec.ts';
import type { BufferedServerEvent, ServerEvent } from '../shared/events.ts';
import type { ExecutorRequest, SessionChange } from '../shared/executor.ts';
import { FakeTransport } from './fake-transport.ts';
import type { ControlledExecutor } from './layer-controlled.ts';
import { controlledExecutor } from './layer-controlled.ts';
import { MemoryStorageBackend } from './memory-backend.ts';

export function lastFrame(
  transport: FakeTransport,
  connectionId: string,
): Record<string, unknown> {
  const frame = transport.sentTo(connectionId).at(-1);
  if (frame === undefined) {
    throw new Error(`no frame was sent to "${connectionId}"`);
  }
  return parseFrame(frame);
}

export interface Harness {
  transport: FakeTransport;
  backend: MemoryStorageBackend;
  dispatcher: Dispatcher;
  layer: ConnectionLayer;
  /** Parsed log lines, in emission order. */
  logs: () => Record<string, unknown>[];
}

export async function harness(
  options: {
    timeoutMs?: number;
    codec?: Codec;
    /**
     * Replaces the collecting logger: `logs()` then stays empty and `level`
     * is ignored.
     */
    logger?: Logger;
    createRequestId?: () => string;
    /** Defaults to the logger's own default (`info`). */
    level?: LogLevel;
    maxQueuedPerConnection?: number;
    shutdownTimeoutMs?: number;
    maxConnections?: number;
    /** Access policy handed to the dispatcher. */
    authorize?: ConstructorParameters<typeof Dispatcher>[0]['authorize'];
  } = {},
): Promise<Harness> {
  const transport = new FakeTransport();
  const backend = new MemoryStorageBackend();
  const lines: string[] = [];
  const logger: Logger =
    options.logger ??
    createJsonLogger({
      level: options.level,
      sink: (line) => {
        lines.push(line);
      },
    });
  const dispatcher = new Dispatcher({
    backend,
    timeoutMs: options.timeoutMs ?? 1000,
    logger,
    createRequestId: options.createRequestId,
    authorize: options.authorize,
  });
  const layer = new ConnectionLayer({
    transport,
    executor: new DispatcherExecutor({ dispatcher }),
    codec: options.codec,
    logger,
    createRequestId: options.createRequestId,
    maxQueuedPerConnection: options.maxQueuedPerConnection,
    shutdownTimeoutMs: options.shutdownTimeoutMs,
    maxConnections: options.maxConnections,
  });
  await layer.start();
  return {
    transport,
    backend,
    dispatcher,
    layer,
    logs: () => lines.map(parseFrame),
  };
}

/**
 * Hands one emission to `deliverServerEvent` on the layer's own host, keeping
 * the id the test chose. The handoff is synchronous, like a request's, and
 * silent once shutdown has begun: no `EVENTS_DROPPED`, which only a request
 * that finishes during shutdown reports.
 */
export function deliverEvent(layer: ConnectionLayer, event: ServerEvent): void {
  // The host is private: delivery tests drive it without a request around it.
  const { host } = layer as unknown as { readonly host: EventDeliveryHost };
  void deliverServerEvent(host, event).catch(() => undefined);
}

export interface SessionHarness {
  transport: FakeTransport;
  layer: ConnectionLayer;
  controlled: ControlledExecutor;
  logs: () => Record<string, unknown>[];
  /** `deliverEvent` on this harness's layer. */
  deliver: (event: ServerEvent) => void;
}

/** A layer whose executor changes the Session for the methods the options name. */
export function sessionHarness(
  options: {
    maxConnections?: number;
    maxQueuedPerConnection?: number;
    maxQueuedEvents?: number;
    maxQueuedEventBytes?: number;
    eventBacklogWarnBytes?: number;
    createRequestId?: () => string;
    sessionOf?: (method: string) => string | undefined;
    changeOf?: (method: string) => SessionChange | undefined;
    eventsOf?: (
      request: ExecutorRequest,
    ) => readonly BufferedServerEvent[] | undefined;
    eventSendTimeoutMs?: number;
    shutdownTimeoutMs?: number;
    /** Declared as `Transport.sendTimeoutMs` on the harness transport. */
    transportSendTimeoutMs?: number;
    /** Overrides the layer's wire format, as `harness` already allows. */
    codec?: Codec;
  } = {},
): SessionHarness {
  const transport = new FakeTransport({
    sendTimeoutMs: options.transportSendTimeoutMs,
  });
  const lines: string[] = [];
  const logger = createJsonLogger({
    sink: (line) => {
      lines.push(line);
    },
  });
  const controlled = controlledExecutor({
    sessionOf:
      options.sessionOf ?? ((method) => (method === 'bind' ? 's1' : undefined)),
    changeOf: options.changeOf,
    eventsOf: options.eventsOf,
  });
  const layer = new ConnectionLayer({
    transport,
    executor: controlled.executor,
    codec: options.codec,
    logger,
    maxConnections: options.maxConnections,
    maxQueuedPerConnection: options.maxQueuedPerConnection,
    maxQueuedEvents: options.maxQueuedEvents,
    maxQueuedEventBytes: options.maxQueuedEventBytes,
    eventBacklogWarnBytes: options.eventBacklogWarnBytes,
    createRequestId: options.createRequestId,
    eventSendTimeoutMs: options.eventSendTimeoutMs,
    shutdownTimeoutMs: options.shutdownTimeoutMs,
  });
  return {
    transport,
    layer,
    controlled,
    logs: () => lines.map(parseFrame),
    deliver: (event) => {
      deliverEvent(layer, event);
    },
  };
}

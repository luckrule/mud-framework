import type { TransportCloseReason } from 'mud-framework-core';

/**
 * WebSocket codes selected by this transport for framework-requested closes.
 * Core supplies only the semantic reason; the protocol-specific code belongs
 * here so another transport can make a different choice.
 */
export const FRAMEWORK_CLOSE_CODES: Readonly<
  Record<TransportCloseReason, number>
> = {
  'connection-limit': 1013,
  'event-backlog': 1013,
  'refusal-backlog': 1013,
};

/** Kept separate so the send-capacity policy can change independently. */
export const SEND_BACKLOG_CLOSE_CODE = 1013;

/** A transport handler threw or rejected while serving a connection. */
export const HANDLER_FAILED_CLOSE_CODE = 1011;

/**
 * A late `open`/`message` event for an id no longer registered. Kept apart from
 * `HANDLER_FAILED_CLOSE_CODE` although both use 1011: no handler failed here,
 * and the two causes may be re-prioritised independently.
 */
export const UNKNOWN_CONNECTION_CLOSE_CODE = 1011;

/** The transport is stopping and closes its live connections. */
export const TRANSPORT_STOPPED_CLOSE_CODE = 1001;

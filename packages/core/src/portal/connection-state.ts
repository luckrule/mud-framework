import type {
  TransportCloseReason,
  TransportConnection,
} from '../transport/types.ts';
import type { ConnectionWriter } from './connection-writer.ts';

/**
 * Why work that never started was dropped after the layer closed a connection
 * for an overflowing event buffer. Shared by request admission
 * and event delivery so one phrase covers both, and an operator can tell "the
 * player left" from "we kicked the player" without reading the code path.
 */
export const BACKLOG_CLOSED_REASON =
  'the connection was closed after an event backlog overflow';

/** The same for a connection closed because its refusal writes overflowed. */
export const REFUSAL_BACKLOG_CLOSED_REASON =
  'the connection was closed after a refusal backlog overflow';

/** The closes this layer issues itself when a bounded backlog overflows. */
export type BacklogCloseReason = Extract<
  TransportCloseReason,
  'event-backlog' | 'refusal-backlog'
>;

/**
 * Refusal frames written to one connection outside its writer and not yet
 * settled. Kept per connection object rather than on `ConnectionState`:
 * shutdown refuses input on connections the table no longer holds.
 */
export interface RefusalWrites {
  inFlight: number;
}

export interface ConnectionState {
  readonly connection: TransportConnection;
  /**
   * The connection's single writer: request work runs first, one
   * queued event follows each completed request, and events fill the idle
   * moments between requests. Ordering state is per connection.
   */
  readonly writer: ConnectionWriter;
  /**
   * Requests accepted on this connection that are waiting for their turn,
   * excluding the one executing. The cap is about this backlog: a
   * client that keeps writing while the handler lags is the case it exists for.
   *
   * Written only through `acquireSeat`, so a seat cannot be released twice.
   */
  queued: number;
  /**
   * Requests accepted on this connection that have not settled yet. A
   * disconnect cancels exactly these, so no work outlives the only client that
   * could read its result — unless the layer closed it for a backlog, in which
   * case executing requests are kept so their outcome still settles.
   */
  readonly inFlight: Set<string>;
  /**
   * Aborts only waiting work; an unfinished Session barrier survives it.
   *
   * Aborted by `onDisconnect` and by the backlog closes. A backlog close aborts
   * it at the decision, before asking the transport to close: the report may
   * arrive inside `close()` or later, and until it does a queued request would
   * still start.
   */
  readonly closed: AbortController;
  /**
   * Set when this layer closed the connection itself because a bounded backlog
   * overflowed: an event buffer or the refusal writes. The transport's
   * `onDisconnect` still removes the route, but it must not cancel requests
   * already executing: the contract keeps them running so their outcome is
   * settled rather than turned into a cancellation nobody asked for. Their
   * result simply fails to write.
   *
   * It is also the fence for work that never started: a request and a queued
   * event frame both check it, and the close sets it synchronously, so nothing
   * new begins on a connection this layer has decided to close.
   */
  backlogClosed: BacklogCloseReason | undefined;
}

export const BACKLOG_CLOSED_REASONS: Readonly<
  Record<BacklogCloseReason, string>
> = {
  'event-backlog': BACKLOG_CLOSED_REASON,
  'refusal-backlog': REFUSAL_BACKLOG_CLOSED_REASON,
};

/** Why fenced work was dropped, when this layer closed the connection itself. */
export function backlogClosedReason(
  state: ConnectionState,
): string | undefined {
  return state.backlogClosed === undefined
    ? undefined
    : BACKLOG_CLOSED_REASONS[state.backlogClosed];
}

/**
 * One request's claim on a connection's bounded backlog.
 *
 * A seat is acquired when the frame is admitted and released on exactly one of
 * three paths: the work starts, the wait is abandoned (Session barrier or
 * closed connection), or shutdown drops the seat before the work ever runs. The
 * three are mutually exclusive today, but the release is idempotent so a future
 * path cannot decrement the count twice and silently widen the bound.
 */
export interface RequestSeat {
  release(): void;
}

export function acquireSeat(state: ConnectionState): RequestSeat {
  state.queued += 1;
  let released = false;
  return {
    release(): void {
      if (released) {
        return;
      }
      released = true;
      state.queued -= 1;
    },
  };
}

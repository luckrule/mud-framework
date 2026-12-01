import { createJsonLogger } from '../logging/json-logger.ts';
import { safeLogger } from '../logging/safe-logger.ts';
import type { Logger } from '../logging/types.ts';
import { messageOf } from '../shared/validation.ts';
import type { IpcMessage } from './protocol.ts';

/**
 * Transport-agnostic view of the Portal <-> Server link.
 *
 * Deliberately free of `Bun.*` types: the real implementation wraps
 * `Bun.spawn({ ipc })` and the in-memory pair below serves tests, and callers
 * must be able to swap one for the other. Inbound payloads are `unknown`
 * because the peer can send anything (corrupt or out-of-protocol data);
 * consumers narrow them with `parseIpcMessage` (protocol.ts) and must not
 * assume a shape.
 */
export interface IpcChannel {
  /**
   * Sends one message. Throws `IpcChannelClosedError` when either side is
   * closed: a dropped message would leave the sender waiting for a result that
   * can never arrive, so the failure has to be observable.
   */
  send(message: IpcMessage): void;
  /**
   * Registers the inbound handler, replacing any previous one. Messages are
   * delivered one at a time, in arrival order and at most once each: one that
   * arrives before registration, or while another is being handled, waits its
   * turn. A handler that throws has consumed that message and invalidates the
   * channel generation; the remaining queue is discarded and never resumed.
   * Nothing is delivered once the channel is closed.
   */
  onMessage(handler: (message: unknown) => void): void;
  /**
   * Registers the close handler. Fires at most once. If the channel is already
   * closed, the handler is invoked immediately with the recorded reason, so a
   * close that beats subscription is never lost.
   */
  onClose(handler: (reason: string) => void): void;
  /**
   * Closes this channel and notifies the peer. Idempotent: closing an already
   * closed channel does nothing. The local side does not receive its own
   * `onClose`; it already knows.
   */
  close(reason?: string): void;
}

export class IpcChannelClosedError extends Error {
  constructor(reason: string) {
    super(`ipc channel is closed: ${reason}`);
    this.name = 'IpcChannelClosedError';
  }
}

/**
 * The inbound side every `IpcChannel` delegates to, so that implementations
 * cannot drift apart on the delivery order `onMessage` promises.
 */
export interface Inbox {
  /** Queues `message` behind those still waiting, then delivers in order. */
  push(message: unknown): void;
  /** Replaces the handler, then delivers what is waiting. */
  setHandler(handler: (message: unknown) => void): void;
  /** Drops what is waiting and ignores later pushes. */
  close(): void;
}

export function createInbox(): Inbox {
  const waiting: unknown[] = [];
  let handler: ((message: unknown) => void) | undefined;
  let closed = false;
  let delivering = false;

  function deliver(): void {
    // A push or registration from inside a handler leaves the delivery to the
    // loop already running, which keeps arrival order and reads the newest
    // handler for each message.
    if (delivering || handler === undefined) {
      return;
    }
    delivering = true;
    try {
      while (waiting.length > 0) {
        handler(waiting.shift());
      }
    } finally {
      delivering = false;
    }
  }

  return {
    push(message: unknown): void {
      if (closed) {
        return;
      }
      waiting.push(message);
      deliver();
    },
    setHandler(next: (message: unknown) => void): void {
      handler = next;
      deliver();
    },
    close(): void {
      closed = true;
      waiting.length = 0;
    },
  };
}

export type InMemoryChannelPair = readonly [IpcChannel, IpcChannel];

interface Endpoint {
  readonly inbox: Inbox;
  onClose: ((reason: string) => void) | undefined;
  /** Set once the pair closed; the reason reported to this endpoint. */
  closedReason: string | undefined;
  /** True when this endpoint itself called `close`. */
  closedLocally: boolean;
  /** Guards the at-most-once contract of `onClose`. */
  notified: boolean;
}

export const DEFAULT_CLOSE_REASON = 'closed by local side';

/**
 * Portal then Server channels for unit tests, with no process or serialization.
 *
 * Delivery is synchronous, so a test never has to poll for a message, whereas
 * `Bun.spawn` IPC delivers on the event loop; tests should therefore not depend
 * on ordering relative to unrelated async work. A handler that throws consumes
 * its message and closes the generation; queued messages are discarded, and
 * later arrivals are ignored rather than resumed. A message sent to this end
 * from inside a handler is delivered once that handler returns, to keep arrival
 * order; if it throws, the same close-and-discard rule applies.
 *
 * Close is a property of the pair, not of one endpoint: there is no half-open
 * state, because a dead Server process takes the link with it. The closing side
 * is not notified; the peer is, exactly once.
 */
export function createInMemoryChannelPair(
  options: { logger?: Logger } = {},
): InMemoryChannelPair {
  const logger = safeLogger(options.logger ?? createJsonLogger());
  const states: [Endpoint, Endpoint] = [newEndpoint(), newEndpoint()];

  function notifyClose(target: Endpoint): void {
    const reason = target.closedReason;
    if (reason === undefined || target.notified || target.closedLocally) {
      return;
    }
    const handler = target.onClose;
    if (handler === undefined) {
      // Leave `notified` false: a close that beats subscription must still
      // reach the handler registered later (see `onClose` in the interface).
      return;
    }
    target.notified = true;
    handler(reason);
  }

  function closeFrom(
    index: 0 | 1,
    reason: string | undefined,
    failed = false,
  ): void {
    const self = states[index];
    const peer = states[1 - index];
    if (self.closedReason !== undefined) {
      return;
    }
    const resolved = reason ?? DEFAULT_CLOSE_REASON;
    self.closedReason = resolved;
    self.closedLocally = !failed;
    self.inbox.close();
    peer.closedReason = resolved;
    peer.inbox.close();
    notifyClose(peer);
    if (failed) {
      notifyClose(self);
    }
  }

  function createChannel(index: 0 | 1): IpcChannel {
    const self = states[index];
    const peer = states[1 - index];
    return {
      send(message: IpcMessage): void {
        if (self.closedReason !== undefined) {
          throw new IpcChannelClosedError(self.closedReason);
        }
        if (peer.closedReason !== undefined) {
          throw new IpcChannelClosedError(peer.closedReason);
        }
        peer.inbox.push(message);
      },
      onMessage(handler: (message: unknown) => void): void {
        self.inbox.setHandler((message) => {
          try {
            handler(message);
          } catch (error) {
            logger.error(
              {
                code: 'IPC_HANDLER_FAILED',
                side: index === 0 ? 'portal' : 'server',
                reason: messageOf(error),
              },
              'ipc message handler failed; server generation stopping',
            );
            closeFrom(index, 'message handler failed', true);
          }
        });
      },
      onClose(handler: (reason: string) => void): void {
        self.onClose = handler;
        notifyClose(self);
      },
      close(reason?: string): void {
        closeFrom(index, reason);
      },
    };
  }

  return [createChannel(0), createChannel(1)];
}

function newEndpoint(): Endpoint {
  return {
    inbox: createInbox(),
    onClose: undefined,
    closedReason: undefined,
    closedLocally: false,
    notified: false,
  };
}

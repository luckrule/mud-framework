import type { ExecutorOutcome, ExecutorRequest } from '../shared/executor.ts';
import type { StorageCapabilities } from '../storage/types.ts';
import type {
  PreparedMessage,
  ReadyMessage,
  RequestMessage,
} from './protocol.ts';

/**
 * Builds the wire message for a request delivery or replay.
 *
 * `remainingMs` is passed in rather than read from the Portal's bookkeeping:
 * the Portal's deadline is authoritative, so the Server is given the time
 * actually left, not the original budget. The caller computes it,
 * which keeps this free of `PendingRequest`'s shape.
 */
export function requestMessage(
  request: ExecutorRequest,
  remainingMs: number,
  replayCount: number,
): RequestMessage {
  return {
    // The identity fields are the request's own and mean the same on the wire,
    // so they are carried over rather than copied one by one.
    ...request,
    type: 'request',
    // Positive fractional budgets must not grow. Only an exhausted budget needs
    // a positive fallback; the delivery ledger never sends expired work.
    timeoutMs: remainingMs <= 0 ? 1 : remainingMs,
    replayCount,
  };
}

export function failure(code: string, message: string): ExecutorOutcome {
  return { ok: false, error: { code, message } };
}

/**
 * Builds the handshake answer that starts the two-phase activation.
 */
export function preparedMessage(pid: number): PreparedMessage {
  return { type: 'prepared', pid };
}

/** Builds the readiness barrier. */
export function readyMessage(
  pid: number,
  capabilities: StorageCapabilities,
): ReadyMessage {
  return { type: 'ready', pid, capabilities };
}

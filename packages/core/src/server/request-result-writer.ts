import type { IpcMessage, RequestMessage } from '../ipc/protocol.ts';
import type { LogFields, Logger } from '../logging/types.ts';
import type { ExecutorOutcome } from '../shared/executor.ts';
import { failureLogLevel } from '../shared/wire-codes.ts';

/**
 * The write half of the runner's dependencies. Result writing needs only the
 * logger and the send function: the in-flight bookkeeping stays in the runner.
 */
export interface ResultWriterDeps {
  readonly logger: Logger;
  readonly send: (message: IpcMessage, what: string) => boolean;
}

/**
 * A success carries its events inside the result, so a Portal that discards
 * the result discards them with it. One send covers the result and every
 * event; if it fails, the bare result is sent once more: an event payload that
 * cannot be serialized must cost the events, not the answer to a request that
 * already committed.
 */
export function report(
  deps: ResultWriterDeps,
  message: RequestMessage,
  baseFields: LogFields,
  outcome: ExecutorOutcome,
  durationMs: number,
): void {
  if (outcome.ok) {
    const fields: LogFields = { ...baseFields, durationMs };
    const change = outcome.sessionChange;
    if (change !== undefined) {
      // `sessionId` already names the entry Session; the routing change is a
      // separate field so the two cannot be confused.
      fields.sessionChange = change;
    }
    deps.logger.debug(fields, 'request completed');
    // The outcome already has the shape of the message's payload half, so it
    // is spread rather than copied field by field. An unchanged success
    // carries `sessionChange: undefined` as an own property, which every
    // channel either drops (JSON) or keeps with the same meaning as absence.
    const { events, ...bare } = outcome;
    const envelope = resultEnvelope(message);
    if (events === undefined || events.length === 0) {
      deps.send({ ...envelope, ...bare }, 'result');
      return;
    }
    if (deps.send({ ...envelope, ...bare, events }, 'result with events')) {
      return;
    }
    deps.logger.warn(
      {
        ...baseFields,
        code: 'EVENTS_DROPPED',
        count: events.length,
        reason: 'result-send-failed',
      },
      'the result with its events could not be sent; sending the result without them',
    );
    deps.send({ ...envelope, ...bare }, 'result');
    return;
  }
  deps.logger[failureLogLevel(outcome.error)](
    {
      ...baseFields,
      code: outcome.error.code,
      reason: outcome.error.message,
      durationMs,
    },
    'request failed',
  );
  deps.send({ ...resultEnvelope(message), ...outcome }, 'result');
}

/**
 * The correlation half of every result sent for `message`: its request id plus
 * the Session it entered with, echoed so the Portal can name the Session of a
 * result that arrives after its pending entry is gone. The echo is not an
 * outcome field; a Session change declared by the handler stays in
 * `outcome.sessionChange`.
 */
export function resultEnvelope(message: RequestMessage): {
  type: 'result';
  requestId: string;
  requestSessionId?: string;
} {
  if (message.sessionId === undefined) {
    return { type: 'result', requestId: message.requestId };
  }
  return {
    type: 'result',
    requestId: message.requestId,
    requestSessionId: message.sessionId,
  };
}

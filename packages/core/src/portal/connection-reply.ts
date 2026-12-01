import type { Logger } from '../logging/types.ts';
import type { ResponseEnvelope } from '../shared/codec.ts';
import { settleWithin, type WriteBound } from '../shared/timeout.ts';
import { messageOf } from '../shared/validation.ts';
import {
  INTERNAL_ERROR,
  INVALID_ENVELOPE,
  TRANSPORT_SEND_FAILED,
} from '../shared/wire-codes.ts';
import type { TransportConnection } from '../transport/types.ts';
import type { LayerHost } from './connection-host.ts';

/**
 * The wire format, the sink for failures that must not reach the transport, and
 * the write bound shared with event delivery.
 */
export type ReplyHost = Pick<LayerHost, 'codec' | 'logger' | 'sendTimeoutMs'>;

/** Length only: the raw frame may hold client data that must not be logged. */
export function rawLengthOf(payload: string | Uint8Array): number {
  return typeof payload === 'string' ? payload.length : payload.byteLength;
}

/**
 * Sends one frame. A result JSON cannot represent (cycle, BigInt) must still
 * produce an answer rather than a stuck request; a write to a closed socket must
 * be recorded instead of thrown, because the transport has no caller to hand it
 * to and no way to answer a request nobody can read.
 *
 * The write is bounded by `host.sendTimeoutMs`, the same bound event delivery
 * uses. Without it a frame the client never reads would hold the
 * connection's single writer forever, and because the reply is part of the
 * request work, the Session's terminal barrier with it — other connections
 * waiting on that Session would never continue. A timeout is recorded and the
 * caller carries on: an unwritable frame gets no response, and
 * the request's success stays unchanged, so a failure here must not
 * become an error the request does not have.
 *
 * `bound` is the connection writer's shared write bound, passed by callers
 * inside the writer's drain turn — at most one bounded write runs there at a
 * time, which is what sharing one lazy timer requires. Refusal frames (queue
 * full, shutdown) run outside that turn and pass none, falling back to a
 * standalone race. Both shapes use the same bound value, so the verdict is
 * the same either way.
 *
 * Failures are warn, not error, for that same reason: an unwritable frame is a
 * degraded channel, not a failed request, and error is reserved for
 * request failures. `stage: 'encode'` covers both the frame and the fallback
 * that replaces an unencodable result; only `connection.send` failing is
 * `stage: 'send'`. `connectionId` names the connection whose write was lost — a
 * refusal answered here never went through the request scheduler, so no other
 * line carries it.
 */
export async function reply(
  host: ReplyHost,
  connection: TransportConnection,
  response: ResponseEnvelope,
  logger: Logger = host.logger,
  bound?: WriteBound,
): Promise<void> {
  const { frame } = encodeReply(host, connection, response, logger);
  if (frame !== undefined) {
    await sendReply(host, connection, frame, logger, bound);
  }
}

/**
 * `replaced` marks a response that could not be encoded: `frame` is then the
 * INTERNAL_ERROR fallback, or undefined when that could not be encoded either
 * and nothing can be written.
 */
export interface ReplyFrame {
  readonly frame: string | Uint8Array | undefined;
  readonly replaced: boolean;
}

/**
 * The encode half of `reply`, for a caller whose next step depends on whether
 * the response it asked for is the one that will be written.
 */
export function encodeReply(
  host: ReplyHost,
  connection: TransportConnection,
  response: ResponseEnvelope,
  logger: Logger = host.logger,
): ReplyFrame {
  try {
    return { frame: host.codec.encode(response), replaced: false };
  } catch (error) {
    logger.error(
      {
        connectionId: connection.id,
        code: INTERNAL_ERROR,
        stage: 'encode',
        reason: messageOf(error),
      },
      'response could not be encoded',
    );
  }
  try {
    const frame = host.codec.encode({
      id: response.id,
      ok: false,
      error: {
        code: INTERNAL_ERROR,
        message: 'result could not be encoded',
      },
    });
    return { frame, replaced: true };
  } catch (fallbackError) {
    // The fallback failed at the same stage as the frame it replaces;
    // reporting it as a send failure would name the wrong stage.
    logger.warn(
      {
        connectionId: connection.id,
        code: TRANSPORT_SEND_FAILED,
        stage: 'encode',
        reason: messageOf(fallbackError),
      },
      'response could not be sent',
    );
    return { frame: undefined, replaced: true };
  }
}

/** The send half of `reply`. */
export async function sendReply(
  host: ReplyHost,
  connection: TransportConnection,
  frame: string | Uint8Array,
  logger: Logger = host.logger,
  bound?: WriteBound,
): Promise<void> {
  try {
    // Both wait shapes consume a rejection, so a late failure cannot escape as
    // an unhandled rejection; a synchronous throw still reaches the catch below.
    const pending = connection.send(frame);
    const written =
      bound === undefined
        ? await settleWithin(pending, host.sendTimeoutMs)
        : await bound.wait(pending, host.sendTimeoutMs);
    if (written.status === 'timeout') {
      logger.warn(
        {
          connectionId: connection.id,
          code: TRANSPORT_SEND_FAILED,
          stage: 'send',
          reason: `the transport did not settle the write within ${host.sendTimeoutMs}ms`,
        },
        'response could not be sent',
      );
    } else if (written.status === 'rejected') {
      logger.warn(
        {
          connectionId: connection.id,
          code: TRANSPORT_SEND_FAILED,
          stage: 'send',
          reason: messageOf(written.error),
        },
        'response could not be sent',
      );
    }
  } catch (error) {
    logger.warn(
      {
        connectionId: connection.id,
        code: TRANSPORT_SEND_FAILED,
        stage: 'send',
        reason: messageOf(error),
      },
      'response could not be sent',
    );
  }
}

/**
 * Answers an unreadable frame with `INVALID_ENVELOPE`. warn, not error: one bad
 * frame is a rejected input, not a failed request. The id is
 * unreadable, so the reply cannot be correlated; an empty id still beats closing
 * a connection that may otherwise be healthy, without silently dropping input.
 */
export async function rejectEnvelope(
  host: ReplyHost,
  connection: TransportConnection,
  rawLength: number,
  reason: string,
): Promise<void> {
  host.logger.warn(
    {
      connectionId: connection.id,
      code: INVALID_ENVELOPE,
      rawLength,
      reason,
    },
    'envelope rejected',
  );
  await reply(host, connection, {
    id: '',
    ok: false,
    error: { code: INVALID_ENVELOPE, message: reason },
  });
}

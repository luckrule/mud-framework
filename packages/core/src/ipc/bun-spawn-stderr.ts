import type { FileSink } from 'bun';

import { messageOf } from '../shared/validation.ts';
import type { StderrMirrorStatus } from './spawn-port.ts';

/** Caps one retained line, in code points, so the tail stays bounded. */
export const STDERR_LINE_LIMIT = 2000;

type ServerStdio =
  | ['ignore', 'inherit', 'inherit']
  | ['ignore', 'inherit', 'pipe'];

interface StderrCapture {
  readonly stdio: ServerStdio;
  /** Undefined when capture is off. */
  readonly tail: TailLines | undefined;
}

/**
 * Resolves the capture option to the stdio tuple and the tail it fills.
 * A bad count throws instead of silently disabling the diagnostic: a caller who
 * asked for a tail must not get a run that looks configured but reports none.
 */
export function stderrCapture(limit: number | undefined): StderrCapture {
  if (limit === undefined) {
    return { stdio: ['ignore', 'inherit', 'inherit'], tail: undefined };
  }
  if (!Number.isInteger(limit) || limit <= 0) {
    throw new TypeError(
      `stderrTailLines must be a positive integer, got ${String(limit)}`,
    );
  }
  return { stdio: ['ignore', 'inherit', 'pipe'], tail: new TailLines(limit) };
}

/** Where the pump forwards the child's stderr, byte for byte. */
export interface StderrMirror {
  write(chunk: Uint8Array): void;
  /** Stops accepting chunks and flushes what is buffered. */
  close(): void;
  /** A frozen snapshot of mirror health and chunks not forwarded. */
  status(): StderrMirrorStatus;
}

export type StderrMirrorSink = Pick<FileSink, 'write' | 'flush' | 'end'>;

/**
 * Forwards one write and flush at a time; newer chunks are counted and dropped
 * while that operation is pending, so backpressure never reaches the tail pump.
 */
export function createStderrMirror(
  createSink: () => StderrMirrorSink,
): StderrMirror {
  let sink: StderrMirrorSink | undefined;
  let pending: Promise<void> | undefined;
  let state: StderrMirrorStatus['state'] = 'active';
  let failure: string | undefined;
  let droppedChunks = 0;
  let droppedBytes = 0;
  let closeRequested = false;

  const fail = (error: unknown): void => {
    if (state === 'failed' || state === 'closed') {
      return;
    }
    failure = messageOf(error);
    state = 'failed';
  };

  const finishClose = (): void => {
    if (!closeRequested || pending !== undefined) {
      return;
    }
    const closing = sink;
    sink = undefined;
    if (closing === undefined) {
      if (state === 'closing') {
        state = 'closed';
      }
      return;
    }
    try {
      // Despite its docs, `end()` leaves fd 2 open for the Portal's own
      // writes; bun-spawn.stderr.test.ts pins this.
      void Promise.resolve(closing.end()).then(() => {
        if (state === 'closing') {
          state = 'closed';
        }
        return undefined;
      }, fail);
    } catch (error) {
      fail(error);
    }
  };

  return {
    write(chunk) {
      if (state !== 'active' || pending !== undefined) {
        droppedChunks += 1;
        droppedBytes += chunk.byteLength;
        return;
      }
      try {
        sink ??= createSink();
        const target = sink;
        const writing = (async (): Promise<void> => {
          await target.write(chunk);
          await target.flush();
        })();
        pending = writing.catch(fail).finally(() => {
          pending = undefined;
          finishClose();
        });
      } catch (error) {
        fail(error);
      }
    },
    close() {
      if (state === 'active') {
        state = 'closing';
      }
      closeRequested = true;
      finishClose();
    },
    status() {
      return Object.freeze({
        state,
        droppedChunks,
        droppedBytes,
        ...(failure === undefined ? {} : { failure }),
      });
    },
  };
}

/**
 * The Portal's fd 2, written through a sink of its own. `process.stderr`
 * reports a failed write as an 'error' event on a stream the whole process
 * shares: unhandled, it ends the Portal with code 1, and a listener there would
 * also swallow the application's own stderr failures. This sink's failures,
 * thrown or rejected once its buffer drains, reach only the mirror, which then
 * stops: forwarding is best-effort, like the inherited stderr it stands in for.
 * A sink rather than `fs.write(2)`: once `process.stderr` is used, Bun leaves a
 * piped fd 2 non-blocking, and a plain write to a full pipe fails with EAGAIN.
 */
export function portalStderrMirror(): StderrMirror {
  return createStderrMirror(() => Bun.stderr.writer());
}

/**
 * Keeps the last `limit` lines while mirroring every chunk, and resolves once
 * the pipe has ended: at EOF, on a read error, or once `signal` released it.
 *
 * Mirroring rather than logging keeps the operator's view identical to the
 * default `inherit`: the same fd 2, no structured-log flood from a chatty child,
 * and a custom logger sink is not silently bypassed.
 *
 * Bun reports the exit independently of the pipe, so a consumer can observe
 * the exit before the last lines have been read; the returned promise lets
 * `recordExit` wait for them within a bound instead of reporting an empty tail.
 * A descendant that inherited the pipe can hold it open for as long as it
 * lives, so aborting `signal` ends the tail where it stands and cancels the
 * read; the promise then resolves once the cancel has settled. Bun closes the
 * Portal's end of the pipe on a worker thread, which can finish later still.
 */
export function pumpStderr(
  stream: ReadableStream<Uint8Array>,
  capture: StderrCapture,
  options: { readonly mirror: StderrMirror; readonly signal?: AbortSignal },
): Promise<void> {
  const tail = capture.tail;
  if (tail === undefined) {
    return Promise.resolve();
  }
  const { mirror, signal } = options;
  // The stream's own iterator cannot be cancelled while a read is pending, and
  // a held pipe keeps one pending: `release` cancels this reader instead.
  const reader = stream.getReader();
  const chunks: AsyncIterable<Uint8Array> = {
    [Symbol.asyncIterator]: () => ({
      next: async (): Promise<IteratorResult<Uint8Array, undefined>> => {
        const result = await reader.read();
        return result.done ? { done: true, value: undefined } : result;
      },
    }),
  };
  let open = true;
  let cancelled: Promise<void> | undefined;
  const end = (): void => {
    if (open) {
      open = false;
      tail.end();
      mirror.close();
    }
  };
  const release = (): void => {
    end();
    cancelled ??= reader.cancel().catch(() => undefined);
  };
  if (signal?.aborted === true) {
    release();
  }
  signal?.addEventListener('abort', release, { once: true });
  return (async () => {
    try {
      for await (const chunk of chunks) {
        if (!open) {
          break;
        }
        mirror.write(chunk);
        tail.push(chunk);
      }
    } catch {
      // A read failure only costs diagnostics; exit observation must not
      // depend on the pipe.
    } finally {
      signal?.removeEventListener('abort', release);
    }
    end();
    await cancelled;
  })();
}

/**
 * Assembles decoded stderr into the tail, one entry per line. An entry
 * keeps the first STDERR_LINE_LIMIT code points of its line and drops the rest:
 * a long line costs one entry instead of pushing earlier lines out, and the
 * line still being written is bounded like any other. Counting code points
 * rather than UTF-16 units keeps a surrogate pair whole.
 */
class TailLines {
  private readonly decoder = new TextDecoder();
  private readonly lines: string[] = [];
  private partial = '';
  private partialCodePoints = 0;

  constructor(private readonly limit: number) {}

  /** Frozen, so a tail already handed out cannot change as lines arrive. */
  snapshot(): readonly string[] {
    return Object.freeze([...this.lines]);
  }

  push(chunk: Uint8Array): void {
    this.append(this.decoder.decode(chunk, { stream: true }));
  }

  /** An unterminated last line, or a character cut short, still counts. */
  end(): void {
    this.append(this.decoder.decode());
    if (this.partial.length > 0) {
      this.finishLine();
      this.trim();
    }
  }

  private append(text: string): void {
    let start = 0;
    for (
      let newline = text.indexOf('\n');
      newline !== -1;
      newline = text.indexOf('\n', start)
    ) {
      this.take(text, start, newline);
      this.finishLine();
      start = newline + 1;
    }
    this.take(text, start, text.length);
    this.trim();
  }

  private take(text: string, start: number, end: number): void {
    let stop = start;
    while (stop < end && this.partialCodePoints < STDERR_LINE_LIMIT) {
      // An astral code point is two UTF-16 units; the decoder never splits one.
      stop += (text.codePointAt(stop) ?? 0) > 0xffff ? 2 : 1;
      this.partialCodePoints += 1;
    }
    this.partial += text.slice(start, stop);
  }

  private finishLine(): void {
    this.lines.push(this.partial);
    this.partial = '';
    this.partialCodePoints = 0;
  }

  private trim(): void {
    const overflow = this.lines.length - this.limit;
    if (overflow > 0) {
      this.lines.splice(0, overflow);
    }
  }
}

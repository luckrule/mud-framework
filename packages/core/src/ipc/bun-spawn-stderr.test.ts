import { describe, expect, test } from 'bun:test';

import { tick, withDeadline } from 'mud-framework-test-support';

import type { StderrMirrorStatus } from '../index.ts';
import {
  createStderrMirror,
  STDERR_LINE_LIMIT,
  pumpStderr,
  stderrCapture,
} from './bun-spawn-stderr.ts';
import type { StderrMirror, StderrMirrorSink } from './bun-spawn-stderr.ts';

const encoder = new TextEncoder();

/** The tail is under test, not the Portal's stderr. */
const SILENT: StderrMirror = {
  write: () => undefined,
  close: () => undefined,
  status: () => ({ state: 'active', droppedChunks: 0, droppedBytes: 0 }),
};

/**
 * A real pipe decides its own chunk boundaries, so these cases feed the pump a
 * stream whose boundaries are fixed: each entry is delivered as one chunk.
 */
function chunked(
  chunks: readonly (string | Uint8Array)[],
): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(
          typeof chunk === 'string' ? encoder.encode(chunk) : chunk,
        );
      }
      controller.close();
    },
  });
}

async function tailOf(
  chunks: readonly (string | Uint8Array)[],
  limit = 10,
): Promise<readonly string[] | undefined> {
  const capture = stderrCapture(limit);
  await pumpStderr(chunked(chunks), capture, { mirror: SILENT });
  return capture.tail?.snapshot();
}

describe('stderr tail line assembly', () => {
  test('joins a line that arrives split across chunks', async () => {
    expect(await tailOf(['stub: cannot ', 'open database\n'])).toEqual([
      'stub: cannot open database',
    ]);
  });

  test('keeps a last line that ends without a newline', async () => {
    expect(await tailOf(['first\nsec', 'ond'])).toEqual(['first', 'second']);
  });

  test('counts an unterminated last line against the limit', async () => {
    expect(await tailOf(['a\nb\nc'], 2)).toEqual(['b', 'c']);
  });

  test('decodes UTF-8 characters split across chunks', async () => {
    const line = encoder.encode('错误：数据库不可用\n');
    // Both boundaries fall inside a three-byte character.
    expect(
      await tailOf([
        line.subarray(0, 1),
        line.subarray(1, 5),
        line.subarray(5),
      ]),
    ).toEqual(['错误：数据库不可用']);

    // A child cut off mid-character still leaves a visible trace of it.
    const cut = encoder.encode('误').subarray(0, 2);
    expect(await tailOf(['ok\n', cut])).toEqual(['ok', '\uFFFD']);
  });

  test('caps one line at STDERR_LINE_LIMIT however it is chunked', async () => {
    // Only the three chunks together exceed the cap.
    const long = [
      'a'.repeat(STDERR_LINE_LIMIT - 1),
      'bb',
      'c'.repeat(STDERR_LINE_LIMIT),
    ];
    const capped = `${'a'.repeat(STDERR_LINE_LIMIT - 1)}b`;
    // The excess is dropped rather than split into extra entries, which would
    // push the lines before it out of the tail.
    expect(await tailOf([...long, '\nnext\n'])).toEqual([capped, 'next']);
    expect(await tailOf(long)).toEqual([capped]);
  });

  test('counts the cap in code points, so no surrogate pair is split', async () => {
    // The cap falls on the first emoji, which is two UTF-16 code units.
    const head = 'a'.repeat(STDERR_LINE_LIMIT - 1);
    const capped = `${head}😀`;
    expect(await tailOf([`${head}😀😀\n`])).toEqual([capped]);

    const emoji = encoder.encode('😀');
    expect(
      await tailOf([head, emoji.subarray(0, 2), emoji.subarray(2), '😀\n']),
    ).toEqual([capped]);
  });
});

describe('stderr pump mirror', () => {
  test('returns frozen status snapshots that do not change after later writes', async () => {
    const ending = Promise.withResolvers<void>();
    const sink: StderrMirrorSink = {
      write: () => 1,
      flush: () => 1,
      end: () => {
        ending.resolve();
        return 1;
      },
    };
    const mirror = createStderrMirror(() => sink);

    mirror.write(encoder.encode('first\\n'));
    const firstStatus: StderrMirrorStatus = mirror.status();
    expect(Object.isFrozen(firstStatus)).toBe(true);
    expect(Reflect.set(firstStatus, 'droppedChunks', 99)).toBe(false);

    mirror.write(encoder.encode('second\\n'));
    expect(firstStatus).toEqual({
      state: 'active',
      droppedChunks: 0,
      droppedBytes: 0,
    });
    expect(mirror.status()).toEqual({
      state: 'active',
      droppedChunks: 1,
      droppedBytes: encoder.encode('second\\n').byteLength,
    });

    mirror.close();
    await withDeadline(ending.promise, 1000, 'the mirror did not end');
    expect(mirror.status().state).toBe('closed');
  });

  test('exposes the first write failure and drops the pending chunk', async () => {
    const ending = Promise.withResolvers<void>();
    const sink: StderrMirrorSink = {
      write() {
        throw new Error('initial write failed');
      },
      flush: () => 1,
      end: () => {
        ending.resolve();
        return 1;
      },
    };
    const mirror = createStderrMirror(() => sink);
    const second = encoder.encode('second\\n');

    mirror.write(encoder.encode('first\\n'));
    mirror.write(second);
    mirror.close();
    await withDeadline(ending.promise, 1000, 'the failed mirror did not end');

    expect(mirror.status()).toEqual({
      state: 'failed',
      droppedChunks: 1,
      droppedBytes: second.byteLength,
      failure: 'initial write failed',
    });
  });

  test('exposes an end failure without changing its terminal state', async () => {
    const ending = Promise.withResolvers<number>();
    const endCalled = Promise.withResolvers<void>();
    const sink: StderrMirrorSink = {
      write: () => 1,
      flush: () => 1,
      end: () => {
        endCalled.resolve();
        return ending.promise;
      },
    };
    const mirror = createStderrMirror(() => sink);

    mirror.write(encoder.encode('first\\n'));
    mirror.close();
    await withDeadline(endCalled.promise, 1000, 'the mirror did not end');
    ending.reject(new Error('sink end failed'));
    await tick();

    expect(mirror.status()).toEqual({
      state: 'failed',
      droppedChunks: 0,
      droppedBytes: 0,
      failure: 'sink end failed',
    });
  });

  test('drops chunks while a write is pending without changing the tail', async () => {
    const write = Promise.withResolvers<number>();
    const ending = Promise.withResolvers<void>();
    let writes = 0;
    let flushes = 0;
    const sink: StderrMirrorSink = {
      write() {
        writes += 1;
        return write.promise;
      },
      flush() {
        flushes += 1;
        return 1;
      },
      end() {
        ending.resolve();
        return 1;
      },
    };
    const mirror = createStderrMirror(() => sink);
    const capture = stderrCapture(10);

    await pumpStderr(chunked(['first\n', 'second\n', 'third\n']), capture, {
      mirror,
    });

    expect({
      tail: capture.tail?.snapshot(),
      writes,
      status: mirror.status(),
    }).toEqual({
      tail: ['first', 'second', 'third'],
      writes: 1,
      status: {
        state: 'closing',
        droppedChunks: 2,
        droppedBytes: encoder.encode('second\nthird\n').byteLength,
      },
    });

    write.resolve(1);
    await withDeadline(ending.promise, 1000, 'the mirror did not end');
    await tick();
    expect({ flushes, state: mirror.status().state }).toEqual({
      flushes: 1,
      state: 'closed',
    });
  });

  test('exposes flush failure without interrupting tail capture', async () => {
    const flush = Promise.withResolvers<number>();
    const ending = Promise.withResolvers<void>();
    const sink: StderrMirrorSink = {
      write: () => 1,
      flush: () => flush.promise,
      end: () => {
        ending.resolve();
        return 1;
      },
    };
    const mirror = createStderrMirror(() => sink);
    const capture = stderrCapture(10);

    await pumpStderr(chunked(['first\n', 'second\n']), capture, { mirror });
    flush.reject(new Error('sink unavailable'));
    await tick();

    expect({
      tail: capture.tail?.snapshot(),
      status: mirror.status(),
    }).toEqual({
      tail: ['first', 'second'],
      status: {
        state: 'failed',
        droppedChunks: 1,
        droppedBytes: encoder.encode('second\n').byteLength,
        failure: 'sink unavailable',
      },
    });
    await withDeadline(ending.promise, 1000, 'the failed mirror did not end');
  });

  test('forwards each chunk as read and closes once the pipe ends', async () => {
    const line = encoder.encode('错误\n');
    const chunks = [line.subarray(0, 2), line.subarray(2)];
    const written: Uint8Array[] = [];
    let closed = false;
    await pumpStderr(chunked(chunks), stderrCapture(10), {
      mirror: {
        write: (chunk) => {
          written.push(chunk);
        },
        close: () => {
          closed = true;
        },
        status: () => ({ state: 'active', droppedChunks: 0, droppedBytes: 0 }),
      },
    });
    // Raw bytes: a character split across chunks reaches fd 2 as the child
    // wrote it, exactly as under `inherit`.
    expect(written).toEqual(chunks);
    expect(closed).toBe(true);
  });
});

describe('stderr pump release', () => {
  test('ends the tail where it stands and cancels the stream', async () => {
    let cancelled = false;
    // Never closed, like a pipe a descendant still holds.
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('first\nunterminated'));
      },
      cancel() {
        cancelled = true;
      },
    });
    const capture = stderrCapture(10);
    const release = new AbortController();
    const pumping = pumpStderr(stream, capture, {
      mirror: SILENT,
      signal: release.signal,
    });
    await tick();

    release.abort();
    // Final at once, so whoever reports right after the abort reports this.
    expect(capture.tail?.snapshot()).toEqual(['first', 'unterminated']);
    await withDeadline(pumping, 1000, 'the released pump did not settle');
    expect(cancelled).toBe(true);
  });

  test('drops a chunk that arrives together with the release', async () => {
    let source: ReadableStreamDefaultController<Uint8Array> | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        source = controller;
        controller.enqueue(encoder.encode('first\n'));
      },
    });
    const mirrored: string[] = [];
    const capture = stderrCapture(10);
    const release = new AbortController();
    const pumping = pumpStderr(stream, capture, {
      mirror: {
        write: (chunk) => {
          mirrored.push(new TextDecoder().decode(chunk));
        },
        close: () => {
          mirrored.push('<closed>');
        },
        status: () => ({ state: 'active', droppedChunks: 0, droppedBytes: 0 }),
      },
      signal: release.signal,
    });
    await tick();

    // Fulfils the pending read, but the pump only resumes after the abort.
    source?.enqueue(encoder.encode('late\n'));
    release.abort();
    await withDeadline(pumping, 1000, 'the released pump did not settle');
    expect({ tail: capture.tail?.snapshot(), mirrored }).toEqual({
      tail: ['first'],
      mirrored: ['first\n', '<closed>'],
    });
  });

  test('reads nothing when released before it starts', async () => {
    const capture = stderrCapture(10);
    await withDeadline(
      pumpStderr(chunked(['never read\n']), capture, {
        mirror: SILENT,
        signal: AbortSignal.abort(),
      }),
      1000,
      'the released pump did not settle',
    );
    expect(capture.tail?.snapshot()).toEqual([]);
  });
});

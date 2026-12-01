import { describe, expect, test } from 'bun:test';

import { tick, withDeadline } from 'mud-framework-test-support';

import {
  STDERR_LINE_LIMIT,
  pumpStderr,
  stderrCapture,
} from './bun-spawn-stderr.ts';
import type { StderrMirror } from './bun-spawn-stderr.ts';

const encoder = new TextEncoder();

/** The tail is under test, not the Portal's stderr. */
const SILENT: StderrMirror = {
  write: () => undefined,
  close: () => undefined,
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

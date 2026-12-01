import { describe, expect, test } from 'bun:test';

import { rejectionOf, withDeadline } from 'mud-framework-test-support';

import {
  listeningPorts,
  readProcessOutput,
} from './game-slice-hot-switch.lifecycle.support.ts';

describe('hot-switch drill lifecycle', () => {
  test('output pump bounds and cancels a read with no next chunk', async () => {
    let cancelled = false;
    let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start: (value) => {
        controller = value;
      },
      cancel: () => {
        cancelled = true;
      },
    });
    const reading = readProcessOutput(stream, 30);
    try {
      const error = await rejectionOf(
        withDeadline(reading, 300, 'outer watchdog'),
      );
      expect(error.message).toContain('process output read');
      expect(cancelled).toBe(true);
      expect(stream.locked).toBe(false);
    } finally {
      if (!cancelled) {
        controller?.close();
      }
      await reading.catch(() => undefined);
    }
  });

  test('output pump does not renew an exhausted budget for an immediately readable chunk', async () => {
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        controller.enqueue(new TextEncoder().encode('first'));
        controller.enqueue(new TextEncoder().encode('second'));
        controller.close();
      },
    });
    const failure = await rejectionOf(
      readProcessOutput(stream, 20, {
        onText: () => {
          Bun.sleepSync(30);
        },
      }),
    );
    expect(failure.message).toContain('process output read');
    expect(stream.locked).toBe(false);
  });

  test('output pump cancels a pending read on abort before its read deadline', async () => {
    const output = new AbortController();
    let cancelled = false;
    let source: ReadableStreamDefaultController<Uint8Array> | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        source = controller;
      },
      cancel: () => {
        cancelled = true;
      },
    });
    const reading = readProcessOutput(stream, 1000, { signal: output.signal });
    try {
      output.abort();
      expect(await withDeadline(reading, 100, 'abort pump join')).toBe('');
      expect(cancelled).toBe(true);
      expect(stream.locked).toBe(false);
    } finally {
      if (!cancelled) {
        source?.close();
      }
      await withDeadline(
        reading.catch(() => undefined),
        1000,
        'abort pump settled',
      );
    }
  });

  test('output pump bounds cancel itself without losing the read failure', async () => {
    const stream = new ReadableStream<Uint8Array>({
      cancel: () => new Promise<void>(() => undefined),
    });
    const error = await rejectionOf(
      withDeadline(readProcessOutput(stream, 30), 300, 'cancel watchdog'),
    );
    expect(error).toBeInstanceOf(AggregateError);
    if (!(error instanceof AggregateError)) {
      throw error;
    }
    expect(
      error.errors.some(
        (problem: unknown) =>
          problem instanceof Error &&
          problem.message.includes('process output read'),
      ),
    ).toBe(true);
    expect(
      error.errors.some(
        (problem: unknown) =>
          problem instanceof Error &&
          problem.message.includes('process output cancel'),
      ),
    ).toBe(true);
    expect(stream.locked).toBe(false);
  });

  test('parses the addresses currently published by the drill', () => {
    expect(
      listeningPorts(
        'portal: ws://127.0.0.1:43210/\nportal: control http://127.0.0.1:43211/switch\n',
      ),
    ).toEqual([43210, 43211]);
  });
});

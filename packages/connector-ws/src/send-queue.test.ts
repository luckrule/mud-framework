import { describe, expect, test } from 'bun:test';

import { SendQueue } from './send-queue.ts';
import type {
  SendQueueLimits,
  SendQueueOverflow,
  SendQueueSink,
  WriteStatus,
} from './send-queue.ts';
import { tracked } from './ws-transport.support.ts';

/** Scripted `ws.send`: pops one status per write and records the payloads. */
function fakeSink(statuses: readonly WriteStatus[]): {
  sink: SendQueueSink;
  written: (string | Uint8Array)[];
  abandoned: Error[];
  overflows: SendQueueOverflow[];
} {
  const written: (string | Uint8Array)[] = [];
  const abandoned: Error[] = [];
  const overflows: SendQueueOverflow[] = [];
  let index = 0;
  return {
    written,
    abandoned,
    overflows,
    sink: {
      write: (payload) => {
        written.push(payload);
        const status = statuses[index] ?? 1;
        index += 1;
        return status;
      },
      abandon: (error) => {
        abandoned.push(error);
      },
      overflow: (info) => {
        overflows.push(info);
      },
    },
  };
}

/** Room for ordinary tests; capacity tests override one limit at a time. */
function limits(overrides: Partial<SendQueueLimits> = {}): SendQueueLimits {
  return {
    maxQueuedFrames: 100,
    maxQueuedBytes: 1_000_000,
    ...overrides,
  };
}

/** Yields to the microtask queue and one timer tick, without awaiting in a loop. */
async function settle(): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, 0);
  });
}

/** Waits real milliseconds, for expiry paths that must cross a deadline. */
async function delay(ms: number): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

/**
 * `fakeSink` whose `abandon` mirrors the transport's drop path: record the
 * cause, then fail the whole queue, so expiry behaves like a real disconnect
 * instead of leaving the queue open behind the expired frame.
 */
function timeoutHarness(
  statuses: readonly WriteStatus[],
  timeoutMs: number,
): {
  queue: SendQueue;
  written: (string | Uint8Array)[];
  abandoned: Error[];
} {
  const fake = fakeSink(statuses);
  const queue = new SendQueue('c1', timeoutMs, limits(), {
    write: (payload) => fake.sink.write(payload),
    overflow: (info) => fake.sink.overflow(info),
    abandon: (error) => {
      fake.abandoned.push(error);
      queue.fail(new Error('closed after a send timeout', { cause: error }));
    },
  });
  return { queue, written: fake.written, abandoned: fake.abandoned };
}

describe('SendQueue', () => {
  test('resolves a payload the socket accepted outright', async () => {
    const { sink, written } = fakeSink([5]);
    const queue = new SendQueue('c1', 1000, limits(), sink);

    await queue.send('hello');

    expect(written).toEqual(['hello']);
    expect(queue.depth).toBe(0);
  });

  test('holds the promise while the socket buffer is full', async () => {
    const { sink, written } = fakeSink([-1]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const pending = tracked(queue.send('hello'));
    await settle();

    expect(written).toEqual(['hello']);
    expect(pending.state()).toBe('pending');
    expect(queue.depth).toBe(1);
  });

  test('does not write past a full buffer, and drain releases the queue', async () => {
    const { sink, written } = fakeSink([-1, 5, 5]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const first = tracked(queue.send('a'));
    const second = tracked(queue.send('b'));
    await settle();

    // The second payload must not reach `ws.send` while the head is held: Bun
    // already accepted the first frame and the buffer has no room.
    expect(written).toEqual(['a']);
    expect(first.state()).toBe('pending');
    expect(second.state()).toBe('pending');

    queue.drain();
    await settle();

    expect(written).toEqual(['a', 'b']);
    expect(first.state()).toBe('resolved');
    expect(second.state()).toBe('resolved');
  });

  test('keeps FIFO order across a blocked window', async () => {
    const { sink, written } = fakeSink([-1, 1, 1, 1, 1]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const order: string[] = [];
    for (const label of ['one', 'two', 'three', 'four']) {
      void queue.send(label).then(() => {
        order.push(label);
        return undefined;
      });
    }
    await settle();
    expect(written).toEqual(['one']);

    queue.drain();
    await settle();

    expect(written).toEqual(['one', 'two', 'three', 'four']);
    expect(order).toEqual(['one', 'two', 'three', 'four']);
  });

  test('rejects a payload Bun dropped instead of queuing it', async () => {
    const { sink } = fakeSink([0]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const dropped = tracked(queue.send('a'));
    await settle();

    expect(dropped.error()?.message).toMatch(/dropped a 1 byte/);
    expect(queue.depth).toBe(0);
  });

  test.each(['', new Uint8Array(0)])(
    'resolves an idle empty payload %p when Bun returns zero',
    async (payload) => {
      const { sink, written } = fakeSink([0, 4]);
      const queue = new SendQueue('c1', 1000, limits(), sink);

      const sent = tracked(queue.send(payload));
      await settle();

      expect(sent.state()).toBe('resolved');
      expect(queue.depth).toBe(0);
      expect(queue.queuedBytes).toBe(0);

      await queue.send('next');
      expect(written).toEqual([payload, 'next']);
      expect(queue.depth).toBe(0);
    },
  );

  test('resolves empty text and binary frames queued behind a blocked head', async () => {
    const { sink, written } = fakeSink([-1, 0, 0, 4]);
    const queue = new SendQueue('c1', 1000, limits(), sink);
    const sent = [
      tracked(queue.send('head')),
      tracked(queue.send('')),
      tracked(queue.send(new Uint8Array(0))),
      tracked(queue.send('next')),
    ];
    try {
      await settle();
      expect(sent.map((entry) => entry.state())).toEqual([
        'pending',
        'pending',
        'pending',
        'pending',
      ]);
      expect(written).toEqual(['head']);
      expect(queue.depth).toBe(4);
      expect(queue.queuedBytes).toBe(8);

      queue.drain();
      await settle();

      expect(written).toEqual(['head', '', new Uint8Array(0), 'next']);
      expect(sent.map((entry) => entry.state())).toEqual([
        'resolved',
        'resolved',
        'resolved',
        'resolved',
      ]);
      expect(queue.depth).toBe(0);
      expect(queue.queuedBytes).toBe(0);
    } finally {
      queue.fail(new Error('test complete'));
    }
  });

  test('rejects a queued nonempty zero-status frame and still writes the next frame', async () => {
    const { sink, written } = fakeSink([-1, 0, 4]);
    const queue = new SendQueue('c1', 1000, limits(), sink);
    const head = tracked(queue.send('head'));
    const dropped = tracked(queue.send('a'));
    const next = tracked(queue.send('next'));

    queue.drain();
    await settle();

    expect(head.state()).toBe('resolved');
    expect(dropped.state()).toBe('rejected');
    expect(dropped.error()?.message).toMatch(/dropped a 1 byte/);
    expect(next.state()).toBe('resolved');
    expect(written).toEqual(['head', 'a', 'next']);
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
  });

  test.each([false, true])(
    'preserves a failure during an empty zero-status write (queued: %p)',
    async (queued) => {
      const closed = new Error('gone during an empty write');
      const written: (string | Uint8Array)[] = [];
      const queue = new SendQueue('c1', 1000, limits(), {
        write: (payload) => {
          written.push(payload);
          if (payload.length === 0) {
            queue.fail(closed);
            return 0;
          }
          return -1;
        },
        abandon: () => undefined,
        overflow: () => undefined,
      });
      const head = queued ? tracked(queue.send('head')) : undefined;
      const empty = tracked(queue.send(''));
      const later = tracked(queue.send(new Uint8Array(0)));

      queue.drain();
      await settle();

      expect(empty.state()).toBe('rejected');
      expect(empty.error()).toBe(closed);
      expect(later.state()).toBe('rejected');
      expect(later.error()).toBe(closed);
      expect(written).toEqual(queued ? ['head', ''] : ['']);
      expect(head?.state()).toBe(queued ? 'resolved' : undefined);
      expect(queue.depth).toBe(0);
      expect(queue.queuedBytes).toBe(0);
    },
  );

  test('a drain arriving mid-write does not reorder the queue', async () => {
    // `write` calls back into `drain` while the flush loop is still running,
    // which is what a synchronous Bun drain would look like.
    const written: string[] = [];
    const queue: SendQueue = new SendQueue('c1', 10_000, limits(), {
      write: (payload) => {
        written.push(String(payload));
        queue.drain();
        return 1;
      },
      abandon: () => undefined,
      overflow: () => undefined,
    });

    await queue.send('a');
    await queue.send('b');

    expect(written).toEqual(['a', 'b']);
    expect(queue.depth).toBe(0);
  });

  test('fails the queue and reports once when the frame limit is reached', async () => {
    const { sink, written, abandoned, overflows } = fakeSink([-1]);
    const queue = new SendQueue(
      'c1',
      10_000,
      limits({ maxQueuedFrames: 2 }),
      sink,
    );

    const first = tracked(queue.send('a'));
    const second = tracked(queue.send('bb'));
    await settle();

    // The head is accepted-but-blocked and the second frame waits behind it.
    expect(queue.depth).toBe(2);
    expect(queue.queuedBytes).toBe(3);
    expect(written).toEqual(['a']);

    const overflow = tracked(queue.send('ccc'));
    await settle();

    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
    for (const entry of [first, second, overflow]) {
      expect(entry.state()).toBe('rejected');
      expect(entry.error()?.message).toMatch(/send queue overflow/);
    }
    expect(overflows).toHaveLength(1);
    expect(overflows[0]).toMatchObject({
      limit: 'maxQueuedFrames',
      incomingBytes: 3,
      queuedFrames: 2,
      queuedBytes: 3,
      maxQueuedFrames: 2,
      maxQueuedBytes: 1_000_000,
    });
    // Overflow is a close path, not a timeout path.
    expect(abandoned).toHaveLength(0);

    const later = tracked(queue.send('later'));
    await settle();
    expect(later.state()).toBe('rejected');
    expect(later.error()?.message).toMatch(/send queue overflow/);
    expect(overflows).toHaveLength(1);
    expect(written).toEqual(['a']);
  });

  test('fails the queue when a frame would exceed the byte limit', async () => {
    const { sink, written, overflows } = fakeSink([-1]);
    const queue = new SendQueue(
      'c1',
      10_000,
      limits({ maxQueuedBytes: 8 }),
      sink,
    );

    const first = tracked(queue.send('你好')); // 6 UTF-8 bytes
    await settle();
    expect(queue.queuedBytes).toBe(6);

    const second = tracked(queue.send(new Uint8Array(3))); // 6 + 3 > 8
    await settle();

    expect(written).toEqual(['你好']);
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
    expect(first.state()).toBe('rejected');
    expect(second.state()).toBe('rejected');
    expect(overflows).toHaveLength(1);
    expect(overflows[0]).toMatchObject({
      limit: 'maxQueuedBytes',
      incomingBytes: 3,
      queuedFrames: 1,
      queuedBytes: 6,
      maxQueuedBytes: 8,
    });
  });

  test('overflows an idle queue when the first frame alone exceeds the byte cap', async () => {
    const { sink, written, abandoned, overflows } = fakeSink([]);
    const queue = new SendQueue(
      'c1',
      10_000,
      limits({ maxQueuedBytes: 4 }),
      sink,
    );

    const sent = tracked(queue.send('hello')); // 5 UTF-8 bytes
    await settle();

    // Nothing was queued and the sink was never touched, so this overflow
    // came from the send fast path: capacity is consulted before the write.
    expect(written).toEqual([]);
    expect(sent.state()).toBe('rejected');
    expect(sent.error()?.message).toMatch(/send queue overflow/);
    expect(overflows).toHaveLength(1);
    expect(overflows[0]).toMatchObject({
      limit: 'maxQueuedBytes',
      incomingBytes: 5,
      queuedFrames: 0,
      queuedBytes: 0,
      maxQueuedFrames: 100,
      maxQueuedBytes: 4,
    });
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
    expect(abandoned).toHaveLength(0);

    const later = tracked(queue.send('x'));
    await settle();
    expect(later.state()).toBe('rejected');
    expect(later.error()?.message).toMatch(/send queue overflow/);
    expect(overflows).toHaveLength(1);
  });

  test('releases string and binary bytes as frames settle', async () => {
    const { sink } = fakeSink([-1, -1, 5]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const first = tracked(queue.send('abc')); // 3 bytes
    const second = tracked(queue.send(new Uint8Array([1, 2]))); // 2 bytes
    await settle();

    expect(queue.depth).toBe(2);
    expect(queue.queuedBytes).toBe(5);

    queue.drain();
    await settle();

    // The first settled; the second is the accepted-but-blocked head now.
    expect(first.state()).toBe('resolved');
    expect(second.state()).toBe('pending');
    expect(queue.depth).toBe(1);
    expect(queue.queuedBytes).toBe(2);

    queue.drain();
    await settle();

    expect(second.state()).toBe('resolved');
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
  });

  test('accounts with the caller-measured size when one is passed', async () => {
    // The transport measures the payload for its message ceiling anyway; the
    // queue must bill that number, not measure the frame a second time.
    const { sink } = fakeSink([-1, -1]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const first = tracked(queue.send('abc', 10));
    const second = tracked(queue.send(new Uint8Array(3), 7));
    await settle();

    expect(queue.depth).toBe(2);
    expect(queue.queuedBytes).toBe(17);
    queue.fail(new Error('closed'));
    await settle();
    expect(first.state()).toBe('rejected');
    expect(second.state()).toBe('rejected');
  });

  test('falls back to measuring the payload when no size is passed', async () => {
    const { sink } = fakeSink([-1, -1]);
    const queue = new SendQueue('c1', 10_000, limits(), sink);

    const first = tracked(queue.send('你好'));
    const second = tracked(queue.send(new Uint8Array(4)));
    await settle();

    // 6 UTF-8 bytes for the string, 4 for the array.
    expect(queue.queuedBytes).toBe(10);
    queue.fail(new Error('closed'));
    await settle();
    expect(first.state()).toBe('rejected');
    expect(second.state()).toBe('rejected');
  });

  test('rejects capacity limits that are not positive integers', () => {
    const invalid: readonly [unknown, typeof RangeError | typeof TypeError][] =
      [
        [0, RangeError],
        [-1, RangeError],
        [1.5, RangeError],
        [Number.NaN, RangeError],
        [Number.POSITIVE_INFINITY, RangeError],
        ['1', TypeError],
      ];
    for (const name of ['maxQueuedFrames', 'maxQueuedBytes'] as const) {
      for (const [value, Expected] of invalid) {
        const { sink } = fakeSink([]);
        const create = () =>
          new SendQueue(
            'c1',
            10_000,
            { ...limits(), [name]: value as number },
            sink,
          );
        expect(create).toThrow(Expected);
        expect(create).toThrow(new RegExp(name));
        expect(create).toThrow(new RegExp(String(value)));
      }
    }
  });

  test('rejects an idle send whose sink throws, and closes the queue', async () => {
    let writes = 0;
    const queue = new SendQueue('c1', 10_000, limits(), {
      write: () => {
        writes += 1;
        throw new Error('socket gone');
      },
      abandon: () => undefined,
      overflow: () => undefined,
    });

    const failed = tracked(queue.send('a'));
    await settle();

    expect(failed.state()).toBe('rejected');
    expect(failed.error()?.message).toBe('socket gone');
    expect(queue.depth).toBe(0);
    expect(writes).toBe(1);

    const later = tracked(queue.send('b'));
    await settle();
    expect(later.state()).toBe('rejected');
    expect(later.error()?.message).toBe('socket gone');
    expect(writes).toBe(1);
  });

  test('rejects a frame whose sink fails the queue during its write', async () => {
    const queue = new SendQueue('c1', 10_000, limits(), {
      write: () => {
        queue.fail(new Error('gone mid-write'));
        return 1;
      },
      abandon: () => undefined,
      overflow: () => undefined,
    });

    const sent = tracked(queue.send('a'));
    await settle();

    // `closeWith` settled the promise before the status was read, so a `1`
    // from a failing sink must not turn the frame into a success.
    expect(sent.state()).toBe('rejected');
    expect(sent.error()?.message).toBe('gone mid-write');
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
  });

  test('rejects rather than queues a frame whose sink failed it mid-write with backpressure', async () => {
    const queue = new SendQueue('c1', 10_000, limits(), {
      write: () => {
        queue.fail(new Error('gone mid-write'));
        return -1;
      },
      abandon: () => undefined,
      overflow: () => undefined,
    });

    const sent = tracked(queue.send('a'));
    await settle();

    expect(sent.state()).toBe('rejected');
    expect(sent.error()?.message).toBe('gone mid-write');
    // A `-1` from a failing sink must not leave an orphan entry behind.
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);
  });

  test('rejects queued frames when a later write throws', async () => {
    let writes = 0;
    const written: string[] = [];
    const queue = new SendQueue('c1', 10_000, limits(), {
      write: (payload) => {
        writes += 1;
        if (writes === 2) {
          throw new Error('socket gone');
        }
        written.push(String(payload));
        return -1;
      },
      abandon: () => undefined,
      overflow: () => undefined,
    });

    const first = tracked(queue.send('a'));
    const second = tracked(queue.send('b'));
    await settle();
    expect(queue.depth).toBe(2);

    queue.drain();
    await settle();

    expect(first.state()).toBe('resolved');
    expect(second.state()).toBe('rejected');
    expect(second.error()?.message).toBe('socket gone');
    expect(queue.depth).toBe(0);
    expect(written).toEqual(['a']);
  });

  test('ignores a stale settle when a flushed write fails the queue and reports success', async () => {
    const written: string[] = [];
    const abandoned: Error[] = [];
    const overflows: SendQueueOverflow[] = [];
    let writes = 0;
    const queue: SendQueue = new SendQueue('c1', 10_000, limits(), {
      write: (payload) => {
        writes += 1;
        written.push(String(payload));
        if (writes === 2) {
          // The sink closed the queue inside its own write yet still reports
          // the frame accepted: the stale success must settle nothing.
          queue.fail(new Error('gone mid-write'));
          return 1;
        }
        return -1;
      },
      abandon: (error) => abandoned.push(error),
      overflow: (info) => overflows.push(info),
    });

    const first = tracked(queue.send('a'));
    const second = tracked(queue.send('b'));
    const third = tracked(queue.send('c'));
    const fourth = tracked(queue.send('d'));
    await settle();
    expect(queue.depth).toBe(4);

    queue.drain();
    await settle();

    // `closeWith` rejected everything outstanding during the second write;
    // the reported success must not settle the shifted-out head afterwards.
    expect(first.state()).toBe('resolved');
    for (const entry of [second, third, fourth]) {
      expect(entry.state()).toBe('rejected');
      expect(entry.error()?.message).toBe('gone mid-write');
    }
    expect(written).toEqual(['a', 'b']);
    expect(queue.depth).toBe(0);
    // Without the head guard the stale settle would subtract the frame's
    // bytes again and drive `queuedBytes` negative.
    expect(queue.queuedBytes).toBe(0);
    expect(abandoned).toHaveLength(0);
    expect(overflows).toHaveLength(0);
  });

  test('expires a frame a full buffer holds forever', async () => {
    const { queue, abandoned } = timeoutHarness([-1], 40);

    const held = tracked(queue.send('a'));
    await delay(120);

    expect(held.state()).toBe('rejected');
    expect(held.error()?.message).toMatch(/send timed out after 40ms/);
    expect(abandoned).toHaveLength(1);
    expect(queue.depth).toBe(0);

    // The transport closes the connection on abandon, so later sends fail too.
    const later = tracked(queue.send('b'));
    await settle();
    expect(later.state()).toBe('rejected');
    expect(later.error()?.message).toMatch(/closed after a send timeout/);
  });

  test('expires the head and fails the frames queued behind it', async () => {
    const { queue, written, abandoned } = timeoutHarness([-1], 40);

    const head = tracked(queue.send('a'));
    const behind = tracked(queue.send('b'));
    await settle();
    expect(queue.depth).toBe(2);

    await delay(120);

    expect(head.state()).toBe('rejected');
    expect(head.error()?.message).toMatch(/send timed out after 40ms/);
    expect(behind.state()).toBe('rejected');
    expect(behind.error()?.message).toMatch(/closed after a send timeout/);
    expect(abandoned).toHaveLength(1);
    expect(queue.depth).toBe(0);
    expect(written).toEqual(['a']);
  });

  test('holds an unlimited send pending without expiring it', async () => {
    const { sink, abandoned } = fakeSink([-1]);
    const queue = new SendQueue('c1', Number.POSITIVE_INFINITY, limits(), sink);

    const held = tracked(queue.send('a'));
    await delay(120);

    expect(held.state()).toBe('pending');
    expect(abandoned).toHaveLength(0);
    expect(queue.depth).toBe(1);

    queue.drain();
    await settle();
    expect(held.state()).toBe('resolved');
  });

  test('caps an over-long send bound at the timer ceiling when arming', async () => {
    const realSetTimeout = globalThis.setTimeout;
    const delays: number[] = [];
    let queue: SendQueue | undefined;
    let unlimited: SendQueue | undefined;
    globalThis.setTimeout = ((handler: () => void, ms?: number) => {
      delays.push(ms ?? 0);
      return realSetTimeout(handler, ms);
    }) as unknown as typeof globalThis.setTimeout;
    try {
      // Bypass WsTransport's public validation (ceiling accepted, larger bounds
      // rejected) to exercise the queue's defensive cap: Bun otherwise clamps
      // this delay to ~1ms and an early-fire re-arm would spin.
      const { sink } = fakeSink([-1]);
      queue = new SendQueue('c1', 2 ** 31, limits(), sink);
      const held = tracked(queue.send('a'));

      expect(delays).toHaveLength(1);
      expect(delays[0]).toBeLessThanOrEqual(2 ** 31 - 1);

      const { sink: unlimitedSink } = fakeSink([-1]);
      unlimited = new SendQueue(
        'c2',
        Number.POSITIVE_INFINITY,
        limits(),
        unlimitedSink,
      );
      const unbounded = tracked(unlimited.send('a'));
      await Promise.resolve();

      expect(unbounded.state()).toBe('pending');
      // An unlimited bound still arms nothing.
      expect(delays).toHaveLength(1);
      expect(held.state()).toBe('pending');
    } finally {
      queue?.fail(new Error('test complete'));
      unlimited?.fail(new Error('test complete'));
      globalThis.setTimeout = realSetTimeout;
    }
  });

  test('resolves a frame drained before its deadline and still expires the next blocked one', async () => {
    const { queue, abandoned } = timeoutHarness([-1, -1], 80);

    const first = tracked(queue.send('a'));
    const second = tracked(queue.send('b'));
    await delay(30);
    queue.drain();
    await settle();

    // Settled well inside its bound: no expiry may fire for it.
    expect(first.state()).toBe('resolved');
    expect(second.state()).toBe('pending');
    expect(abandoned).toHaveLength(0);

    await delay(150);

    expect(second.state()).toBe('rejected');
    expect(second.error()?.message).toMatch(/send timed out after 80ms/);
    expect(abandoned).toHaveLength(1);
    expect(queue.depth).toBe(0);
  });

  test('abandons each head at its own deadline when the sink only records', async () => {
    const { sink, written, abandoned } = fakeSink([-1]);
    const queue = new SendQueue('c1', 40, limits(), sink);

    const first = tracked(queue.send('a'));
    await delay(20);
    const second = tracked(queue.send('b'));
    await delay(60);

    // The sink records the abandon without failing the queue, so the second
    // frame must reach its own deadline and be abandoned on its own: the
    // re-armed timer has to survive the first drop.
    expect(first.state()).toBe('rejected');
    expect(first.error()?.message).toMatch(/send timed out after 40ms/);
    expect(second.state()).toBe('rejected');
    expect(second.error()?.message).toMatch(/send timed out after 40ms/);
    expect(abandoned).toHaveLength(2);
    expect(written).toEqual(['a']);
    expect(queue.depth).toBe(0);
    expect(queue.queuedBytes).toBe(0);

    // A record-only sink leaves the queue open: a fresh send still settles.
    await queue.send('next');
    expect(written).toEqual(['a', 'next']);
  });
});

import { describe, expect, jest, test } from 'bun:test';

import type { LogFields, Logger } from '../logging/types.ts';
import { EventDropLog } from './event-drop-log.ts';

interface Recorded {
  fields: LogFields;
  message: string;
}

function recordingLogger(): { logger: Logger; lines: Recorded[] } {
  const lines: Recorded[] = [];
  const logger: Logger = {
    debug: () => undefined,
    info: () => undefined,
    warn: (fields, message) => {
      lines.push({ fields, message });
    },
    error: () => undefined,
    child: () => logger,
    setLevel: () => undefined,
  };
  return { logger, lines };
}

/** A clock the test advances by hand, so no wall time enters the assertions. */
function manualClock(start = 0): {
  now: () => number;
  advance: (ms: number) => void;
} {
  let current = start;
  return {
    now: () => current,
    advance: (ms) => {
      current += ms;
    },
  };
}

describe('EventDropLog', () => {
  test('logs the first drop at once with the event that was dropped', () => {
    const { logger, lines } = recordingLogger();
    const log = new EventDropLog({ logger });

    log.record(
      { eventId: 'e:0', reason: 'no connection holds the session' },
      'no connection holds the session',
      'session',
      'c1',
    );

    expect(lines).toHaveLength(1);
    expect(lines[0]?.fields).toMatchObject({
      eventId: 'e:0',
      reason: 'no connection holds the session',
      count: 1,
      droppedTotal: 1,
    });
  });

  test('folds a flood into a line per doubling and keeps the running total', () => {
    const { logger, lines } = recordingLogger();
    const clock = manualClock();
    const log = new EventDropLog({ logger, now: clock.now });

    for (let i = 0; i < 1024; i += 1) {
      log.record(
        { eventId: `e:${i}` },
        'no connection holds the session',
        'session',
        'c1',
      );
    }

    // 1, 2, 4, ..., 1024: log2 growth, not 1024 lines.
    expect(lines).toHaveLength(11);
    expect(lines.map((line) => line.fields.droppedTotal)).toEqual([
      1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024,
    ]);
    // Each line's `count` is the batch since the previous line, so the counts
    // add up to every drop seen: a folded drop resurfaces in the next line.
    const total = lines.reduce(
      (sum, line) => sum + (line.fields.count as number),
      0,
    );
    expect(total).toBe(1024);
    // The first line names the dropped event; the folded ones do not claim to.
    expect(lines[0]?.fields.eventId).toBe('e:0');
  });

  test('separates targets and reasons, so one flood does not hide another', () => {
    const { logger, lines } = recordingLogger();
    const log = new EventDropLog({ logger });

    log.record(
      { eventId: 'a' },
      'no connection holds the session',
      'session',
      'c1',
    );
    log.record(
      { eventId: 'b' },
      'no connection holds the session',
      'session',
      'c2',
    );
    log.record(
      { eventId: 'c' },
      'target connection is not available',
      'connection',
      'c1',
    );

    expect(lines).toHaveLength(3);
    expect(lines.map((line) => line.fields.eventId)).toEqual(['a', 'b', 'c']);
  });

  test('reports the next drop at once after a quiet interval', () => {
    const { logger, lines } = recordingLogger();
    const clock = manualClock();
    const log = new EventDropLog({ logger, now: clock.now });

    // One line, then a long silence with a high cumulative count: without the
    // quiet reset the doubling rule would stay silent for a very long time.
    for (let i = 0; i < 8; i += 1) {
      log.record(
        { eventId: `e:${i}` },
        'no connection holds the session',
        'session',
        'c1',
      );
    }
    expect(lines).toHaveLength(4);

    clock.advance(60_000);
    log.record(
      { eventId: 'later' },
      'no connection holds the session',
      'session',
      'c1',
    );

    expect(lines).toHaveLength(5);
    // The quiet drop is reported on its own, not folded into a batch that would
    // grow until the next doubling.
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'later',
      count: 1,
      droppedTotal: 9,
    });
  });

  test('resets after log silence even when unlogged drops keep arriving', () => {
    const { logger, lines } = recordingLogger();
    const clock = manualClock();
    const log = new EventDropLog({ logger, now: clock.now });
    const drop = (eventId: string): void => {
      log.record(
        { eventId },
        'no connection holds the session',
        'session',
        's1',
      );
    };
    for (let i = 0; i < 8; i += 1) {
      drop(`initial:${i}`);
    }
    expect(lines).toHaveLength(4);

    clock.advance(30_000);
    drop('during:0');
    clock.advance(29_999);
    drop('during:1');
    expect(lines).toHaveLength(4);
    clock.advance(1);
    drop('during:2');
    expect(lines).toHaveLength(5);
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'during:0',
      count: 3,
      droppedTotal: 11,
    });

    clock.advance(30_000);
    drop('next:0');
    expect(lines).toHaveLength(5);
    clock.advance(30_000);
    drop('next:1');
    expect(lines).toHaveLength(6);
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'next:0',
      count: 2,
      droppedTotal: 13,
    });
  });

  test('close writes every folded batch, so the logged total equals the drops', () => {
    const { logger, lines } = recordingLogger();
    const log = new EventDropLog({ logger, now: manualClock().now });
    const drop = (sessionId: string, eventId: string): void => {
      log.record(
        { eventId, sessionId },
        'no connection holds the session',
        'session',
        sessionId,
      );
    };

    // Neither 3 nor 5 is a doubling point, so each target's last drop is still
    // folded when the drops stop.
    for (let i = 0; i < 3; i += 1) {
      drop('s1', `a:${i}`);
    }
    for (let i = 0; i < 5; i += 1) {
      drop('s2', `b:${i}`);
    }
    expect(lines.map((line) => line.fields.droppedTotal)).toEqual([
      1, 2, 1, 2, 4,
    ]);

    log.close();

    expect(lines.slice(5).map((line) => line.fields)).toMatchObject([
      { eventId: 'a:2', sessionId: 's1', count: 1, droppedTotal: 3 },
      { eventId: 'b:4', sessionId: 's2', count: 1, droppedTotal: 5 },
    ]);
    const logged = (sessionId: string): number =>
      lines
        .filter((line) => line.fields.sessionId === sessionId)
        .reduce((sum, line) => sum + (line.fields.count as number), 0);
    expect([logged('s1'), logged('s2')]).toEqual([3, 5]);

    // After close nothing is left to a later line: a straggler is written at once.
    drop('s1', 'late');
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'late',
      count: 1,
      droppedTotal: 4,
    });
    log.close();
    expect(lines).toHaveLength(8);
  });

  test('writes a folded batch QUIET_RESET_MS after drops stop', () => {
    jest.useFakeTimers();
    try {
      const { logger, lines } = recordingLogger();
      const clock = manualClock();
      const log = new EventDropLog({ logger, now: clock.now });
      const drop = (eventId: string): void => {
        log.record(
          { eventId },
          'no connection holds the session',
          'session',
          's1',
        );
      };
      for (let i = 0; i < 3; i += 1) {
        drop(`e:${i}`);
      }
      expect(lines).toHaveLength(2);

      clock.advance(59_999);
      jest.advanceTimersByTime(59_999);
      expect(lines).toHaveLength(2);
      clock.advance(1);
      jest.advanceTimersByTime(1);

      expect(lines).toHaveLength(3);
      expect(lines.at(-1)?.fields).toMatchObject({
        eventId: 'e:2',
        count: 1,
        droppedTotal: 3,
      });
      // Nothing is folded any more, so no timer stays armed.
      expect(jest.getTimerCount()).toBe(0);

      // A new fold arms the sweep again, and close cancels it.
      drop('e:3');
      drop('e:4');
      expect(jest.getTimerCount()).toBe(1);
      log.close();
      expect(jest.getTimerCount()).toBe(0);
      expect(lines.at(-1)?.fields).toMatchObject({
        eventId: 'e:3',
        count: 2,
        droppedTotal: 5,
      });
    } finally {
      jest.useRealTimers();
    }
  });

  test('does not grow its bucket table without bound', () => {
    const { logger, lines } = recordingLogger();
    const clock = manualClock();
    const log = new EventDropLog({ logger, now: clock.now });

    // Far more distinct targets than the table can hold. Each new target is
    // still reported once, so the cap costs memory, not diagnosability.
    const targets = 5000;
    for (let i = 0; i < targets; i += 1) {
      log.record(
        { eventId: `e:${i}` },
        'no connection holds the session',
        'session',
        `c${i}`,
      );
    }
    expect(lines).toHaveLength(targets);
    expect(lines.at(-1)?.fields.eventId).toBe(`e:${targets - 1}`);

    // A target evicted to make room is not silenced: its next drop starts a
    // fresh bucket and is reported at once, exactly as its first drop was.
    clock.advance(60_000);
    log.record(
      { eventId: 'again' },
      'no connection holds the session',
      'session',
      'c0',
    );

    expect(lines).toHaveLength(targets + 1);
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'again',
      count: 1,
      droppedTotal: 1,
    });
  });

  test('evicts the least recently used bucket when the table is full', () => {
    const { logger, lines } = recordingLogger();
    const clock = manualClock();
    const log = new EventDropLog({ logger, now: clock.now });
    const reason = 'no connection holds the session';
    const drop = (target: string, eventId: string): void => {
      log.record({ eventId }, reason, 'session', target);
    };

    // Filling the table to MAX_BUCKETS (4096) leaves the next new target with
    // no room, so it has to evict one.
    for (let i = 0; i < 4096; i += 1) {
      drop(`c${i}`, `fill:${i}`);
    }
    // c0 was the oldest bucket; this drop makes it the most recent, so c1 is
    // now the least recently used one.
    drop('c0', 'c0:2');
    drop('c4096', 'new');

    // c1 lost its bucket: its next drop starts over and is reported at once,
    // instead of continuing from the count the evicted bucket had.
    drop('c1', 'c1:again');
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'c1:again',
      count: 1,
      droppedTotal: 1,
    });

    // c0 survived, so its bucket keeps accumulating and the next line still
    // stands for the whole batch.
    drop('c0', 'c0:3');
    drop('c0', 'c0:4');
    expect(lines.at(-1)?.fields).toMatchObject({
      eventId: 'c0:3',
      count: 2,
      droppedTotal: 4,
    });
  });
});

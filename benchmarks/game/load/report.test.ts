import { describe, expect, test } from 'bun:test';

import {
  aggregateResults,
  buildSummary,
  printAggregate,
  printEventWindows,
  printServerStats,
} from './report.ts';
import type { Aggregate } from './report.ts';
import { EVENT_WINDOW_MS, Histogram } from './support.ts';
import type { HistogramJson, LoadResultJson, MainConfig } from './support.ts';

const FROM_MS = 1_000_000;

const CONFIG: MainConfig = {
  shared: {
    roomSize: 10,
    durationSec: 10,
    warmupSec: 0,
    thinkMs: 0,
    mode: 'saturate',
    mix: [{ command: 'look', weight: 1 }],
    requestTimeoutMs: 1000,
    runTag: 'test',
    externalUrl: undefined,
  },
  clients: 2,
  senders: 1,
  generators: 1,
  dataDirectory: undefined,
  keep: false,
  serverStats: true,
};

function histogramJson(samplesNs: readonly number[]): HistogramJson {
  const histogram = new Histogram();
  for (const sample of samplesNs) {
    histogram.record(sample);
  }
  return histogram.toJson();
}

/** One generator: `look` latencies, received `room.say` latencies, errors. */
function aggregateOf(options: {
  readonly lookNs?: readonly number[];
  readonly eventNs?: readonly number[];
  readonly lookErrors?: number;
}): Aggregate {
  const empty = histogramJson([]);
  const look = histogramJson(options.lookNs ?? []);
  const events = histogramJson(options.eventNs ?? []);
  const lookErrors = options.lookErrors ?? 0;
  const result: LoadResultJson = {
    version: 1,
    generator: 0,
    clients: 2,
    senders: 1,
    setupMs: 1,
    measuredFromMs: FROM_MS,
    measuredUntilMs: FROM_MS + 10_000,
    commands: {
      look: { count: look.count, errors: lookErrors, histogram: look },
      who: { count: 0, errors: 0, histogram: empty },
      move: { count: 0, errors: 0, histogram: empty },
      say: { count: 0, errors: 0, histogram: empty },
    },
    events: {
      saysAttempted: 0,
      saysSent: 0,
      saysFailed: 0,
      received: events.count,
      gaps: 0,
      duplicates: 0,
      staleRoom: 0,
      lateEpoch: 0,
      unparsed: 0,
      histogram: events,
      windows:
        events.count === 0
          ? []
          : [
              {
                index: 0,
                fromMs: FROM_MS,
                untilMs: FROM_MS + EVENT_WINDOW_MS,
                histogram: events,
              },
            ],
    },
    errors: lookErrors === 0 ? {} : { CLIENT_TIMEOUT: lookErrors },
    rooms: { square: 2 },
  };
  return aggregateResults([result]);
}

function aggregateLines(aggregate: Aggregate): string[] {
  const lines: string[] = [];
  printAggregate(aggregate, CONFIG, (line) => lines.push(line));
  return lines;
}

function lineStarting(lines: readonly string[], prefix: string): string {
  const line = lines.find((entry) => entry.startsWith(prefix));
  if (line === undefined) {
    throw new Error(`no report line starts with ${JSON.stringify(prefix)}`);
  }
  return line;
}

describe('latency without samples', () => {
  test('a command without a successful sample reports no data, not zero latency', () => {
    const lines = aggregateLines(aggregateOf({ lookErrors: 3 }));
    const look = lineStarting(lines, '  look');

    expect(look).toBe('  look  n 0  errors 3  latency ms: no samples');
  });

  test('room.say without a received event reports no data', () => {
    const lines = aggregateLines(aggregateOf({ lookNs: [1_000_000] }));
    const say = lineStarting(lines, '  room.say');

    expect(say).toEndWith('latency ms: no samples');
    expect(say).not.toContain('0.000');
  });

  test('the summary keeps a no-samples marker for every empty latency', () => {
    const summary = buildSummary(aggregateOf({ lookErrors: 3 }), CONFIG);

    expect(summary).toContain('look p50/p95 no samples;');
    expect(summary).toContain('move p50/p95 no samples;');
    expect(summary).toContain('; say p50/p95 no samples;');
    expect(summary).toContain('room.say p50/p95 no samples;');
    expect(summary).not.toContain('0.000');
  });

  test('server handler stats without a recorded duration report no data', () => {
    const lines: string[] = [];
    printServerStats(
      {
        ok: true,
        stats: {
          version: 1,
          pid: 42,
          ipc: {
            outboundFrames: 0,
            outboundBytes: 0,
            inboundFrames: 0,
            inboundBytes: 0,
          },
          handler: {
            completed: 0,
            failed: 2,
            durationNs: histogramJson([]),
          },
        },
      },
      1,
      (line) => lines.push(line),
    );
    const handler = lineStarting(lines, '  handler');

    expect(handler).toEndWith(': no samples');
    expect(handler).not.toContain('0.000');
  });
});

describe('latency above the histogram range', () => {
  test('a percentile in the overflow bucket is printed as a lower bound', () => {
    const lines = aggregateLines(aggregateOf({ lookNs: [70_000_000_000] }));

    expect(lineStarting(lines, '  look')).toBe(
      '  look  n 1  errors 0  latency ms: min 70000.0  p50 >60000.0  p95 >60000.0  p99 >60000.0  max 70000.0  overflow 1',
    );
    expect(lines.at(-1)).toContain("lower bound marked '>'");
  });

  test('only the percentiles in the overflow bucket are marked', () => {
    const lookNs = [
      ...Array.from({ length: 98 }, () => 1_000_000),
      70_000_000_000,
      80_000_000_000,
    ];
    const look = lineStarting(
      aggregateLines(aggregateOf({ lookNs })),
      '  look',
    );

    expect(look).toContain('p99 >60000.0');
    expect(look).not.toContain('p50 >');
    expect(look).not.toContain('p95 >');
    expect(look).toContain('max 80000.0  overflow 2');
  });

  test('the summary and the event windows mark the lower bound too', () => {
    const aggregate = aggregateOf({
      lookNs: [70_000_000_000],
      eventNs: [70_000_000_000],
    });
    const summary = buildSummary(aggregate, CONFIG);
    const windows: string[] = [];
    printEventWindows(
      aggregate.events.eventWindows,
      aggregate.measuredFromMs,
      (line) => windows.push(line),
    );

    expect(summary).toContain('look p50/p95 >60000.0/>60000.0 ms');
    expect(summary).toContain('room.say p50/p95 >60000.0/>60000.0 ms');
    expect(windows[2]).toEndWith('>60000.0  >60000.0  >60000.0  70000.0');
  });
});

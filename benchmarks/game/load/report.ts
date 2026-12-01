import {
  integerText,
  millisecondsText,
  throughputText,
  write,
} from '../support.ts';
import type { PidTraceReport, ResourceReport } from './resources.ts';
import type { ServerStatsRead } from './server-stats.ts';
import type { MainConfig } from './support.ts';
import {
  COMMAND_NAMES,
  EVENT_WINDOW_MS,
  Histogram,
  maxEventWindowIndex,
  mixText,
} from './support.ts';
import type {
  CommandName,
  LatencySummary,
  LoadResultJson,
  Percentile,
} from './support.ts';

/**
 * Result aggregation and console reporting. Command histograms are merged
 * bucket-by-bucket across generator processes; the printed percentiles are
 * bucket upper bounds, or `>`-marked lower bounds in the overflow bucket (see
 * `support.ts`), never raw samples.
 */

export interface AggregateCommand {
  count: number;
  errors: number;
  readonly histogram: Histogram;
}

export interface AggregateEventWindow {
  readonly index: number;
  readonly fromMs: number;
  readonly untilMs: number;
  readonly histogram: Histogram;
}

export interface AggregateEvents {
  saysAttempted: number;
  saysSent: number;
  saysFailed: number;
  received: number;
  gaps: number;
  duplicates: number;
  staleRoom: number;
  lateEpoch: number;
  unparsed: number;
  readonly histogram: Histogram;
  eventWindows: readonly AggregateEventWindow[];
}

export interface Aggregate {
  generators: number;
  clients: number;
  senders: number;
  measuredFromMs: number;
  measuredUntilMs: number;
  readonly commands: Record<CommandName, AggregateCommand>;
  readonly events: AggregateEvents;
  readonly errors: Record<string, number>;
  readonly rooms: Record<string, number>;
}

export function aggregateResults(
  results: readonly LoadResultJson[],
): Aggregate {
  const commands: Record<CommandName, AggregateCommand> = {
    look: { count: 0, errors: 0, histogram: new Histogram() },
    who: { count: 0, errors: 0, histogram: new Histogram() },
    move: { count: 0, errors: 0, histogram: new Histogram() },
    say: { count: 0, errors: 0, histogram: new Histogram() },
  };
  const events: AggregateEvents = {
    saysAttempted: 0,
    saysSent: 0,
    saysFailed: 0,
    received: 0,
    gaps: 0,
    duplicates: 0,
    staleRoom: 0,
    lateEpoch: 0,
    unparsed: 0,
    histogram: new Histogram(),
    eventWindows: [],
  };
  const aggregate: Aggregate = {
    generators: 0,
    clients: 0,
    senders: 0,
    measuredFromMs: Number.POSITIVE_INFINITY,
    measuredUntilMs: Number.NEGATIVE_INFINITY,
    commands,
    events,
    errors: {},
    rooms: {},
  };
  const eventWindows = new Map<number, AggregateEventWindow>();
  for (const result of results) {
    aggregate.generators += 1;
    aggregate.clients += result.clients;
    aggregate.senders += result.senders;
    aggregate.measuredFromMs = Math.min(
      aggregate.measuredFromMs,
      result.measuredFromMs,
    );
    aggregate.measuredUntilMs = Math.max(
      aggregate.measuredUntilMs,
      result.measuredUntilMs,
    );
    for (const command of COMMAND_NAMES) {
      const bucket = commands[command];
      const part = result.commands[command];
      bucket.count += part.count;
      bucket.errors += part.errors;
      bucket.histogram.mergeJson(part.histogram);
    }
    const partEvents = result.events;
    events.saysAttempted += partEvents.saysAttempted;
    events.saysSent += partEvents.saysSent;
    events.saysFailed += partEvents.saysFailed;
    events.received += partEvents.received;
    events.gaps += partEvents.gaps;
    events.duplicates += partEvents.duplicates;
    events.staleRoom += partEvents.staleRoom;
    events.lateEpoch += partEvents.lateEpoch;
    events.unparsed += partEvents.unparsed;
    events.histogram.mergeJson(partEvents.histogram);
    const maximum = maxEventWindowIndex(
      result.measuredFromMs,
      result.measuredUntilMs,
    );
    let windowSamples = 0;
    for (const part of partEvents.windows) {
      if (part.index > maximum) {
        throw new Error(
          `generator ${result.generator} event window ${part.index} exceeds its measurement window (max ${maximum})`,
        );
      }
      const expectedFromMs =
        result.measuredFromMs + part.index * EVENT_WINDOW_MS;
      const expectedUntilMs = expectedFromMs + EVENT_WINDOW_MS;
      if (part.fromMs !== expectedFromMs || part.untilMs !== expectedUntilMs) {
        throw new Error(
          `generator ${result.generator} event window ${part.index} spans ${part.fromMs}-${part.untilMs} ms, expected ${expectedFromMs}-${expectedUntilMs} ms from its measurement start`,
        );
      }
      windowSamples += part.histogram.count;
      const known = eventWindows.get(part.index);
      if (known === undefined) {
        const histogram = new Histogram();
        histogram.mergeJson(part.histogram);
        eventWindows.set(part.index, {
          index: part.index,
          fromMs: part.fromMs,
          untilMs: part.untilMs,
          histogram,
        });
      } else {
        if (known.fromMs !== part.fromMs || known.untilMs !== part.untilMs) {
          throw new Error(
            `event window ${part.index} boundaries differ across generators (${known.fromMs}-${known.untilMs} vs ${part.fromMs}-${part.untilMs} ms)`,
          );
        }
        known.histogram.mergeJson(part.histogram);
      }
    }
    if (windowSamples !== partEvents.received) {
      throw new Error(
        `generator ${result.generator} event windows hold ${windowSamples} samples but it reported ${partEvents.received} received events`,
      );
    }
    for (const [code, count] of Object.entries(result.errors)) {
      aggregate.errors[code] = (aggregate.errors[code] ?? 0) + count;
    }
    for (const [room, count] of Object.entries(result.rooms)) {
      aggregate.rooms[room] = (aggregate.rooms[room] ?? 0) + count;
    }
  }
  if (
    !Number.isFinite(aggregate.measuredFromMs) ||
    !Number.isFinite(aggregate.measuredUntilMs)
  ) {
    throw new Error('no generator reported a measurement window');
  }
  let maxIndex = -1;
  for (const index of eventWindows.keys()) {
    maxIndex = Math.max(maxIndex, index);
  }
  // Fill every window from the measurement start to the last window that
  // has a sample, so a quiet 5-minute span still occupies its row.
  const windows: AggregateEventWindow[] = [];
  for (let index = 0; index <= maxIndex; index += 1) {
    const fromMs = aggregate.measuredFromMs + index * EVENT_WINDOW_MS;
    const untilMs = fromMs + EVENT_WINDOW_MS;
    const known = eventWindows.get(index);
    if (known === undefined) {
      windows.push({ index, fromMs, untilMs, histogram: new Histogram() });
      continue;
    }
    if (known.fromMs !== fromMs || known.untilMs !== untilMs) {
      throw new Error(
        `event window ${index} boundaries ${known.fromMs}-${known.untilMs} ms do not align with the union measurement start ${aggregate.measuredFromMs} ms`,
      );
    }
    windows.push(known);
  }
  events.eventWindows = windows;
  return aggregate;
}

function successCount(aggregate: Aggregate): number {
  return COMMAND_NAMES.reduce(
    (sum, command) => sum + aggregate.commands[command].count,
    0,
  );
}

function errorCount(counts: Readonly<Record<string, number>>): number {
  return Object.values(counts).reduce((sum, value) => sum + value, 0);
}

// An empty histogram summarizes to zeros, which would read as instant replies.
const NO_SAMPLES = 'no samples';

function percentileText(percentile: Percentile): string {
  const value = millisecondsText(percentile.ns);
  return percentile.lowerBound ? `>${value}` : value;
}

function histogramLatencyText(summary: LatencySummary): string {
  if (summary.count === 0) {
    return NO_SAMPLES;
  }
  const overflow =
    summary.overflow === 0 ? '' : `  overflow ${integerText(summary.overflow)}`;
  return `min ${millisecondsText(summary.minNs)}  p50 ${percentileText(summary.p50)}  p95 ${percentileText(summary.p95)}  p99 ${percentileText(summary.p99)}  max ${millisecondsText(summary.maxNs)}${overflow}`;
}

export function printPerGenerator(results: readonly LoadResultJson[]): void {
  write('\ngenerators (setup and measurement window per process):');
  for (const result of results) {
    const successes = COMMAND_NAMES.reduce(
      (sum, command) => sum + result.commands[command].count,
      0,
    );
    write(
      `  ${result.generator}: clients ${integerText(result.clients)} (senders ${integerText(result.senders)}, listeners ${integerText(result.clients - result.senders)}), setup ${(result.setupMs / 1000).toFixed(2)} s, window ${((result.measuredUntilMs - result.measuredFromMs) / 1000).toFixed(2)} s, ops ${integerText(successes)}, errors ${integerText(errorCount(result.errors))}`,
    );
  }
}

export function printAggregate(
  aggregate: Aggregate,
  config: MainConfig,
  emit: (line: string) => void = write,
): void {
  const windowMs = aggregate.measuredUntilMs - aggregate.measuredFromMs;
  const windowNs = windowMs * 1e6;
  const successes = successCount(aggregate);
  const totalErrors = errorCount(aggregate.errors);

  emit(
    `\nresults (senders ${integerText(aggregate.senders)}, listeners ${integerText(aggregate.clients - aggregate.senders)}, warmup excluded, union measurement window ${(windowMs / 1000).toFixed(2)} s):`,
  );
  emit(
    `  successful ops ${integerText(successes)}, ${throughputText(successes, windowNs)}, errors ${integerText(totalErrors)}`,
  );
  for (const command of COMMAND_NAMES) {
    const bucket = aggregate.commands[command];
    const summary = bucket.histogram.summary();
    emit(
      `  ${command.padEnd(4)}  n ${integerText(summary.count)}  errors ${integerText(bucket.errors)}  latency ms: ${histogramLatencyText(summary)}`,
    );
  }

  const events = aggregate.events;
  const eventSummary = events.histogram.summary();
  // Successful responses are the confirmable broadcast set, so they are the
  // delivery denominator; a timed-out attempt may also have been broadcast, so
  // deliveries/say can exceed 1.
  const perSay =
    events.saysSent === 0
      ? 'n/a'
      : (events.received / events.saysSent).toFixed(1);
  emit(
    `  room.say  attempted ${integerText(events.saysAttempted)}  sent ${integerText(events.saysSent)}  failed ${integerText(events.saysFailed)}  received ${integerText(events.received)}  deliveries/say ${perSay}  latency ms: ${histogramLatencyText(eventSummary)}`,
  );
  emit(
    `  event checks: within-epoch gaps ${integerText(events.gaps)}, duplicates ${integerText(events.duplicates)} (a retried timed-out say, ambiguous with double delivery, not loss), receiver-moved ${integerText(events.staleRoom)}, late-epoch ${integerText(events.lateEpoch)}, unparsed ${integerText(events.unparsed)}`,
  );
  printEventWindows(events.eventWindows, aggregate.measuredFromMs, emit);

  const queueFull = aggregate.errors.FRAMEWORK_QUEUE_FULL ?? 0;
  const timeouts = aggregate.errors.CLIENT_TIMEOUT ?? 0;
  const dropText =
    events.gaps === 0
      ? 'no event drops detected (no within-epoch sequence gaps)'
      : `${integerText(events.gaps)} event gaps (drops detected)`;
  emit(
    `  stress: queue-full ${integerText(queueFull)}, client timeouts ${integerText(timeouts)}; ${dropText}`,
  );

  const codes = Object.entries(aggregate.errors).toSorted(
    (left, right) => right[1] - left[1],
  );
  emit(
    `  errors by code: ${codes.length === 0 ? 'none' : codes.map(([code, count]) => `${code} ${integerText(count)}`).join(', ')}`,
  );
  const rooms = Object.entries(aggregate.rooms).toSorted(
    (left, right) => right[1] - left[1],
  );
  emit(
    `  final rooms: ${rooms.length === 0 ? 'none' : rooms.map(([room, count]) => `${room} ${integerText(count)}`).join(', ')}`,
  );
  emit(
    `  latency percentiles are histogram bucket upper bounds (5% relative width), or a lower bound marked '>' for a rank above the 60 s top edge; room.say times use Date.now (1 ms resolution); mix ${mixText(config.shared.mix)}`,
  );
}

function windowLatencyText(summary: LatencySummary): string {
  return summary.count === 0
    ? 'n/a'
    : `${percentileText(summary.p50)}  ${percentileText(summary.p95)}  ${percentileText(summary.p99)}  ${millisecondsText(summary.maxNs)}`;
}

export function printEventWindows(
  eventWindows: readonly AggregateEventWindow[],
  measuredFromMs: number,
  emit: (line: string) => void = write,
): void {
  if (eventWindows.length === 0) {
    emit('  event latency windows: no room.say samples');
    return;
  }
  emit(
    '  event latency by fixed 5-minute window (room.say, token send time offset from measurement start):',
  );
  emit(
    '    window  start ms        end ms          offset s        n      p50     p95     p99     max  (ms)',
  );
  for (const window of eventWindows) {
    const summary = window.histogram.summary();
    const offsetFrom = (window.fromMs - measuredFromMs) / 1000;
    const offsetUntil = (window.untilMs - measuredFromMs) / 1000;
    emit(
      `    ${String(window.index).padStart(6)}  ${String(window.fromMs).padEnd(15)} ${String(window.untilMs).padEnd(15)} ${`${offsetFrom.toFixed(1)}-${offsetUntil.toFixed(1)}`.padEnd(15)} ${integerText(summary.count).padStart(9)}  ${windowLatencyText(summary)}`,
    );
  }
}

function bytesText(bytes: number): string {
  const mib = 1024 * 1024;
  return bytes >= mib
    ? `${(bytes / mib).toFixed(1)} MB`
    : bytes >= 1024
      ? `${(bytes / 1024).toFixed(1)} KB`
      : `${bytes} B`;
}

export function printServerStats(
  read: ServerStatsRead,
  senderSessions: number,
  emit: (line: string) => void = write,
): void {
  if (!read.ok) {
    emit(`\nserver ipc/handler stats: unavailable (${read.reason})`);
    return;
  }
  const { ipc, handler } = read.stats;
  const histogram = new Histogram();
  histogram.mergeJson(handler.durationNs);
  const summary = histogram.summary();
  emit(
    `\nserver ipc/handler stats (benchmark-local counting channel, pid ${read.stats.pid}):`,
  );
  emit(
    `  ipc frames: outbound ${integerText(ipc.outboundFrames)} (${bytesText(ipc.outboundBytes)}), inbound ${integerText(ipc.inboundFrames)} (${bytesText(ipc.inboundBytes)})`,
  );
  emit(
    `  handler for ${integerText(senderSessions)} sender session(s), whole process lifetime: completed ${integerText(handler.completed)}, failed ${integerText(handler.failed)}, duration ms (Server's integer-ms log field, bucket upper bounds): ${histogramLatencyText(summary)}`,
  );
}

function pidTraceText(trace: PidTraceReport): string {
  const rssPeak =
    trace.peakRssKb === undefined
      ? 'n/a'
      : `${(trace.peakRssKb / 1024).toFixed(1)} MB`;
  const rssLast =
    trace.lastRssKb === undefined
      ? 'n/a'
      : `${(trace.lastRssKb / 1024).toFixed(1)} MB`;
  const fdsPeak =
    trace.peakFds === undefined ? 'n/a' : integerText(trace.peakFds);
  const fdsLast =
    trace.lastFds === undefined ? 'n/a' : integerText(trace.lastFds);
  return `${trace.label}: rss peak ${rssPeak}, last ${rssLast}; fds peak ${fdsPeak}, last ${fdsLast}; samples ${integerText(trace.samples)}, misses ${integerText(trace.misses)}`;
}

export function printResources(report: ResourceReport): void {
  if (!report.supported) {
    write('resources: skipped (RSS/fd sampling reads /proc on Linux only)');
    return;
  }
  write('resources (1 s /proc samples, peak / last):');
  if (report.portalPid === undefined) {
    write('  portal: not spawned (LOAD_URL); RSS/fd skipped');
    write('  server: not sampled with an external Portal');
    return;
  }
  write(`  ${pidTraceText(report.portal)}`);
  if (!report.serverSeen || report.serverPid === undefined) {
    write(
      '  server: no "server process ready" pid in the Portal log; RSS/fd skipped',
    );
  } else {
    write(`  ${pidTraceText(report.server)} (pid ${report.serverPid})`);
  }
}

function medianAndTailText(summary: LatencySummary): string {
  return summary.count === 0
    ? NO_SAMPLES
    : `${percentileText(summary.p50)}/${percentileText(summary.p95)} ms`;
}

export function buildSummary(aggregate: Aggregate, config: MainConfig): string {
  const windowMs = aggregate.measuredUntilMs - aggregate.measuredFromMs;
  const successes = successCount(aggregate);
  const look = aggregate.commands.look.histogram.summary();
  const move = aggregate.commands.move.histogram.summary();
  const say = aggregate.commands.say.histogram.summary();
  const event = aggregate.events.histogram.summary();
  const drops =
    aggregate.events.gaps === 0
      ? 'no event drops detected (sequence gaps 0)'
      : `${integerText(aggregate.events.gaps)} event gaps`;
  return `summary: ${integerText(config.clients)} clients (${integerText(config.senders)} senders, ${integerText(config.clients - config.senders)} listeners), ${config.shared.mode}, ${integerText(successes)} successful ops in ${(windowMs / 1000).toFixed(1)} s = ${throughputText(successes, windowMs * 1e6)}; look p50/p95 ${medianAndTailText(look)}; move p50/p95 ${medianAndTailText(move)}; say p50/p95 ${medianAndTailText(say)}; room.say p50/p95 ${medianAndTailText(event)}; errors ${integerText(errorCount(aggregate.errors))}; ${drops}; numbers are observations, not assertions`;
}

import type { LogFields, Logger } from '../logging/types.ts';
import type { ServerEventTarget } from '../shared/events.ts';

/**
 * After this much log silence, the next drop is reported at once. Without it a
 * low-rate stream — a room broadcasting to players who are offline — would stay
 * quiet as its cumulative count grows, because the doubling rule only asks for
 * rarer lines the longer it runs.
 *
 * It is also the longest a folded drop waits for its line: a stream that stops
 * between doubling points sends no later drop to carry its tail, so a sweep
 * writes it instead.
 */
const QUIET_RESET_MS = 60_000;

/**
 * Buckets held at once. One bucket per (reason, target kind, id) keeps a line's
 * `connectionId`/`sessionId` truthful, so the table is bounded by
 * distinct targets rather than by drop count — and `emitToSession` accepts any
 * id, so it needs a cap of its own. 4096 covers a room-sized fan-out with room
 * to spare while staying a few hundred KiB of state.
 *
 * Evicting a bucket flushes whatever it still holds and never silences its
 * target: the next drop starts a new bucket and is reported at once, exactly as
 * the target's first drop was. The cap bounds memory, not line count; a
 * deployment whose distinct dropping targets exceed it can still see a line per
 * drop for the churning targets. That residual is deliberate — merging targets
 * to save lines would mean writing a `connectionId` that is not the drop's own.
 */
const MAX_BUCKETS = 4096;

/**
 * One target's drop accounting. `dropped` is cumulative for the bucket's whole
 * life, so a line's `count` is the difference from the previous line;
 * `logged` remembers where the last line stopped and `loggedAt` when it was
 * written. `first` is the batch's first drop, kept so a folded line names the
 * event that started the batch instead of whichever one happened to be last.
 */
interface DropBucket {
  dropped: number;
  logged: number;
  loggedAt: number;
  first: LogFields;
  /** Last drop seen, used for eviction order; quiet reset uses `loggedAt`. */
  seenAt: number;
}

/**
 * Aggregates `EVENT_DROPPED` per reason, target kind and id.
 *
 * A missing target or a closed connection can recur at emission rate when a
 * room keeps broadcasting to Sessions nobody holds, so one line per drop turns
 * the diagnostic channel into a second unbounded stream — the exact pressure
 * the event bounds exist to relieve. With a synchronous sink it is worse than
 * unbounded output: it blocks the event loop. The first drop of a bucket is
 * therefore written at once, and later ones fold into a line each time the
 * cumulative count doubles: the line count follows log2(drops) while `count`
 * and `droppedTotal` keep every drop visible. A batch still folded when the
 * drops stop is written by a sweep within `QUIET_RESET_MS`, or by `close` at
 * shutdown, so the logged counts add up to every drop.
 *
 * A folded line keeps the batch's first `eventId` and `event` (the "which event
 * was dropped" answer) and adds `count` — how many drops this line stands for —
 * and `droppedTotal` — the bucket's running total. Without the first-event
 * fields a folded line would name no event at all; with the last one it would
 * attribute the whole batch to a single event id.
 *
 * Aggregation is logging only. The disconnect an overflow causes is one
 * `EVENT_BACKLOG_DISCONNECTED` line and does not go through this log;
 * the frames still queued on the closed connection do, because each of them is
 * an unwritten event whose loss the operator has to see. Their count is bounded
 * by the queue bound, so the aggregation turns them into a handful of lines.
 */
export class EventDropLog {
  private readonly logger: Logger;
  private readonly now: () => number;
  /**
   * Keyed by reason, target kind and id. Each hit moves its bucket to the tail,
   * so the head is the least recently used.
   */
  private readonly buckets = new Map<string, DropBucket>();
  /** Armed by a fold; when it fires, it writes every batch still folded. */
  private sweep: ReturnType<typeof setTimeout> | undefined;
  private closed = false;

  constructor(options: { logger: Logger; now?: () => number }) {
    this.logger = options.logger;
    this.now = options.now ?? Date.now;
  }

  /**
   * Records one drop and writes a line when this bucket's batch is due.
   * The key includes the target kind: Connection and Session ids live in
   * separate namespaces, even when their text is identical.
   */
  record(
    fields: LogFields,
    reason: string,
    targetKind: ServerEventTarget['kind'],
    targetId: string,
  ): void {
    const now = this.now();
    const bucket = this.bucketFor(bucketKey(reason, targetKind, targetId), now);
    if (bucket.dropped === bucket.logged) {
      bucket.first = fields;
    }
    bucket.dropped += 1;
    bucket.seenAt = now;
    const quiet = now - bucket.loggedAt >= QUIET_RESET_MS;
    // First line, then each doubling, then the first drop after log silence.
    // Unlogged drops do not restart that interval; they fold into `count`.
    if (
      !this.closed &&
      bucket.logged > 0 &&
      bucket.dropped < bucket.logged * 2 &&
      !quiet
    ) {
      this.armSweep();
      return;
    }
    this.flush(bucket, now);
  }

  /**
   * Writes every folded batch, for shutdown. A drop recorded later gets its
   * own line at once: no sweep runs after close, and with events no longer
   * accepted only work already in flight can still drop.
   */
  close(): void {
    this.closed = true;
    if (this.sweep !== undefined) {
      clearTimeout(this.sweep);
      this.sweep = undefined;
    }
    this.flushAll();
  }

  private armSweep(): void {
    if (this.sweep !== undefined) {
      return;
    }
    this.sweep = setTimeout(() => {
      this.sweep = undefined;
      this.flushAll();
    }, QUIET_RESET_MS);
    // A pending log line must not keep the process alive.
    this.sweep.unref();
  }

  private flushAll(): void {
    const now = this.now();
    for (const bucket of this.buckets.values()) {
      this.flush(bucket, now);
    }
  }

  private bucketFor(key: string, now: number): DropBucket {
    const existing = this.buckets.get(key);
    if (existing !== undefined) {
      // Re-inserting is what makes the key the most recently used one: a plain
      // `set` on a live key keeps its old position.
      this.buckets.delete(key);
      this.buckets.set(key, existing);
      return existing;
    }
    if (this.buckets.size >= MAX_BUCKETS) {
      this.evict(now);
    }
    const bucket: DropBucket = {
      dropped: 0,
      logged: 0,
      loggedAt: now,
      first: {},
      seenAt: now,
    };
    this.buckets.set(key, bucket);
    return bucket;
  }

  /** Writes one line covering every drop since this bucket's last line. */
  private flush(bucket: DropBucket, now: number): void {
    const count = bucket.dropped - bucket.logged;
    if (count === 0) {
      return;
    }
    this.logger.warn(
      { ...bucket.first, count, droppedTotal: bucket.dropped },
      'server event dropped',
    );
    bucket.logged = bucket.dropped;
    bucket.loggedAt = now;
  }

  /**
   * Makes room for one new bucket by removing the head of `buckets`, which the
   * Map's order makes the least recently used entry. That is also the first
   * drop-idle one: `seenAt` moves with each hit, so a bucket with no drops for
   * `QUIET_RESET_MS` can only sit at the front. One removal is all the caller
   * needs, so this is O(1) — no scan of the table. The bucket is flushed before
   * it goes, so eviction loses no drop from the log.
   */
  private evict(now: number): void {
    const head = this.buckets.entries().next();
    if (head.done) {
      return;
    }
    const [key, bucket] = head.value;
    this.flush(bucket, now);
    this.buckets.delete(key);
  }
}

/** Framework reasons and kinds contain no NUL; the final id is unrestricted. */
function bucketKey(
  reason: string,
  targetKind: ServerEventTarget['kind'],
  targetId: string,
): string {
  return `${reason}\u0000${targetKind}\u0000${targetId}`;
}

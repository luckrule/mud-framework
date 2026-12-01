import { describe, expect, test } from 'bun:test';

import type { IpcMessage } from '../../ipc/protocol.ts';
import type { BufferedServerEvent } from '../../shared/events.ts';
import {
  failureOf,
  flushTicks,
  harness,
  readyMessage,
  request,
  requestMessages,
  serverAt,
  started,
} from '../../testing/ipc-executor.ts';
import type { Harness } from '../../testing/ipc-executor.ts';

const look: BufferedServerEvent = {
  targets: [{ kind: 'connection', connectionId: 'c1' }],
  event: 'room.description',
  payload: { text: 'a cave' },
};

const say: BufferedServerEvent = {
  targets: [
    { kind: 'session', sessionId: 's2' },
    { kind: 'session', sessionId: 's3' },
  ],
  event: 'room.say',
  payload: { text: 'hi' },
};

function successWith(
  requestId: string,
  result: unknown,
  events: readonly BufferedServerEvent[],
): IpcMessage {
  return { type: 'result', requestId, ok: true, result, events };
}

function eventDrops(h: Harness): Record<string, unknown>[] {
  return h.logs().filter((line) => line.code === 'EVENTS_DROPPED');
}

describe('IpcExecutor server events', () => {
  test('settles a success with the events its result carried', async () => {
    const h = harness();
    const server = await started(h);

    const outcome = h.executor.execute(request({ requestId: 'req-1' }));
    server.send(successWith('req-1', 'looked', [look, say]));

    expect(await outcome).toEqual({
      ok: true,
      result: 'looked',
      events: [look, say],
    });
    expect(eventDrops(h)).toEqual([]);
    await h.executor.close();
  });

  test('drops the events of a result arriving after the timeout, one line per result', async () => {
    const h = harness({ timeoutMs: 30 });
    const server = await started(h);

    const outcome = await h.executor.execute(request({ requestId: 'req-1' }));
    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    // The commit beat the cancel, so its result still arrives, events inside.
    server.send(successWith('req-1', 'too late', [look, say]));

    const dropped = eventDrops(h);
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      level: 'warn',
      msg: 'late result discarded with its events: request is no longer buffered',
      requestId: 'req-1',
      count: 2,
      reason: 'request-not-buffered',
    });
    expect(
      h.logs().filter((line) => line.msg === 'late result discarded'),
    ).toEqual([]);
    await h.executor.close();
  });

  test('drops the events of a result that beats a delayed deadline timer', async () => {
    const h = harness({ timeoutMs: 15 });
    const server = await started(h);

    const outcome = h.executor.execute(request({ requestId: 'req-1' }));
    // A blocked event loop: the deadline passes while its timer cannot run.
    Bun.sleepSync(40);
    server.send(successWith('req-1', 'late', [look]));

    expect(failureOf(await outcome).code).toBe('FRAMEWORK_TIMEOUT');
    const dropped = eventDrops(h);
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      requestId: 'req-1',
      count: 1,
      reason: 'deadline-expired',
      msg: 'late result discarded with its events: deadline passed before the result arrived',
    });
    await h.executor.close();
  });

  test("drops a crashed process's stale result and events after the replay settled", async () => {
    const h = harness({ timeoutMs: 5000 });
    const first = await started(h);

    try {
      const outcome = h.executor.execute(request({ requestId: 'req-1' }));
      first.crash();
      await flushTicks();
      expect(h.servers).toHaveLength(2);
      const current = serverAt(h, 1);
      current.send(readyMessage());
      await flushTicks();
      expect(
        requestMessages(current).map((message) => message.requestId),
      ).toEqual(['req-1']);

      const fromCurrent = { ...look, payload: 'from the current process' };
      current.send(successWith('req-1', 'replayed', [fromCurrent]));
      expect(await outcome).toEqual({
        ok: true,
        result: 'replayed',
        events: [fromCurrent],
      });
      first.send(successWith('req-1', 'stale', [look, say]));

      const dropped = eventDrops(h);
      expect(dropped).toHaveLength(1);
      expect(dropped[0]).toMatchObject({
        requestId: 'req-1',
        count: 2,
        reason: 'request-not-buffered',
        msg: 'late result discarded with its events: request is no longer buffered',
      });
    } finally {
      await h.executor.close();
    }
  });

  test('a late result without events stays a debug line', async () => {
    const h = harness({ timeoutMs: 30 });
    const server = await started(h);

    const outcome = await h.executor.execute(request({ requestId: 'req-1' }));
    expect(failureOf(outcome).code).toBe('FRAMEWORK_TIMEOUT');
    server.send({ type: 'result', requestId: 'req-1', ok: true, result: 1 });

    expect(eventDrops(h)).toEqual([]);
    expect(
      h.logs().filter((line) => line.msg === 'late result discarded'),
    ).toMatchObject([{ level: 'debug', requestId: 'req-1' }]);
    await h.executor.close();
  });
});

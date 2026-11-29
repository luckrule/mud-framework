import { describe, expect, test } from 'bun:test';

import {
  flushMicrotasks,
  flushUntil,
  harness,
  serverAt,
  started,
} from '../../testing/ipc-executor.ts';
import { labelledServer, messagesTo } from './version-switch.support.ts';

describe('IpcExecutor switchTo ack wait', () => {
  test('caps the previous-server ack wait at the timer ceiling when arming', async () => {
    const realSetTimeout = globalThis.setTimeout;
    const delays: number[] = [];
    globalThis.setTimeout = ((handler: () => void, ms?: number) => {
      delays.push(ms ?? 0);
      return realSetTimeout(handler, ms);
    }) as unknown as typeof globalThis.setTimeout;
    try {
      const timeline: string[] = [];
      // `autoClose: false` is what makes the wait observable: a cooperative old
      // server acknowledges synchronously inside the shutdown send, and the
      // switch returns before it arms anything.
      const h = {
        ...harness({
          timeoutMs: 5000,
          shutdownTimeoutMs: 2 ** 31 - 1,
          startTimeoutMs: 500,
          autoClose: false,
          timeline,
          label: 'old',
        }),
        timeline,
      };
      const old = await started(h);

      const switching = h.executor.switchTo({
        spawn: () => labelledServer(h, 'new'),
      });
      // The replacement prepared, so the switch retires the old process and
      // arms the ack wait against a server that does not acknowledge.
      await flushUntil(() => timeline.includes('old:recv:shutdown'));
      await flushMicrotasks();

      // The option itself is legal input (construction accepts the ceiling),
      // but a delay past 2^31-1 must never reach the runtime: Bun clamps it to
      // 1ms, so the ack wait would end at once and kill a previous server that
      // was still draining its graceful shutdown.
      const overflow = delays.filter((ms) => ms > 2 ** 31 - 1);
      expect(overflow).toEqual([]);
      // The wait was armed, at the capped ceiling.
      expect(delays).toContain(2 ** 31 - 1);

      // Unwind: a late ack plus an exit lets the switch complete, and the close
      // below is unblocked the same way.
      old.send({ type: 'closed', reason: 'late ack' });
      old.crash(0);
      await switching;

      const replacement = serverAt(h, 1);
      const closing = h.executor.close();
      await flushUntil(() => messagesTo(replacement).includes('shutdown'));
      replacement.send({ type: 'closed', reason: 'close ack' });
      replacement.crash(0);
      await closing;
    } finally {
      globalThis.setTimeout = realSetTimeout;
    }
  });
});

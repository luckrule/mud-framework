import { describe, expect, jest, test } from 'bun:test';

import type { ServerExitStatus } from '../ipc/spawn-port.ts';
import { FakeServerProcess } from './fake-server-process.ts';
import { flushMicrotasks } from './ipc-messages.ts';

describe('FakeServerProcess stderr tail', () => {
  test('reports the exit status alone and fixes the tail when it exits', async () => {
    const lines = ['first'];
    const fake = new FakeServerProcess({
      autoCloseOnShutdown: false,
      stderrTail: lines,
    });
    const early = fake.handle.stderrTail?.();
    lines.push('second');
    fake.crash(1);
    const exit = await fake.handle.exited;
    // The test still owns the array; the spawn contract ends the tail at exit.
    lines.push('after exit');

    const status = { code: 1, signal: null, observed: true };
    const final = fake.handle.stderrTail?.();
    expect({
      exit,
      lastExit: fake.handle.lastExit(),
      early,
      final,
    }).toStrictEqual({
      exit: status,
      lastExit: status,
      early: ['first'],
      final: ['first', 'second'],
    });
    expect(Object.isFrozen(early)).toBe(true);
    expect(Object.isFrozen(final)).toBe(true);
  });

  test('with a drain, records the exit at once and fixes the tail when exited resolves', async () => {
    jest.useFakeTimers();
    try {
      const drainMs = 50;
      const lines = ['first'];
      const fake = new FakeServerProcess({
        autoCloseOnShutdown: false,
        closeChannelOnExit: true,
        stderrTail: lines,
        stderrDrainMs: drainMs,
      });
      const closes: string[] = [];
      fake.handle.channel.onClose((reason) => {
        closes.push(reason);
      });
      let exit: ServerExitStatus | undefined;
      void fake.handle.exited.then((status) => {
        exit = status;
        return undefined;
      });

      fake.crash(1);
      lines.push('drained');
      jest.advanceTimersByTime(drainMs - 1);
      await flushMicrotasks();
      const status = { code: 1, signal: null, observed: true };
      expect({
        lastExit: fake.handle.lastExit(),
        closes,
        exit,
        tail: fake.handle.stderrTail?.(),
      }).toStrictEqual({
        lastExit: status,
        closes: ['server process exited'],
        exit: undefined,
        tail: ['first', 'drained'],
      });

      jest.advanceTimersByTime(1);
      await flushMicrotasks();
      lines.push('after exit');
      const final = fake.handle.stderrTail?.();
      expect({ exit, final }).toStrictEqual({
        exit: status,
        final: ['first', 'drained'],
      });
      expect(Object.isFrozen(final)).toBe(true);
    } finally {
      jest.useRealTimers();
    }
  });
});

import { afterEach, beforeEach, describe, expect, jest, test } from 'bun:test';

import { GameClientError } from '../src/client-lib.ts';
import type { GameClient, GameEvent } from '../src/client-lib.ts';
import { emptyStats } from './clients.ts';
import { createRun } from './lifecycle.ts';
import type { RunningPortal } from './portal.ts';
import {
  drainCrossProbe,
  probeVersion,
  settleCrossProbe,
  startCrossSwitchProbe,
} from './probes.ts';
import { SerialQueue } from './support.ts';
import type { DrillClient, Run } from './types.ts';

/** Shorter than the say, as `PROBE_TIMEOUT_MS` is against `REQUEST_TIMEOUT_MS`. */
const EVENT_WAIT_MS = 5;
const SAY_TIMEOUT_MS = 30;
/** How long a switch request keeps the cross probe unawaited. */
const SWITCH_MS = 30;

interface ProbeCalls {
  readonly call?: () => Promise<unknown>;
  readonly nextEvent?: () => Promise<GameEvent>;
}

function rejectAfter(ms: number, error: Error): Promise<never> {
  return new Promise((_resolve, reject) => {
    setTimeout(() => {
      reject(error);
    }, ms);
  });
}

function eventWaitTimesOut(): Promise<never> {
  return rejectAfter(
    EVENT_WAIT_MS,
    new GameClientError('CLIENT_TIMEOUT', 'no matching event'),
  );
}

function drillClient(
  name: string,
  calls: ProbeCalls,
  queue = new SerialQueue(),
): DrillClient {
  const unexpected = (): Promise<never> =>
    Promise.reject(new Error(`${name}: unexpected client call`));
  // The probes use only these two methods; the socket behind them is not needed.
  const client = {
    call: calls.call ?? unexpected,
    nextEvent: calls.nextEvent ?? unexpected,
  } as unknown as GameClient;
  return {
    index: 0,
    name,
    client,
    stats: emptyStats(),
    queue,
    sessionId: `player:${name}`,
    room: 'smithy',
  };
}

function probeRun(): Run {
  const portal: RunningPortal = {
    url: 'ws://127.0.0.1:1/',
    controlUrl: 'http://127.0.0.1:1/switch',
    initialPid: process.pid,
    notePid: () => undefined,
    stop: () => Promise.reject(new Error('the probes never stop the Portal')),
    killNow: () => undefined,
  };
  return createRun('probe-test', 'unused', portal);
}

async function unhandledDuring(task: () => Promise<void>): Promise<unknown[]> {
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', onUnhandled);
  try {
    await task();
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
  return unhandled;
}

describe('hot-switch probes', () => {
  beforeEach(() => jest.useFakeTimers());
  afterEach(() => jest.useRealTimers());

  test('a version probe returns the say text its watcher observed', async () => {
    const run = probeRun();
    const anchor = drillClient('anchor', {
      call: () => Promise.resolve({ said: true }),
    });
    const said: GameEvent = {
      eventId: 'e1',
      event: 'room.say',
      payload: { from: 'anchor', text: 'hs-version-0' },
    };
    const watcher = drillClient('watcher', {
      nextEvent: () => Promise.resolve(said),
    });

    expect(
      await probeVersion(run, anchor, watcher, 'v1', 'version probe'),
    ).toBe('hs-version-0');
    expect(run.failures).toEqual([]);
  });

  test('a version probe whose event wait times out before its say does leaves no unhandled rejection', async () => {
    const run = probeRun();
    const saying = Promise.withResolvers<void>();
    const retrying = Promise.withResolvers<void>();
    let calls = 0;
    const anchor = drillClient('anchor', {
      call: () => {
        const outcome = rejectAfter(
          SAY_TIMEOUT_MS,
          new GameClientError('CLIENT_TIMEOUT', 'game.say timed out'),
        );
        calls += 1;
        (calls === 1 ? saying : retrying).resolve();
        return outcome;
      },
    });
    const watcher = drillClient('watcher', { nextEvent: eventWaitTimesOut });
    let text: string | undefined;

    const unhandled = await unhandledDuring(async () => {
      const probing = probeVersion(run, anchor, watcher, 'v1', 'version probe');
      await saying.promise;
      jest.advanceTimersByTime(SAY_TIMEOUT_MS);
      await retrying.promise;
      jest.advanceTimersByTime(SAY_TIMEOUT_MS);
      text = await probing;
    });

    expect(unhandled).toEqual([]);
    expect(text).toBe('');
    expect(run.failures.join('\n')).toContain('say "hs-version-0" failed');
  });

  test('a cross probe whose event wait times out during the switch records the miss', async () => {
    const run = probeRun();
    const anchor = drillClient('anchor', {
      call: () => Promise.resolve({ said: true }),
    });
    const watcher = drillClient('watcher', { nextEvent: eventWaitTimesOut });

    const unhandled = await unhandledDuring(async () => {
      const cross = startCrossSwitchProbe(run, anchor, watcher);
      jest.advanceTimersByTime(SWITCH_MS);
      await settleCrossProbe(run, cross, 'switch 1', 0, Infinity, 'v2');
    });

    expect(unhandled).toEqual([]);
    expect(run.failures.join('\n')).toContain(
      'switch 1: no room.say for the cross-switch probe',
    );
  });

  test('a cross probe whose say throws during the switch records the failure', async () => {
    const run = probeRun();
    // A broken queue makes the say itself reject instead of resolving false.
    const queue = {
      run: () => Promise.reject(new Error('say machinery failed')),
      idle: () => Promise.resolve(),
    } as unknown as SerialQueue;
    const anchor = drillClient('anchor', {}, queue);
    const watcher = drillClient('watcher', { nextEvent: eventWaitTimesOut });

    const unhandled = await unhandledDuring(async () => {
      const cross = startCrossSwitchProbe(run, anchor, watcher);
      jest.advanceTimersByTime(SWITCH_MS);
      await drainCrossProbe(cross);
    });

    expect(unhandled).toEqual([]);
    expect(run.failures.join('\n')).toContain('say machinery failed');
  });
});

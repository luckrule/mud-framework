import { describe, expect, test } from 'bun:test';

import { rejectionOf, withDeadline } from 'mud-framework-test-support';

import {
  measureRestart,
  restartProbe,
  restartReport,
  restartSection,
  serverReplaced,
} from './restart.ts';
import type { RestartProbe, RestartTarget, RestartTiming } from './restart.ts';

/** A clock that only moves when its `sleep` is called. */
function fakeTiming(): Required<RestartTiming> {
  let nowNs = 0;
  return {
    timeoutMs: 1000,
    pollIntervalMs: 25,
    exitCheckIntervalMs: 1,
    now: () => nowNs,
    sleep: (ms) => {
      nowNs += ms * 1e6;
      return Promise.resolve();
    },
  };
}

function probe(overrides: Partial<RestartProbe>): RestartProbe {
  return {
    kill: () => undefined,
    replaced: () => true,
    call: () => Promise.resolve(),
    ...overrides,
  };
}

function target(overrides: Partial<RestartTarget>): RestartTarget {
  return {
    pid: 42,
    kill: () => undefined,
    isAlive: () => true,
    portal: { liveServerPid: () => undefined },
    client: { call: () => Promise.resolve() },
    ...overrides,
  };
}

describe('restart recovery timing', () => {
  test('a reply sent before the killed Server is confirmed gone is not recovery', async () => {
    const timing = fakeTiming();
    const sentAtNs: number[] = [];
    const outcome = await measureRestart(
      probe({
        // The killed Server takes 100 ms to exit and answers until then.
        replaced: () => timing.now() >= 100e6,
        call: () => {
          sentAtNs.push(timing.now());
          return Promise.resolve();
        },
      }),
      timing,
    );

    expect(sentAtNs[0]).toBeGreaterThanOrEqual(100e6);
    expect(outcome).toEqual({
      kind: 'recovered',
      recoveryNs: 100e6,
      replacedNs: 100e6,
      attempts: 1,
    });
  });

  test('the exit is checked at its own finer interval, not the request poll interval', async () => {
    const timing = fakeTiming();
    const outcome = await measureRestart(
      probe({ replaced: () => timing.now() >= 3e6 }),
      timing,
    );

    expect(outcome).toEqual({
      kind: 'recovered',
      recoveryNs: 3e6,
      replacedNs: 3e6,
      attempts: 1,
    });
  });

  test('failed polls after the exit still count toward the time from the kill', async () => {
    let calls = 0;
    const outcome = await measureRestart(
      probe({
        call: () => {
          calls += 1;
          return calls < 3
            ? Promise.reject(new Error('restarting'))
            : Promise.resolve();
        },
      }),
      fakeTiming(),
    );

    expect(outcome).toMatchObject({
      kind: 'recovered',
      recoveryNs: 50e6,
      attempts: 3,
    });
  });

  test.each([30, 31])(
    'a reply %p ms after the kill misses a 30 ms deadline, though its request left in time',
    async (replyMs) => {
      const timing = { ...fakeTiming(), timeoutMs: 30 };
      const outcome = await measureRestart(
        probe({ call: () => timing.sleep(replyMs) }),
        timing,
      );

      expect(outcome).toEqual({
        kind: 'not-recovered',
        timeoutMs: 30,
        replacedNs: 0,
        attempts: 1,
      });
      expect(restartReport(outcome).failure).toBe(
        'server restart recovery not observed within 30 ms after SIGKILL: no game.look succeeded before the deadline',
      );
    },
  );

  test('a reply inside the deadline is still recovery', async () => {
    const timing = { ...fakeTiming(), timeoutMs: 30 };
    const outcome = await measureRestart(
      probe({ call: () => timing.sleep(29) }),
      timing,
    );

    expect(outcome).toEqual({
      kind: 'recovered',
      recoveryNs: 29e6,
      replacedNs: 0,
      attempts: 1,
    });
  });

  test('each request may only wait for the time left to the deadline', async () => {
    const timing = fakeTiming();
    const budgetsMs: number[] = [];
    const outcome = await measureRestart(
      probe({
        replaced: () => timing.now() >= 100e6,
        call: (budgetMs) => {
          budgetsMs.push(budgetMs);
          return Promise.reject(new Error('restarting'));
        },
      }),
      timing,
    );

    expect(budgetsMs).toEqual(
      Array.from({ length: 36 }, (_, index) => 900 - 25 * index),
    );
    expect(outcome).toMatchObject({ kind: 'not-recovered', attempts: 36 });
  });

  test('a kill without a successful reply in time fails the run', async () => {
    const outcome = await measureRestart(
      probe({ call: () => Promise.reject(new Error('CLIENT_TIMEOUT')) }),
      fakeTiming(),
    );

    expect(outcome).toMatchObject({ kind: 'not-recovered', attempts: 40 });
    expect(restartReport(outcome)).toEqual({
      summary: 'restart recovery not observed',
      failure:
        'server restart recovery not observed within 1000 ms after SIGKILL: no game.look succeeded before the deadline',
    });
  });

  test('a killed Server that is never confirmed gone fails the run even if it still answers', async () => {
    let calls = 0;
    const outcome = await measureRestart(
      probe({
        replaced: () => false,
        call: () => {
          calls += 1;
          return Promise.resolve();
        },
      }),
      fakeTiming(),
    );

    expect(calls).toBe(0);
    expect(outcome).toEqual({
      kind: 'not-recovered',
      timeoutMs: 1000,
      replacedNs: undefined,
      attempts: 0,
    });
    expect(restartReport(outcome).failure).toBe(
      'server restart recovery not observed within 1000 ms after SIGKILL: the killed Server was never confirmed gone and no replacement became ready',
    );
  });

  test('a kill that could not be sent fails the run instead of skipping', async () => {
    let calls = 0;
    const outcome = await measureRestart(
      probe({
        kill: () => {
          throw new Error('ESRCH');
        },
        call: () => {
          calls += 1;
          return Promise.resolve();
        },
      }),
      fakeTiming(),
    );

    expect(calls).toBe(0);
    expect(outcome).toEqual({ kind: 'kill-failed', error: 'ESRCH' });
    expect(restartReport(outcome)).toEqual({
      summary: 'restart recovery not measured (SIGKILL failed)',
      failure:
        'server restart recovery not measured: could not SIGKILL the Server: ESRCH',
    });
  });
});

describe('restart recovery report', () => {
  test('a missing Server pid is labelled as skipped', () => {
    expect(
      restartReport({
        kind: 'skipped',
        reason: 'no Server pid in the Portal log',
      }),
    ).toEqual({
      summary: 'restart recovery skipped (no Server pid in the Portal log)',
      failure: undefined,
    });
  });

  test('an external Portal keeps its skip label', () => {
    expect(
      restartReport({ kind: 'skipped', reason: 'external portal' }).summary,
    ).toBe('restart recovery skipped (external portal)');
  });

  test('an observed recovery reports its time and attempts', () => {
    expect(
      restartReport({
        kind: 'recovered',
        recoveryNs: 12_340_000,
        replacedNs: 1_000_000,
        attempts: 2,
      }),
    ).toEqual({
      summary: 'restart recovery 12.3 ms (2 attempts)',
      failure: undefined,
    });
  });
});

describe('restart recovery section', () => {
  const idleNote =
    'note: only idle recovery is measured; in-flight replay is covered by tests/integration, not by this benchmark';

  test('a recovery reports the confirmed replacement and the first reply', () => {
    expect(
      restartSection(
        {
          kind: 'recovered',
          recoveryNs: 12_340_000,
          replacedNs: 1_000_000,
          attempts: 2,
        },
        { pid: 42, timing: fakeTiming(), pidAlive: false },
      ),
    ).toEqual([
      'killed Server pid 42 with SIGKILL; exit or replacement confirmed 1.00 ms after kill (checked every 1 ms), then polled game.look every 25 ms; first successful look 12.3 ms after kill, 2 attempts',
      'killed pid 42: gone',
      idleNote,
    ]);
  });

  test('a missing recovery gives the same cause as the run failure', () => {
    const run = { pid: 42, timing: fakeTiming(), pidAlive: true };
    expect(
      restartSection(
        {
          kind: 'not-recovered',
          timeoutMs: 1000,
          replacedNs: 1_000_000,
          attempts: 40,
        },
        run,
      )[0],
    ).toBe(
      'killed Server pid 42 with SIGKILL; exit or replacement confirmed 1.00 ms after kill (checked every 1 ms), then polled game.look every 25 ms; recovery not observed within 1000 ms: no game.look succeeded before the deadline (40 attempts)',
    );
    expect(
      restartSection(
        {
          kind: 'not-recovered',
          timeoutMs: 1000,
          replacedNs: undefined,
          attempts: 0,
        },
        run,
      ),
    ).toEqual([
      'killed Server pid 42 with SIGKILL; recovery not observed within 1000 ms: the killed Server was never confirmed gone and no replacement became ready (0 attempts)',
      'killed pid 42: still alive',
      idleNote,
    ]);
  });

  test('a kill that could not be sent claims no kill or timeout', () => {
    expect(
      restartSection(
        { kind: 'kill-failed', error: 'ESRCH' },
        { pid: 42, timing: fakeTiming(), pidAlive: false },
      ),
    ).toEqual([
      'could not SIGKILL Server pid 42: ESRCH; recovery not measured',
    ]);
  });
});

describe('restart probe', () => {
  test('a request is abandoned once its budget runs out', async () => {
    const reply = Promise.withResolvers<never>();
    const call = restartProbe(
      target({ client: { call: () => reply.promise } }),
    ).call(5);

    const error = await rejectionOf(
      withDeadline(call, 1000, 'the probe request'),
    );
    expect(error.message).toBe('game.look within 5ms');
  });

  test('kills the Server pid with SIGKILL, checks that pid and the Portal, and sends game.look', async () => {
    const signals: unknown[] = [];
    const checkedPids: number[] = [];
    const methods: string[] = [];
    let livePid: number | undefined = 42;
    const restart = restartProbe(
      target({
        kill: (pid, signal) => {
          signals.push([pid, signal]);
        },
        isAlive: (pid) => {
          checkedPids.push(pid);
          return true;
        },
        portal: { liveServerPid: () => livePid },
        client: {
          call: (method) => {
            methods.push(method);
            return Promise.resolve('room');
          },
        },
      }),
    );

    restart.kill();
    expect(signals).toEqual([[42, 'SIGKILL']]);
    expect(restart.replaced()).toBe(false);
    livePid = 43;
    expect(restart.replaced()).toBe(true);
    expect(checkedPids).toEqual([42, 42]);
    expect(await restart.call(1000)).toBe('room');
    expect(methods).toEqual(['game.look']);
  });
});

describe('killed Server replacement', () => {
  test('needs the killed pid gone or a different Server ready', () => {
    const killedPid = 42;
    expect(
      serverReplaced({
        killedPid,
        killedAlive: true,
        liveServerPid: 42,
      }),
    ).toBe(false);
    expect(
      serverReplaced({
        killedPid,
        killedAlive: true,
        liveServerPid: undefined,
      }),
    ).toBe(false);
    expect(
      serverReplaced({
        killedPid,
        killedAlive: false,
        liveServerPid: undefined,
      }),
    ).toBe(true);
    expect(
      serverReplaced({
        killedPid,
        killedAlive: true,
        liveServerPid: 43,
      }),
    ).toBe(true);
  });
});

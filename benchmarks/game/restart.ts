import { sleep, withDeadline } from 'mud-framework-test-support';

import { messageOf } from '../../packages/core/src/shared/validation.ts';
import { integerText, millisecondsText } from './support.ts';
import type { PortalHandle } from './support.ts';

/** Side effects of the idle restart scenario, injectable for tests. */
export interface RestartProbe {
  /** Sends SIGKILL to the Server; throws when the signal cannot be sent. */
  kill(): void;
  /**
   * The killed Server has exited or a replacement is ready. Until then a reply
   * can still come from the killed Server, for a request it accepted before
   * the signal took effect.
   */
  replaced(): boolean;
  /**
   * One request on the connection that was bound before the kill. It may wait
   * at most `budgetMs`: the time left to the deadline, rounded up.
   */
  call(budgetMs: number): Promise<unknown>;
}

export interface RestartTiming {
  readonly timeoutMs: number;
  /** Pause after a failed request. */
  readonly pollIntervalMs: number;
  /**
   * Pause between exit checks. Finer than the request poll: the first request
   * waits for the check, so its granularity adds to the recovery time.
   */
  readonly exitCheckIntervalMs: number;
  /** Monotonic clock in nanoseconds. */
  readonly now?: () => number;
  readonly sleep?: (ms: number) => Promise<void>;
}

/** Times are measured from the kill. */
export type RestartMeasurement =
  | {
      readonly kind: 'recovered';
      readonly recoveryNs: number;
      readonly replacedNs: number;
      readonly attempts: number;
    }
  | {
      readonly kind: 'not-recovered';
      readonly timeoutMs: number;
      readonly replacedNs: number | undefined;
      readonly attempts: number;
    }
  | { readonly kind: 'kill-failed'; readonly error: string };

export type RestartOutcome =
  | RestartMeasurement
  | { readonly kind: 'skipped'; readonly reason: string };

export function serverReplaced(state: {
  readonly killedPid: number;
  readonly killedAlive: boolean;
  /** The newest Server pid in the Portal log, while that process is alive. */
  readonly liveServerPid: number | undefined;
}): boolean {
  return (
    !state.killedAlive ||
    (state.liveServerPid !== undefined &&
      state.liveServerPid !== state.killedPid)
  );
}

/** What a real run's probe acts on; injectable for tests. */
export interface RestartTarget {
  /** The Server's pid, not the Portal's. */
  readonly pid: number;
  kill(pid: number, signal: 'SIGKILL'): void;
  isAlive(pid: number): boolean;
  readonly portal: Pick<PortalHandle, 'liveServerPid'>;
  readonly client: { call(method: string): Promise<unknown> };
}

export function restartProbe(target: RestartTarget): RestartProbe {
  return {
    kill: () => {
      target.kill(target.pid, 'SIGKILL');
    },
    replaced: () =>
      serverReplaced({
        killedPid: target.pid,
        killedAlive: target.isAlive(target.pid),
        liveServerPid: target.portal.liveServerPid(),
      }),
    call: (budgetMs) =>
      withDeadline(target.client.call('game.look'), budgetMs, 'game.look'),
  };
}

/**
 * Requests are only sent once `replaced()` holds, so none reaches the killed
 * Server. A reply after the deadline is not recovery, even if its request left
 * before it.
 */
export async function measureRestart(
  probe: RestartProbe,
  timing: RestartTiming,
): Promise<RestartMeasurement> {
  const now = timing.now ?? (() => Bun.nanoseconds());
  const wait = timing.sleep ?? sleep;
  const killedAt = now();
  try {
    probe.kill();
  } catch (error) {
    return { kind: 'kill-failed', error: messageOf(error) };
  }

  const timeoutNs = timing.timeoutMs * 1e6;
  const notRecovered = (
    attempts: number,
    replacedNs: number | undefined,
  ): RestartMeasurement => ({
    kind: 'not-recovered',
    timeoutMs: timing.timeoutMs,
    replacedNs,
    attempts,
  });
  const poll = async (
    attempts: number,
    replacedNs: number | undefined,
  ): Promise<RestartMeasurement> => {
    const elapsedNs = now() - killedAt;
    if (elapsedNs >= timeoutNs) {
      return notRecovered(attempts, replacedNs);
    }
    const confirmedNs =
      replacedNs ?? (probe.replaced() ? now() - killedAt : undefined);
    if (confirmedNs === undefined) {
      await wait(timing.exitCheckIntervalMs);
      return poll(attempts, undefined);
    }
    try {
      await probe.call(Math.ceil((timeoutNs - elapsedNs) / 1e6));
      const recoveryNs = now() - killedAt;
      if (recoveryNs >= timeoutNs) {
        return notRecovered(attempts + 1, confirmedNs);
      }
      return {
        kind: 'recovered',
        recoveryNs,
        replacedNs: confirmedNs,
        attempts: attempts + 1,
      };
    } catch {
      // The Server is restarting; the next poll is the measurement.
    }
    await wait(timing.pollIntervalMs);
    return poll(attempts + 1, confirmedNs);
  };
  return poll(0, undefined);
}

export interface RestartReport {
  readonly summary: string;
  /** Fails the run: SIGKILL could not be sent, or no recovery followed. */
  readonly failure: string | undefined;
}

function attemptsText(attempts: number): string {
  return `${integerText(attempts)} ${attempts === 1 ? 'attempt' : 'attempts'}`;
}

function notRecoveredCause(replacedNs: number | undefined): string {
  return replacedNs === undefined
    ? 'the killed Server was never confirmed gone and no replacement became ready'
    : 'no game.look succeeded before the deadline';
}

export function restartReport(outcome: RestartOutcome): RestartReport {
  if (outcome.kind === 'recovered') {
    return {
      summary: `restart recovery ${millisecondsText(outcome.recoveryNs)} ms (${attemptsText(outcome.attempts)})`,
      failure: undefined,
    };
  }
  if (outcome.kind === 'not-recovered') {
    return {
      summary: 'restart recovery not observed',
      failure: `server restart recovery not observed within ${outcome.timeoutMs} ms after SIGKILL: ${notRecoveredCause(outcome.replacedNs)}`,
    };
  }
  if (outcome.kind === 'kill-failed') {
    // The pid was alive when looked up, so a signal that cannot reach it is a
    // broken run, unlike a missing pid, which skips.
    return {
      summary: 'restart recovery not measured (SIGKILL failed)',
      failure: `server restart recovery not measured: could not SIGKILL the Server: ${outcome.error}`,
    };
  }
  return {
    summary: `restart recovery skipped (${outcome.reason})`,
    failure: undefined,
  };
}

export function restartSection(
  outcome: RestartMeasurement,
  run: {
    readonly pid: number;
    readonly timing: RestartTiming;
    readonly pidAlive: boolean;
  },
): string[] {
  const { pid, timing } = run;
  if (outcome.kind === 'kill-failed') {
    return [
      `could not SIGKILL Server pid ${pid}: ${outcome.error}; recovery not measured`,
    ];
  }
  const polled =
    outcome.replacedNs === undefined
      ? ''
      : `; exit or replacement confirmed ${millisecondsText(outcome.replacedNs)} ms after kill (checked every ${timing.exitCheckIntervalMs} ms), then polled game.look every ${timing.pollIntervalMs} ms`;
  const result =
    outcome.kind === 'recovered'
      ? `first successful look ${millisecondsText(outcome.recoveryNs)} ms after kill, ${attemptsText(outcome.attempts)}`
      : `recovery not observed within ${outcome.timeoutMs} ms: ${notRecoveredCause(outcome.replacedNs)} (${attemptsText(outcome.attempts)})`;
  return [
    `killed Server pid ${pid} with SIGKILL${polled}; ${result}`,
    `killed pid ${pid}: ${run.pidAlive ? 'still alive' : 'gone'}`,
    'note: only idle recovery is measured; in-flight replay is covered by tests/integration, not by this benchmark',
  ];
}

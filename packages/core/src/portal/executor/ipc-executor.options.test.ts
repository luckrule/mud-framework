import { describe, expect, test } from 'bun:test';

import {
  closeBudget,
  DEFAULT_MAX_RESTART_BACKOFF_MS,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
} from '../../shared/budget.ts';
import { MAX_TIMER_DELAY_MS } from '../../shared/validation.ts';
import type { IpcExecutorOptions } from './ipc-executor-options.ts';
import { resolveMaxRestartBackoffMs } from './ipc-executor-options.ts';
import { IpcExecutor } from './ipc-executor.ts';

function executorWith(options: Partial<IpcExecutorOptions> = {}): IpcExecutor {
  return new IpcExecutor({
    spawn: () => {
      throw new Error('spawn must not be called while validating options');
    },
    timeoutMs: 1000,
    ...options,
  });
}

const timerOptions = [
  [
    'shutdownTimeoutMs',
    (value: unknown) => executorWith({ shutdownTimeoutMs: value as number }),
  ],
  [
    'stableResetMs',
    (value: unknown) => executorWith({ stableResetMs: value as number }),
  ],
] as const;

describe('IpcExecutor timeoutMs validation', () => {
  test.each([
    ['zero', 0],
    ['negative', -1],
    ['NaN', Number.NaN],
    ['Infinity', Number.POSITIVE_INFINITY],
    ['string', '20'],
  ] as const)('rejects %s at construction', (_case, value) => {
    expect(() => executorWith({ timeoutMs: value as number })).toThrow(
      /timeoutMs must be a positive finite number/,
    );
  });

  test('rejects a timeout above the largest setTimeout delay', () => {
    // Bun clamps a delay above 2^31-1 to 1ms: every request would time out at
    // once, and the derived stability window would inherit the same fate.
    expect(() => executorWith({ timeoutMs: MAX_TIMER_DELAY_MS + 1 })).toThrow(
      /timeoutMs must not exceed/,
    );
    expect(() => executorWith({ timeoutMs: Number.MAX_SAFE_INTEGER })).toThrow(
      /timeoutMs must not exceed/,
    );
  });

  test('accepts the largest setTimeout delay', () => {
    expect(() => executorWith({ timeoutMs: MAX_TIMER_DELAY_MS })).not.toThrow();
  });
});

describe('IpcExecutor startTimeoutMs validation', () => {
  test.each([
    ['zero', 0],
    ['negative', -1],
    ['NaN', Number.NaN],
    ['Infinity', Number.POSITIVE_INFINITY],
    ['string', '20'],
  ] as const)('rejects %s at construction', (_case, value) => {
    expect(() => executorWith({ startTimeoutMs: value as number })).toThrow(
      /startTimeoutMs must be a positive finite number/,
    );
  });

  test('rejects an explicit start timeout above the largest setTimeout delay', () => {
    // Bun clamps a timer delay above 2^31-1 to 1ms (SPEC 3.8): the readiness
    // watchdog would expire before the first handshake message could arrive.
    expect(() =>
      executorWith({ startTimeoutMs: MAX_TIMER_DELAY_MS + 1 }),
    ).toThrow(/startTimeoutMs must not exceed/);
    expect(() =>
      executorWith({ startTimeoutMs: Number.MAX_SAFE_INTEGER }),
    ).toThrow(/startTimeoutMs must not exceed/);
  });

  test('accepts the largest setTimeout delay as an explicit start timeout', () => {
    expect(() =>
      executorWith({ startTimeoutMs: MAX_TIMER_DELAY_MS }),
    ).not.toThrow();
  });

  test('rejects a derived start timeout above the largest setTimeout delay', () => {
    // The default is max(10s, restartBackoffMs * 10), so a large base pushes
    // the derived watchdog past the same ceiling.
    expect(() =>
      executorWith({
        restartBackoffMs: 3e8,
        maxRestartBackoffMs: MAX_TIMER_DELAY_MS,
      }),
    ).toThrow(/startTimeoutMs must not exceed/);
  });
});

describe.each(timerOptions)('IpcExecutor %s validation', (name, create) => {
  test.each([
    ['zero', 0, RangeError],
    ['negative', -1, RangeError],
    ['fractional', 1.5, RangeError],
    ['NaN', Number.NaN, RangeError],
    ['Infinity', Number.POSITIVE_INFINITY, RangeError],
    ['string', '20', TypeError],
    ['null', null, TypeError],
  ] as const)('rejects %s at construction', (_case, value, kind) => {
    expect(() => create(value)).toThrow(kind);
    expect(() => create(value)).toThrow(new RegExp(`${name} must be`));
  });

  test('accepts the smallest legal delay', () => {
    expect(() => create(1)).not.toThrow();
  });

  test('rejects a delay above the largest setTimeout delay', () => {
    expect(() => create(MAX_TIMER_DELAY_MS + 1)).toThrow(RangeError);
    expect(() => create(MAX_TIMER_DELAY_MS + 1)).toThrow(
      new RegExp(`${name} must not exceed`),
    );
  });

  test('accepts the largest setTimeout delay', () => {
    expect(() => create(MAX_TIMER_DELAY_MS)).not.toThrow();
  });
});

describe('IpcExecutor maxRestartBackoffMs validation', () => {
  test.each([
    ['zero', 0, RangeError],
    ['negative', -1, RangeError],
    ['fractional', 1.5, RangeError],
    ['NaN', Number.NaN, RangeError],
    ['Infinity', Number.POSITIVE_INFINITY, RangeError],
    ['string', '20', TypeError],
    ['null', null, TypeError],
  ] as const)('rejects %s at construction', (_case, value, kind) => {
    expect(() =>
      executorWith({ maxRestartBackoffMs: value as number }),
    ).toThrow(kind);
    expect(() =>
      executorWith({ maxRestartBackoffMs: value as number }),
    ).toThrow(/maxRestartBackoffMs must be/);
  });

  test('rejects a cap above the largest setTimeout delay', () => {
    expect(() =>
      executorWith({ maxRestartBackoffMs: MAX_TIMER_DELAY_MS + 1 }),
    ).toThrow(RangeError);
    expect(() =>
      executorWith({ maxRestartBackoffMs: Number.MAX_SAFE_INTEGER }),
    ).toThrow(RangeError);
    expect(() =>
      executorWith({ maxRestartBackoffMs: MAX_TIMER_DELAY_MS + 1 }),
    ).toThrow(/safe integer between 1 and .* \(2\^31-1\)/);
  });

  test('rejects a cap below the configured base', () => {
    expect(() =>
      executorWith({ restartBackoffMs: 100, maxRestartBackoffMs: 50 }),
    ).toThrow(RangeError);
    expect(() =>
      executorWith({ restartBackoffMs: 100, maxRestartBackoffMs: 50 }),
    ).toThrow(/maxRestartBackoffMs must be at least restartBackoffMs \(100\)/);
  });

  test('accepts a cap equal to the base and the smallest legal pair', () => {
    expect(() =>
      executorWith({ restartBackoffMs: 1, maxRestartBackoffMs: 1 }),
    ).not.toThrow();
  });

  test('accepts the largest setTimeout delay as a cap', () => {
    expect(() =>
      executorWith({ maxRestartBackoffMs: MAX_TIMER_DELAY_MS }),
    ).not.toThrow();
  });

  test('defaults to the historical 5000ms cap', () => {
    expect(resolveMaxRestartBackoffMs(undefined, 100)).toBe(
      DEFAULT_MAX_RESTART_BACKOFF_MS,
    );
    expect(resolveMaxRestartBackoffMs(6000, 6000)).toBe(6000);
    expect(() => resolveMaxRestartBackoffMs(undefined, 6000)).toThrow(
      /maxRestartBackoffMs must be at least restartBackoffMs \(6000\)/,
    );
    expect(() => executorWith({ restartBackoffMs: 6000 })).toThrow(
      /maxRestartBackoffMs must be at least restartBackoffMs \(6000\)/,
    );
    expect(() =>
      executorWith({
        restartBackoffMs: 6000,
        maxRestartBackoffMs: DEFAULT_MAX_RESTART_BACKOFF_MS,
      }),
    ).toThrow(/maxRestartBackoffMs must be at least restartBackoffMs \(6000\)/);
  });
});

describe('IpcExecutor timer option defaults', () => {
  test('keeps the documented defaults when neither option is set', () => {
    const executor = executorWith();
    expect(executor.closeBudgetMs).toBe(
      closeBudget(DEFAULT_SHUTDOWN_TIMEOUT_MS),
    );
  });
});

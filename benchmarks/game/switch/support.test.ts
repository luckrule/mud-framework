import { describe, expect, test } from 'bun:test';

import { rejectionOf, withDeadline } from 'mud-framework-test-support';

import {
  closeBudget,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
} from '../../../packages/core/src/shared/budget.ts';
import { portalStopBudgetMs } from '../support.ts';
import {
  parsePortalCloseBudgetMs,
  resolveExecutorCloseBudget,
} from './budget.ts';
import {
  phaseLine,
  phaseText,
  readSwitchConfig,
  requestSwitch,
  summarizePhase,
} from './support.ts';
import type { RequestSample, SwitchMarkers } from './support.ts';

const CONFIG_ENV_KEYS = [
  'SWITCH_CLIENTS',
  'SWITCH_INTERVAL_MS',
  'SWITCH_DURATION_SEC',
  'SWITCH_WARMUP_SEC',
  'REQUEST_TIMEOUT_MS',
  'SWITCH_EVENTS',
  'SWITCH_DATA_DIR',
  'SWITCH_KEEP',
  'SWITCH_URL',
  'SWITCH_CONTROL_URL',
] as const;

function withConfigEnv(
  values: Readonly<Record<string, string>>,
  run: () => void,
): void {
  const saved = CONFIG_ENV_KEYS.map((key) => [key, process.env[key]] as const);
  try {
    for (const key of CONFIG_ENV_KEYS) {
      delete process.env[key];
    }
    Object.assign(process.env, values);
    run();
  } finally {
    for (const [key, value] of saved) {
      if (value === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = value;
      }
    }
  }
}

describe('switch configuration timer limits', () => {
  test.each(['SWITCH_INTERVAL_MS', 'REQUEST_TIMEOUT_MS'])(
    '%s rejects a delay above the platform timer limit',
    (name) => {
      withConfigEnv({ [name]: '2147483648' }, () => {
        expect(() => readSwitchConfig()).toThrow(new RegExp(name));
      });
    },
  );

  test.each(['SWITCH_DURATION_SEC', 'SWITCH_WARMUP_SEC'])(
    '%s rejects a delay that exceeds the timer limit after conversion',
    (name) => {
      withConfigEnv(
        { SWITCH_DURATION_SEC: '2147483', [name]: '2147484' },
        () => {
          expect(() => readSwitchConfig()).toThrow(
            new RegExp(`${name}.*setTimeout`),
          );
        },
      );
    },
  );

  test('accepts timer boundaries without applying the timer cap to client counts', () => {
    withConfigEnv(
      {
        SWITCH_CLIENTS: '2147483648',
        SWITCH_INTERVAL_MS: '2147483647',
        REQUEST_TIMEOUT_MS: '2147483647',
        SWITCH_DURATION_SEC: '2147483',
        SWITCH_WARMUP_SEC: '2147482',
      },
      () => {
        expect(readSwitchConfig()).toMatchObject({
          clients: 2_147_483_648,
          intervalMs: 2_147_483_647,
          requestTimeoutMs: 2_147_483_647,
          durationSec: 2_147_483,
          warmupSec: 2_147_482,
        });
      },
    );
  });

  test.each([
    'SWITCH_INTERVAL_MS',
    'REQUEST_TIMEOUT_MS',
    'SWITCH_DURATION_SEC',
    'SWITCH_WARMUP_SEC',
  ])(
    '%s still rejects fractional, negative and non-finite configuration',
    (name) => {
      for (const raw of ['0.5', '-1', 'NaN', 'Infinity']) {
        withConfigEnv({ [name]: raw }, () => {
          expect(() => readSwitchConfig()).toThrow(new RegExp(name));
        });
      }
    },
  );

  test('only warmup allows zero and it must remain shorter than duration', () => {
    withConfigEnv({ SWITCH_WARMUP_SEC: '0' }, () => {
      expect(readSwitchConfig().warmupSec).toBe(0);
    });
    for (const name of [
      'SWITCH_INTERVAL_MS',
      'REQUEST_TIMEOUT_MS',
      'SWITCH_DURATION_SEC',
    ]) {
      withConfigEnv({ [name]: '0' }, () => {
        expect(() => readSwitchConfig()).toThrow(new RegExp(name));
      });
    }
    withConfigEnv(
      { SWITCH_DURATION_SEC: '2147483', SWITCH_WARMUP_SEC: '2147483' },
      () => {
        expect(() => readSwitchConfig()).toThrow(/must be less than/);
      },
    );
  });
});

describe('executor close budget from the Portal', () => {
  test('reads the live budget the Portal prints', () => {
    expect(
      parsePortalCloseBudgetMs('portal: executor close budget 23250 ms'),
    ).toBe(23_250);
    // A changed core budget must win over the snapshot, whatever its value.
    expect(
      parsePortalCloseBudgetMs('portal: executor close budget 31000 ms'),
    ).toBe(31_000);
  });

  test('ignores every other stdout line', () => {
    const lines = [
      'portal: listening on ws://127.0.0.1:1234/',
      'portal: control on http://127.0.0.1:1235/switch',
      '{"level":"info","msg":"server ready","pid":42}',
      'portal: executor close budget 23250ms',
      'portal: executor close budget  23250 ms',
      'portal: executor close budget 0 ms',
      'portal: executor close budget 23250.5 ms',
      'portal: executor close budget abc ms',
      '',
    ];
    for (const line of lines) {
      expect(parsePortalCloseBudgetMs(line)).toBeUndefined();
    }
  });

  test('uses the reported budget and only falls back when none arrived', () => {
    expect(resolveExecutorCloseBudget(23_250)).toEqual({
      closeBudgetMs: 23_250,
      reported: true,
    });
    expect(resolveExecutorCloseBudget(31_000)).toEqual({
      closeBudgetMs: 31_000,
      reported: true,
    });
    expect(resolveExecutorCloseBudget(undefined)).toEqual({
      closeBudgetMs: closeBudget(DEFAULT_SHUTDOWN_TIMEOUT_MS),
      reported: false,
    });
  });
});

test('the external stop budget covers the ADR-0004 bound', () => {
  // C=5000 (Portal config), E=closeBudget(5000)=23250, S=1000, margin=1000.
  expect(portalStopBudgetMs()).toBe(35_250);
});

describe('switch control request deadline', () => {
  test('a reply body that never ends is bounded and the request aborted', async () => {
    const aborted = Promise.withResolvers<void>();
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch(request) {
        request.signal.addEventListener('abort', () => {
          aborted.resolve();
        });
        // Headers and part of the body go out; the body never ends.
        return new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('{"ok":'));
            },
          }),
        );
      },
    });
    try {
      const error = await rejectionOf(
        withDeadline(
          requestSwitch(new URL('/switch', server.url).href, 50),
          2000,
          'requestSwitch to settle',
        ),
      );
      expect(error.message).toBe('POST /switch within 50ms');
      await withDeadline(aborted.promise, 2000, 'the request abort');
    } finally {
      await server.stop(true);
    }
  });

  test('a complete reply is parsed', async () => {
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => Response.json({ ok: true, durationNs: 1234 }),
    });
    try {
      expect(
        await requestSwitch(new URL('/switch', server.url).href, 1000),
      ).toEqual({ ok: true, durationNs: 1234, error: undefined });
    } finally {
      await server.stop(true);
    }
  });
});

const MARKERS: SwitchMarkers = {
  measureStartNs: 0,
  endNs: 1_000_000,
  triggerNs: 100,
  windowEndNs: 300,
};

/** A sample that overlaps the switch window. */
function sample(code: string | undefined, ok = false): RequestSample {
  return { client: 0, startNs: 150, endNs: 250, ok, code };
}

describe('switch phase timeout accounting', () => {
  test('FRAMEWORK_TIMEOUT is a timeout, not an ordinary failure', () => {
    const summary = summarizePhase(
      [
        sample(undefined, true),
        sample('CLIENT_TIMEOUT'),
        sample('FRAMEWORK_TIMEOUT'),
        sample('ROOM_FULL'),
        sample('INTERNAL_ERROR'),
      ],
      MARKERS,
      'window',
    );

    expect(summary.requests).toBe(5);
    expect(summary.ok).toBe(1);
    expect(summary.clientTimeouts).toBe(1);
    expect(summary.frameworkTimeouts).toBe(1);
    expect(summary.timeouts).toBe(2);
    expect(summary.failed).toBe(2);
  });

  test('CLIENT_TIMEOUT accounting is unchanged', () => {
    const summary = summarizePhase(
      [sample('CLIENT_TIMEOUT')],
      MARKERS,
      'window',
    );

    expect(summary.timeouts).toBe(1);
    expect(summary.clientTimeouts).toBe(1);
    expect(summary.frameworkTimeouts).toBe(0);
    expect(summary.failed).toBe(0);
    expect(summary.disconnected).toBe(0);
  });

  test('an ordinary business error still counts as failed', () => {
    const summary = summarizePhase([sample('ROOM_FULL')], MARKERS, 'window');

    expect(summary.failed).toBe(1);
    expect(summary.timeouts).toBe(0);
    expect(summary.clientTimeouts).toBe(0);
    expect(summary.frameworkTimeouts).toBe(0);
  });

  test('the phase line shows the timeout breakdown', () => {
    const summary = summarizePhase(
      [sample('FRAMEWORK_TIMEOUT')],
      MARKERS,
      'window',
    );
    const line = phaseLine('window', summary);

    expect(line).toMatch(/timeout\s+1 \(client 0, framework 1\)/);
    expect(line).not.toMatch(/timeout\s+0\s/);
  });
});

describe('switch phase successful-request latency', () => {
  const markers: SwitchMarkers = {
    measureStartNs: 0,
    endNs: 2_000_000_000,
    triggerNs: 100_000_000,
    windowEndNs: 1_000_000_000,
  };
  const samples: readonly RequestSample[] = [
    {
      client: 0,
      startNs: 200_000_000,
      endNs: 210_000_000,
      ok: true,
      code: undefined,
    },
    {
      client: 1,
      startNs: 200_000_000,
      endNs: 230_000_000,
      ok: true,
      code: undefined,
    },
    {
      client: 2,
      startNs: 200_000_000,
      endNs: 600_000_000,
      ok: false,
      code: 'ROOM_FULL',
    },
    {
      client: 3,
      startNs: 200_000_000,
      endNs: 700_000_000,
      ok: false,
      code: 'CLIENT_TIMEOUT',
    },
    {
      client: 4,
      startNs: 200_000_000,
      endNs: 800_000_000,
      ok: false,
      code: 'FRAMEWORK_TIMEOUT',
    },
    {
      client: 5,
      startNs: 200_000_000,
      endNs: 900_000_000,
      ok: false,
      code: 'CLIENT_CLOSED',
    },
  ];

  test('slower failures and timeouts never enter the latency distribution', () => {
    expect(summarizePhase(samples, markers, 'window')).toEqual({
      requests: 6,
      ok: 2,
      failed: 2,
      clientTimeouts: 1,
      frameworkTimeouts: 1,
      timeouts: 2,
      disconnected: 1,
      latency: {
        minNs: 10_000_000,
        p50Ns: 10_000_000,
        p95Ns: 30_000_000,
        p99Ns: 30_000_000,
        maxNs: 30_000_000,
      },
    });
  });

  test('no successful requests leave latency absent rather than zero', () => {
    const summary = summarizePhase(
      samples.filter((request) => !request.ok),
      markers,
      'window',
    );
    const line = phaseLine('window', summary);

    expect(summary).toEqual({
      requests: 4,
      ok: 0,
      failed: 2,
      clientTimeouts: 1,
      frameworkTimeouts: 1,
      timeouts: 2,
      disconnected: 1,
      latency: undefined,
    });
    expect(line).toContain('latency: no successful samples');
    expect(line).not.toContain('p50');
    expect(line).toMatch(
      /failed\s+2\s+timeout\s+2 \(client 1, framework 1\)\s+closed\s+1/,
    );
    expect(phaseText(summary)).toBe('no successful samples');
  });

  test('the phase line labels successful latency without hiding failures', () => {
    const summary = summarizePhase(samples, markers, 'window');
    const line = phaseLine('window', summary);

    expect(line).toContain('latency ms (successful requests only):');
    expect(line).toMatch(/requests\s+6\s+ok\s+2\s+failed\s+2/);
    expect(line).toMatch(/timeout\s+2 \(client 1, framework 1\)\s+closed\s+1/);
    expect(line).toContain('p50 10.0');
    expect(line).toContain('p99 30.0');
    expect(line).toContain('max 30.0');
  });

  test('the compact summary labels percentiles as successful-request latency', () => {
    const text = phaseText(summarizePhase(samples, markers, 'window'));

    expect(text).toContain('latency (successful requests only):');
    expect(text).toContain('p50 10.0');
    expect(text).toContain('p95 30.0');
    expect(text).toContain('p99 30.0');
    expect(text).toContain('max 30.0 ms');
  });
});

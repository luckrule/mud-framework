import { describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { withDeadline } from 'mud-framework-test-support';

import { cleanUp } from '../../examples/game-slice/hot-switch/lifecycle.ts';
import type {
  PortalProcessHandle,
  RunningPortal,
} from '../../examples/game-slice/hot-switch/portal.ts';
import {
  finishChild,
  readProcessOutput,
  SETTLE_TIMEOUT_MS,
  WORKSPACE,
} from './game-slice-hot-switch.lifecycle.support.ts';
import { realProcessTestTimeout } from './support/two-process-harness.ts';

describe('hot-switch drill lifecycle', () => {
  test.each(['unconfirmed', 'null exit code', 'survivor', 'throw'] as const)(
    'cleanup preserves data when stop reports %s',
    async (outcome) => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'drill-cleanup-'));
      let stops = 0;
      const portal: RunningPortal = {
        url: 'ws://127.0.0.1:1/',
        controlUrl: 'http://127.0.0.1:1/switch',
        initialPid: process.pid,
        notePid: () => undefined,
        killNow: () => undefined,
        stop: () => {
          stops += 1;
          if (outcome === 'throw') {
            return Promise.reject(new Error('stop failed'));
          }
          return Promise.resolve({
            exitCode:
              outcome === 'unconfirmed'
                ? undefined
                : outcome === 'null exit code'
                  ? null
                  : 0,
            forced: false,
            pids: [process.pid],
            survivors: outcome === 'survivor' ? [process.pid] : [],
          });
        },
      };
      try {
        const problems = await cleanUp({
          run: undefined,
          portal,
          dataDirectory,
        });
        expect(stops).toBe(1);
        expect(existsSync(dataDirectory)).toBe(true);
        expect(problems.join('\n')).toContain(`preserved ${dataDirectory}`);
      } finally {
        rmSync(dataDirectory, { recursive: true, force: true });
      }
    },
  );

  const UNREADY_FIXTURE_EXIT_TIMEOUT_MS = 1000;

  test(
    'cleanup preserves data before readiness if the spawned exit is unconfirmed',
    async () => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'drill-unready-'));
      const child = Bun.spawn({
        cmd: [process.execPath, '-e', 'setInterval(() => {}, 1000)'],
        stdin: 'ignore',
        stdout: 'pipe',
        stderr: 'inherit',
      });
      const spawned: PortalProcessHandle = {
        child,
        logPids: new Set(),
        ready: Promise.resolve({ url: '', controlUrl: '' }),
        pump: Promise.resolve(),
        killNow: () => child.kill('SIGKILL'),
        waitExited: () => Promise.resolve(false),
      };
      try {
        const problems = await cleanUp({
          run: undefined,
          portal: undefined,
          process: spawned,
          dataDirectory,
        });
        expect(existsSync(dataDirectory)).toBe(true);
        expect(problems.join('\n')).toContain(`preserved ${dataDirectory}`);
      } finally {
        if (child.exitCode === null) {
          child.kill('SIGKILL');
        }
        await withDeadline(
          child.exited,
          UNREADY_FIXTURE_EXIT_TIMEOUT_MS,
          'unready fixture exit',
        );
        rmSync(dataDirectory, { recursive: true, force: true });
      }
    },
    realProcessTestTimeout({
      waitsMs: [],
      cleanupMs: UNREADY_FIXTURE_EXIT_TIMEOUT_MS,
    }),
  );

  test.each(['unconfirmed', 'survivor', 'throw'] as const)(
    'abort preserves data when exit is %s',
    async (outcome) => {
      const dataDirectory = mkdtempSync(join(tmpdir(), 'drill-abort-'));
      const code = `
        const { abortNow } = await import(process.argv[1]);
        const outcome = process.argv[3];
        await abortNow({
          dataDirectory: process.argv[2],
          portal: () => undefined,
          process: () => ({
            logPids: new Set(outcome === 'survivor' ? [process.pid] : []),
            killNow: () => {},
            waitExited: () => outcome === 'throw'
              ? Promise.reject(new Error('exit observation failed'))
              : Promise.resolve(outcome === 'survivor'),
          }),
        }, 'test abort', 7);
      `;
      const deadline = Date.now() + SETTLE_TIMEOUT_MS;
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const child = Bun.spawn({
        cmd: [
          process.execPath,
          '-e',
          code,
          join(WORKSPACE, 'examples/game-slice/hot-switch/lifecycle.ts'),
          dataDirectory,
          outcome,
        ],
        stdout: 'ignore',
        stderr: 'pipe',
      });
      try {
        const stderr = readProcessOutput(child.stderr, deadline - Date.now(), {
          signal: output.signal,
        });
        pumps = Promise.allSettled([stderr]);
        expect(
          await withDeadline(
            child.exited,
            Math.max(1, deadline - Date.now()),
            'abort exit',
          ),
        ).toBe(7);
        expect(existsSync(dataDirectory)).toBe(true);
        expect(
          await withDeadline(
            stderr,
            Math.max(1, deadline - Date.now()),
            'abort stderr',
          ),
        ).toContain(`preserved ${dataDirectory}`);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await finishChild(child, output, pumps, {
          directory: dataDirectory,
          failure,
        });
      }
    },
    realProcessTestTimeout({
      waitsMs: [SETTLE_TIMEOUT_MS],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );
});

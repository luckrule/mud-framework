import { describe, expect, test } from 'bun:test';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { withDeadline } from 'mud-framework-test-support';

import {
  CLOSE_WAIT_MS,
  EXIT_TIMEOUT_MS,
  expectNoLifecycleLeftovers,
  finishChild,
  listeningPorts,
  logAfterStartup,
  DRILL,
  LOG_TRIGGER_TIMEOUT_MS,
  PORTAL,
  PORT_PROBE_TIMEOUT_MS,
  portOpen,
  PROCESS_DEADLINE_MS,
  portalAddresses,
  readProcessOutput,
  SETTLE_TIMEOUT_MS,
  TAG_NAME,
  taggedProcesses,
  tempDirs,
  TEMP_PREFIX,
} from './game-slice-hot-switch.lifecycle.support.ts';
import type { PortalAddresses } from './game-slice-hot-switch.lifecycle.support.ts';
import { realProcessTestTimeout } from './support/two-process-harness.ts';

describe('hot-switch drill lifecycle', () => {
  test(
    'SIGINT after published addresses releases a nonempty set of ports',
    async () => {
      const tag = `ready-sigint-${process.pid}-${Date.now()}`;
      const sandbox = mkdtempSync(join(tmpdir(), 'drill-ready-'));
      const dirsBefore = tempDirs(sandbox);
      const deadline = Date.now() + EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
      const output = new AbortController();
      const ready = Promise.withResolvers<void>();
      let stdout = '';
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const child = Bun.spawn({
        cmd: [process.execPath, 'run', DRILL],
        stdin: 'ignore',
        stdout: 'pipe',
        stderr: 'pipe',
        env: { ...process.env, TMPDIR: sandbox, [TAG_NAME]: tag },
      });
      try {
        const stdoutPump = readProcessOutput(
          child.stdout,
          deadline - Date.now(),
          {
            signal: output.signal,
            onText: (text) => {
              stdout += text;
              if (listeningPorts(stdout).length === 2) {
                ready.resolve();
              }
            },
          },
        );
        const stderrPump = readProcessOutput(
          child.stderr,
          deadline - Date.now(),
          { signal: output.signal },
        );
        pumps = Promise.allSettled([stdoutPump, stderrPump]);
        void stdoutPump.then(
          () => ready.reject(new Error('drill EOF before published addresses')),
          (error: unknown) => ready.reject(error),
        );
        await withDeadline(
          ready.promise,
          Math.max(1, deadline - Date.now()),
          'drill published addresses',
        );
        const ports = listeningPorts(stdout);
        expect(ports).toHaveLength(2);
        for (const port of ports) {
          expect(await portOpen(port)).toBe(true);
        }
        child.kill('SIGINT');
        expect(
          await withDeadline(
            child.exited,
            Math.max(1, deadline - Date.now()),
            'ready SIGINT exit',
          ),
        ).toBe(130);
        await withDeadline(
          stdoutPump,
          Math.max(1, deadline - Date.now()),
          'ready stdout',
        );
        expect(
          await withDeadline(
            stderrPump,
            Math.max(1, deadline - Date.now()),
            'ready stderr',
          ),
        ).toContain('interrupted by SIGINT');
        expect(taggedProcesses(tag)).toEqual([]);
        await expectNoLifecycleLeftovers(stdout, dirsBefore, tag, sandbox);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await finishChild(child, output, pumps, {
          tag,
          directory: sandbox,
          failure,
        });
      }
    },
    realProcessTestTimeout({
      // Two port checks precede SIGINT and two verify release after the shared
      // deadline; finishChild has its own settle bound.
      waitsMs: [PROCESS_DEADLINE_MS, 4 * PORT_PROBE_TIMEOUT_MS],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );

  test(
    'closing the Portal stdout stops it and its Server',
    async () => {
      const tag = `epipe-${process.pid}-${Date.now()}`;
      const sandbox = mkdtempSync(join(tmpdir(), 'portal-epipe-'));
      const dirsBefore = tempDirs(sandbox);
      const deadline = Date.now() + EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const child = Bun.spawn({
        cmd: [process.execPath, 'run', PORTAL],
        stdin: 'ignore',
        stdout: 'pipe',
        stderr: 'pipe',
        env: {
          ...process.env,
          TMPDIR: sandbox,
          [TAG_NAME]: tag,
          PORTAL_PORT: '0',
          GAME_SLICE_DATA_DIR: sandbox,
          GAME_SLICE_CONTROL: '1',
        },
      });
      try {
        const stderrPump = readProcessOutput(
          child.stderr,
          deadline - Date.now(),
          { signal: output.signal },
        );
        pumps = Promise.allSettled([stderrPump]);
        // Drop the read end before the listening line is written.
        await withDeadline(
          child.stdout.cancel(),
          Math.max(1, deadline - Date.now()),
          'Portal stdout cancel',
        );
        const code = await withDeadline(
          child.exited,
          Math.max(1, deadline - Date.now()),
          'closed stdout Portal exit',
        );
        const stderr = await withDeadline(
          stderrPump,
          Math.max(1, deadline - Date.now()),
          'closed stdout stderr',
        );
        expect(code).not.toBe(0);
        expect(stderr).toContain('stdout closed');
        expect(taggedProcesses(tag)).toEqual([]);
        await expectNoLifecycleLeftovers('', dirsBefore, tag, sandbox);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await finishChild(child, output, pumps, {
          tag,
          directory: sandbox,
          failure,
        });
      }
    },
    realProcessTestTimeout({
      waitsMs: [PROCESS_DEADLINE_MS],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );

  test.each(['switch', 'login'] as const)(
    'closing the Portal stdout after startup stops it and its Server at the next %s log line',
    async (trigger) => {
      const tag = `late-epipe-${trigger}-${process.pid}-${Date.now()}`;
      const dataDirectory = mkdtempSync(join(tmpdir(), TEMP_PREFIX));
      const deadline = Date.now() + EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
      const output = new AbortController();
      const dropStdout = new AbortController();
      const published = Promise.withResolvers<PortalAddresses>();
      const releaseStdout = join(dataDirectory, 'release-stdout');
      const releaseStartup = join(dataDirectory, 'unused-startup-release');
      const lateServerLine = 'server: late startup stdout';
      const lateServerOutput = Promise.withResolvers<void>();
      let stdout = '';
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      writeFileSync(releaseStartup, 'release');
      const child = Bun.spawn({
        cmd: [process.execPath, 'run', PORTAL],
        stdin: 'ignore',
        stdout: 'pipe',
        stderr: 'pipe',
        env: {
          ...process.env,
          [TAG_NAME]: tag,
          PORTAL_PORT: '0',
          GAME_SLICE_DATA_DIR: dataDirectory,
          GAME_SLICE_CONTROL: '1',
          GAME_SLICE_SERVER_ENTRY: join(
            import.meta.dir,
            'fixtures',
            'game-slice-startup-gate.ts',
          ),
          HOT_SWITCH_STARTUP_GATE: join(dataDirectory, 'unused-startup-gate'),
          HOT_SWITCH_STARTUP_GATE_RELEASE: releaseStartup,
          HOT_SWITCH_SERVER_STDOUT_RELEASE: releaseStdout,
        },
      });
      try {
        const stdoutPump = readProcessOutput(
          child.stdout,
          deadline - Date.now(),
          {
            signal: AbortSignal.any([output.signal, dropStdout.signal]),
            onText: (text) => {
              stdout += text;
              if (text.includes(lateServerLine)) {
                lateServerOutput.resolve();
              }
              const addresses = portalAddresses(stdout);
              if (addresses !== undefined) {
                published.resolve(addresses);
              }
            },
          },
        );
        const stderrPump = readProcessOutput(
          child.stderr,
          deadline - Date.now(),
          { signal: output.signal },
        );
        pumps = Promise.allSettled([stdoutPump, stderrPump]);
        void stdoutPump.then(
          () =>
            published.reject(new Error('Portal stdout ended before addresses')),
          (error: unknown) => published.reject(error),
        );
        const addresses = await withDeadline(
          published.promise,
          Math.max(1, deadline - Date.now()),
          'Portal addresses',
        );
        writeFileSync(releaseStdout, 'release');
        await withDeadline(
          lateServerOutput.promise,
          Math.max(1, deadline - Date.now()),
          'late Server stdout read by Portal parent',
        );
        expect(stdout).toContain(lateServerLine);
        dropStdout.abort();
        await withDeadline(
          stdoutPump,
          Math.max(1, deadline - Date.now()),
          'Portal stdout release',
        );
        // The real Server line was read from the shared pipe before its reader
        // was cancelled; only the explicit trigger below may hit broken stdout.
        expect(child.exitCode).toBeNull();
        expect(child.signalCode).toBeNull();
        for (const address of [addresses.url, addresses.controlUrl]) {
          expect(await portOpen(Number(new URL(address).port))).toBe(true);
        }
        await logAfterStartup(
          trigger,
          addresses,
          Math.min(LOG_TRIGGER_TIMEOUT_MS, Math.max(1, deadline - Date.now())),
        );
        const code = await withDeadline(
          child.exited,
          Math.max(1, deadline - Date.now()),
          'Portal exit after a failed log write',
        );
        const stderr = await withDeadline(
          stderrPump,
          Math.max(1, deadline - Date.now()),
          'late closed stdout stderr',
        );
        expect(code).not.toBe(0);
        expect(stderr).toContain('stdout closed');
        expect(taggedProcesses(tag)).toEqual([]);
        for (const address of [addresses.url, addresses.controlUrl]) {
          expect(await portOpen(Number(new URL(address).port))).toBe(false);
        }
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await finishChild(child, output, pumps, {
          tag,
          directory: dataDirectory,
          failure,
        });
      }
    },
    realProcessTestTimeout({
      // Login can spend the remaining-derived timeout on both connect and call;
      // at most the second timeout and bounded client close outlast the deadline.
      waitsMs: [
        PROCESS_DEADLINE_MS,
        LOG_TRIGGER_TIMEOUT_MS + CLOSE_WAIT_MS,
        2 * PORT_PROBE_TIMEOUT_MS,
      ],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );
});

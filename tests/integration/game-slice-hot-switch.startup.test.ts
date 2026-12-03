import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { sleep, withDeadline } from 'mud-framework-test-support';

import {
  DRILL,
  EXIT_TIMEOUT_MS,
  expectNoLifecycleLeftovers,
  finishChild,
  MKDIR_FAILURE_OUTPUT_TIMEOUT_MS,
  MKDIR_FAILURE_WAIT_MS,
  PORT_PROBE_TIMEOUT_MS,
  PROCESS_DEADLINE_MS,
  readProcessOutput,
  SETTLE_TIMEOUT_MS,
  STARTUP_SIGNAL_DELAYS_MS,
  TAG_NAME,
  TAG_PREFIX_FIXTURE_TIMEOUT_MS,
  taggedProcesses,
  tempDirs,
  TEMP_PREFIX,
  withOwnedStartupPid,
  WORKSPACE,
} from './game-slice-hot-switch.lifecycle.support.ts';
import { realProcessTestTimeout } from './support/two-process-harness.ts';

describe('hot-switch drill lifecycle', () => {
  test.each([
    '',
    ' ',
    '\n',
    '0',
    '-0',
    '-1',
    '1.5',
    'NaN',
    'Infinity',
    '9007199254740992',
    '42\n',
    '01',
    '0x2a',
    '4.2e1',
  ])('startup gate rejects %j before a signal can be sent', (contents) => {
    const sent: number[] = [];
    const accepted = withOwnedStartupPid(
      contents,
      [Number(contents)],
      (pid) => {
        sent.push(pid);
      },
    );
    expect({ accepted, sent }).toEqual({ accepted: false, sent: [] });
  });

  test('startup gate never signals a PID outside the current test tag', () => {
    const sent: number[] = [];
    const accepted = withOwnedStartupPid('42', [], (pid) => {
      sent.push(pid);
    });
    expect({ accepted, sent }).toEqual({ accepted: false, sent: [] });
  });

  test(
    'startup gate excludes a process with only a matching tag prefix',
    async () => {
      const tag = `gate-owner-${process.pid}-${Date.now()}`;
      const child = Bun.spawn({
        cmd: [
          process.execPath,
          '-e',
          'console.log("ready"); await Bun.sleep(5000);',
        ],
        stdin: 'ignore',
        stdout: 'pipe',
        stderr: 'inherit',
        env: { ...process.env, [TAG_NAME]: `${tag}-other` },
      });
      const reader = child.stdout.getReader();
      try {
        await withDeadline(
          reader.read(),
          TAG_PREFIX_FIXTURE_TIMEOUT_MS,
          'tag-prefix fixture ready',
        );
        const sent: number[] = [];
        const accepted = withOwnedStartupPid(
          String(child.pid),
          taggedProcesses(tag).map(({ pid }) => pid),
          (pid) => {
            sent.push(pid);
          },
        );
        expect({ accepted, sent }).toEqual({ accepted: false, sent: [] });
      } finally {
        child.kill('SIGKILL');
        await withDeadline(
          child.exited,
          TAG_PREFIX_FIXTURE_TIMEOUT_MS,
          'tag-prefix fixture exit',
        );
        reader.releaseLock();
      }
    },
    realProcessTestTimeout({
      waitsMs: [TAG_PREFIX_FIXTURE_TIMEOUT_MS],
      cleanupMs: TAG_PREFIX_FIXTURE_TIMEOUT_MS,
    }),
  );

  test('startup gate rechecks ownership before every signal', () => {
    const sent: number[] = [];
    const send = (pid: number): void => {
      sent.push(pid);
    };
    expect(withOwnedStartupPid('42', [42], send)).toBe(true);
    expect(withOwnedStartupPid('42', [], send)).toBe(false);
    expect(sent).toEqual([42]);
  });

  test.each(['complete', 'fail while stopped'] as const)(
    'startup cleanup cannot remove data while an unannounced Server still holds stdout (%s)',
    async (outcome) => {
      const sandbox = mkdtempSync(join(tmpdir(), 'drill-unannounced-'));
      const dataDirectory = mkdtempSync(join(sandbox, TEMP_PREFIX));
      const releaseGate = join(sandbox, 'release-startup');
      const tag = `unannounced-${process.pid}-${Date.now()}`;
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const code = `
      const fs = await import('node:fs');
      const nodePath = await import('node:path');
      const { readdirSync, readFileSync } = fs;
      const waitForFile = async (filename) => {
        if (fs.existsSync(filename)) return;
        const ready = Promise.withResolvers<void>();
        const watcher = fs.watch(nodePath.dirname(filename), (_event, name) => {
          if (String(name) === nodePath.basename(filename) && fs.existsSync(filename)) {
            ready.resolve();
          }
        });
        watcher.on('error', (error) => ready.reject(error));
        if (fs.existsSync(filename)) ready.resolve();
        try {
          await withDeadline(ready.promise, 5000, 'startup gate file');
        } finally {
          watcher.close();
        }
      };
      const TAG_NAME = ${JSON.stringify(TAG_NAME)};
      const taggedProcesses = ${taggedProcesses.toString()};
      const withOwnedStartupPid = ${withOwnedStartupPid.toString()};
      const tag = process.env[TAG_NAME];
      if (!tag) throw new Error('startup probe test tag is required');
      const ownedPids = () => taggedProcesses(tag).map(({ pid }) => pid);
      const { withDeadline } = await import('mud-framework-test-support');
      const { cleanUp } = await import(process.argv[1]);
      const { spawnPortal } = await import(process.argv[2]);
      const { waitForProcessExits } = await import(process.argv[6]);
      const fsPromises = await import('node:fs/promises');
      const sandbox = process.argv[3];
      const dataDirectory = process.argv[4];
      const gate = process.env.HOT_SWITCH_STARTUP_GATE;
      const releaseGate = process.env.HOT_SWITCH_STARTUP_GATE_RELEASE;
      const handle = spawnPortal(dataDirectory);
      void handle.ready.catch(() => undefined);
      try {
        await withDeadline((async () => {
          await waitForFile(gate);
          if (!withOwnedStartupPid(fs.readFileSync(gate, 'utf8'), ownedPids(), () => {})) {
            throw new Error('invalid or unowned startup gate PID');
          }
        })(), 5000, 'Server before mkdir');
        if (process.argv[5] === 'fail while stopped') {
          throw new Error('injected failure while Server is stopped');
        }
        const pidsBefore = [...handle.logPids];
        handle.killNow();
        await withDeadline(handle.child.exited, 5000, 'starting Portal exit');
        const allExited = handle.waitExited(5000);
        const problems = await cleanUp({
          run: undefined,
          portal: undefined,
          process: {
            ...handle,
            waitExited: (timeoutMs) => handle.waitExited(Math.min(timeoutMs, 50)),
          },
          dataDirectory,
        });
        const removedBeforeServerExit = !fs.existsSync(dataDirectory);
        await fsPromises.writeFile(releaseGate, 'release');
        const completedWithinBudget = await allExited;
        await withDeadline(handle.pump, 5000, 'unannounced Server stdout');
        const recreated = removedBeforeServerExit
          ? fs.readdirSync(sandbox).filter(name => name.startsWith('game-slice-hot-switch-'))
          : [];
        await cleanUp({
          run: undefined,
          portal: undefined,
          process: handle,
          dataDirectory,
        });
        console.log('startup-audit ' + JSON.stringify({
          pidsBefore,
          completedWithinBudget,
          removedBeforeServerExit,
          recreated,
          preserved: problems.some(problem => problem.includes('exits unconfirmed')),
          remaining: fs.readdirSync(sandbox).filter(name => name.startsWith('game-slice-hot-switch-')),
        }));
      } catch (error) {
        if (process.argv[5] !== 'fail while stopped' || !(error instanceof Error) ||
            error.message !== 'injected failure while Server is stopped') throw error;
        console.log('startup-audit ' + JSON.stringify({ failedWhileStopped: true }));
      } finally {
        handle.killNow();
        await fsPromises.writeFile(releaseGate, 'release');
        const finalPids = ownedPids();
        for (const pid of finalPids) {
          try {
            withOwnedStartupPid(String(pid), ownedPids(), current => process.kill(current, 'SIGKILL'));
          } catch {}
        }
        await withDeadline(handle.child.exited, 5000, 'probe Portal exit');
        await waitForProcessExits(finalPids, 5000, 'probe Server exits');
        await withDeadline(handle.pump, 5000, 'probe Portal output');
      }
    `;
      const child = Bun.spawn({
        cmd: [
          process.execPath,
          '-e',
          code,
          join(WORKSPACE, 'examples/game-slice/hot-switch/lifecycle.ts'),
          join(WORKSPACE, 'examples/game-slice/hot-switch/portal.ts'),
          sandbox,
          dataDirectory,
          outcome,
          join(import.meta.dir, 'support/process-exit.ts'),
        ],
        stdout: 'pipe',
        stderr: 'pipe',
        env: {
          ...process.env,
          TMPDIR: sandbox,
          [TAG_NAME]: tag,
          HOT_SWITCH_STARTUP_GATE: join(sandbox, 'before-mkdir'),
          HOT_SWITCH_STARTUP_GATE_RELEASE: releaseGate,
          GAME_SLICE_SERVER_ENTRY: join(
            import.meta.dir,
            'fixtures/game-slice-startup-gate.ts',
          ),
        },
      });
      try {
        const stdout = readProcessOutput(child.stdout, EXIT_TIMEOUT_MS, {
          signal: output.signal,
        });
        const stderr = readProcessOutput(child.stderr, EXIT_TIMEOUT_MS, {
          signal: output.signal,
        });
        pumps = Promise.allSettled([stdout, stderr]);
        const exitCode = await withDeadline(
          child.exited,
          EXIT_TIMEOUT_MS,
          'startup barrier probe',
        );
        expect(
          exitCode,
          (await stderr).replaceAll(WORKSPACE, '<workspace>'),
        ).toBe(0);
        const auditLine = (await stdout)
          .split('\n')
          .find((line) => line.startsWith('startup-audit '));
        expect(auditLine).toBeDefined();
        const audit: unknown = JSON.parse(
          auditLine?.slice('startup-audit '.length) ?? 'null',
        );
        expect(audit).toEqual(
          outcome === 'complete'
            ? {
                pidsBefore: [],
                completedWithinBudget: true,
                removedBeforeServerExit: false,
                recreated: [],
                preserved: true,
                remaining: [],
              }
            : { failedWhileStopped: true },
        );
        expect(taggedProcesses(tag)).toEqual([]);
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
      // The outer child/pumps share EXIT; tagged-server settling and cleanup follow.
      waitsMs: [EXIT_TIMEOUT_MS, SETTLE_TIMEOUT_MS],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );

  test(
    'a directory creation failure releases the watchdog and reports the original error',
    async () => {
      const sandbox = mkdtempSync(join(tmpdir(), 'drill-mkdir-fail-'));
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const code = `
      const fs = await import('node:fs');
      const { mock } = await import('bun:test');
      mock.module('node:fs', () => ({
        ...fs,
        mkdtempSync: () => { throw new Error('injected mkdir failure'); },
      }));
      await import(process.argv[1]);
    `;
      const child = Bun.spawn({
        cmd: [process.execPath, '-e', code, DRILL],
        stdout: 'ignore',
        stderr: 'pipe',
        env: { ...process.env, TMPDIR: sandbox },
      });
      try {
        const reported = Promise.withResolvers<void>();
        let diagnostic = '';
        const stderr = readProcessOutput(
          child.stderr,
          MKDIR_FAILURE_OUTPUT_TIMEOUT_MS,
          {
            signal: output.signal,
            onText: (text) => {
              diagnostic += text;
              if (diagnostic.includes('injected mkdir failure')) {
                reported.resolve();
              }
            },
          },
        );
        pumps = Promise.allSettled([stderr]);
        await withDeadline(
          reported.promise,
          MKDIR_FAILURE_WAIT_MS,
          'injected mkdir failure report',
        );
        expect(
          await withDeadline(
            child.exited,
            MKDIR_FAILURE_WAIT_MS,
            'mkdir failure exit',
          ),
        ).toBe(1);
        expect(
          await withDeadline(
            stderr,
            MKDIR_FAILURE_WAIT_MS,
            'mkdir failure stderr',
          ),
        ).toContain('injected mkdir failure');
        expect(readdirSync(sandbox)).toEqual([]);
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        await finishChild(child, output, pumps, {
          directory: sandbox,
          failure,
        });
      }
    },
    realProcessTestTimeout({
      // The stderr pump runs concurrently with the three sequential waits.
      waitsMs: [
        Math.max(3 * MKDIR_FAILURE_WAIT_MS, MKDIR_FAILURE_OUTPUT_TIMEOUT_MS),
      ],
      cleanupMs: SETTLE_TIMEOUT_MS,
    }),
  );

  test(
    'SIGINT immediately after directory creation cannot leave that directory behind',
    async () => {
      const sandbox = mkdtempSync(join(tmpdir(), 'drill-signal-'));
      const tag = `mkdir-sigint-${process.pid}-${Date.now()}`;
      const code = `
      const fs = await import('node:fs');
      const original = fs.mkdtempSync;
      const { mock } = await import('bun:test');
      mock.module('node:fs', () => ({
        ...fs,
        mkdtempSync: (...args) => {
          const directory = original(...args);
          console.error('injected mkdir signal');
          process.kill(process.pid, 'SIGINT');
          return directory;
        },
      }));
      await import(process.argv[1]);
    `;
      const deadline = Date.now() + EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const child = Bun.spawn({
        cmd: [process.execPath, '-e', code, DRILL],
        stdin: 'ignore',
        stdout: 'ignore',
        stderr: 'pipe',
        env: { ...process.env, TMPDIR: sandbox, [TAG_NAME]: tag },
      });
      try {
        const stderr = readProcessOutput(child.stderr, deadline - Date.now(), {
          signal: output.signal,
        });
        pumps = Promise.allSettled([stderr]);
        const exitCode = await withDeadline(
          child.exited,
          Math.max(1, deadline - Date.now()),
          'mkdir SIGINT exit',
        );
        expect(
          await withDeadline(
            stderr,
            Math.max(1, deadline - Date.now()),
            'mkdir SIGINT stderr',
          ),
        ).toContain('injected mkdir signal');
        expect(exitCode).toBe(130);
        expect(taggedProcesses(tag)).toEqual([]);
        expect(readdirSync(sandbox)).toEqual([]);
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

  test(
    'SIGINT in the startup window leaves no Portal, Server, port or temp dir',
    async () => {
      for (const delayMs of STARTUP_SIGNAL_DELAYS_MS) {
        const tag = `sigint-${delayMs}-${process.pid}-${Date.now()}`;
        const sandbox = mkdtempSync(join(tmpdir(), 'drill-startup-'));
        const dirsBefore = tempDirs(sandbox);
        const deadline = Date.now() + EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
        const output = new AbortController();
        let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve(
          [],
        );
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
            { signal: output.signal },
          );
          const stderrPump = readProcessOutput(
            child.stderr,
            deadline - Date.now(),
            { signal: output.signal },
          );
          pumps = Promise.allSettled([stdoutPump, stderrPump]);
          await sleep(delayMs);
          child.kill('SIGINT');
          const code = await withDeadline(
            child.exited,
            Math.max(1, deadline - Date.now()),
            'startup SIGINT exit',
          );
          const stdout = await withDeadline(
            stdoutPump,
            Math.max(1, deadline - Date.now()),
            'startup stdout',
          );
          const stderr = await withDeadline(
            stderrPump,
            Math.max(1, deadline - Date.now()),
            'startup stderr',
          );
          expect(code).toBe(130);
          if (stderr.includes('aborting the drill')) {
            expect(stderr).toContain('interrupted by SIGINT');
          }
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
      }
    },
    realProcessTestTimeout({
      // Each of four runs has one shared deadline, two outside-deadline port
      // probes and its own bounded finishChild cleanup.
      waitsMs: STARTUP_SIGNAL_DELAYS_MS.map(
        () => PROCESS_DEADLINE_MS + 2 * PORT_PROBE_TIMEOUT_MS,
      ),
      cleanupMs: STARTUP_SIGNAL_DELAYS_MS.length * SETTLE_TIMEOUT_MS,
    }),
  );
});

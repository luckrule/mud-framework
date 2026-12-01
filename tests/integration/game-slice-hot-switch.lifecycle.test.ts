import { describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
} from 'node:fs';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { rejectionOf, sleep, withDeadline } from 'mud-framework-test-support';

import { cleanUp } from '../../examples/game-slice/hot-switch/lifecycle.ts';
import type {
  PortalProcessHandle,
  RunningPortal,
} from '../../examples/game-slice/hot-switch/portal.ts';
import {
  CLOSE_WAIT_MS,
  GameClient,
} from '../../examples/game-slice/src/client-lib.ts';
import { parsePortalLine } from '../../examples/game-slice/src/portal-log.ts';
import {
  killPids,
  readProcessOutput,
  realProcessTestTimeout,
} from './support/two-process-harness.ts';

/**
 * The drill's lifecycle edges: a signal in the startup window (before the
 * Portal is ready) and a closed stdout must both end with no Portal, no
 * Server, no listening port and no leftover temporary directory.
 */
const WORKSPACE = join(import.meta.dir, '..', '..');
const DRILL = join(WORKSPACE, 'examples', 'game-slice', 'hot-switch.ts');
const PORTAL = join(WORKSPACE, 'examples', 'game-slice', 'src', 'portal.ts');
const TEMP_PREFIX = 'game-slice-hot-switch-';
const TAG_NAME = 'HOT_SWITCH_LIFECYCLE_TEST';
const EXIT_TIMEOUT_MS = 20_000;
const SETTLE_TIMEOUT_MS = 10_000;
const PROCESS_DEADLINE_MS = EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
const PORT_PROBE_TIMEOUT_MS = 500;
const POLL_INTERVAL_MS = 25;
const STDOUT_DROP_GRACE_MS = 250;
const STARTUP_SIGNAL_DELAYS_MS = [25, 40, 55, 70] as const;
const LOG_TRIGGER_TIMEOUT_MS = 5000;
const TAG_PREFIX_FIXTURE_TIMEOUT_MS = 5000;
const MKDIR_FAILURE_WAIT_MS = 500;
const MKDIR_FAILURE_OUTPUT_TIMEOUT_MS = 1000;

interface ProcessEntry {
  readonly pid: number;
  readonly cmd: string;
}

function withOwnedStartupPid(
  contents: string,
  ownedPids: readonly number[],
  send: (pid: number) => void,
): boolean {
  const pid = Number(contents);
  if (
    contents !== String(pid) ||
    !Number.isSafeInteger(pid) ||
    pid <= 0 ||
    !ownedPids.includes(pid)
  ) {
    return false;
  }
  send(pid);
  return true;
}

/**
 * Only processes carrying this test run's tag: the integration suite runs in
 * parallel, and another test's real Portal/Server must not count as ours.
 * The tag is inherited by the drill's Portal and Server.
 */
function taggedProcesses(tag: string): ProcessEntry[] {
  const needle = `${TAG_NAME}=${tag}`;
  const found: ProcessEntry[] = [];
  let entries: string[];
  try {
    entries = readdirSync('/proc');
  } catch {
    return found;
  }
  for (const entry of entries) {
    if (!/^\d+$/.test(entry)) {
      continue;
    }
    const pid = Number(entry);
    if (pid === process.pid) {
      continue;
    }
    let environ: string;
    try {
      environ = readFileSync(`/proc/${entry}/environ`, 'utf8');
    } catch {
      continue;
    }
    if (!environ.split('\0').includes(needle)) {
      continue;
    }
    let cmd = '';
    try {
      cmd = readFileSync(`/proc/${entry}/cmdline`, 'utf8')
        .replaceAll('\0', ' ')
        .trim();
    } catch {
      // The environment is what identified it; the cmdline is diagnostic only.
    }
    found.push({ pid, cmd });
  }
  return found;
}

function tempDirs(directory: string): Set<string> {
  return new Set(
    readdirSync(directory).filter((name) => name.startsWith(TEMP_PREFIX)),
  );
}

function listeningPorts(output: string): number[] {
  const ports = new Set<number>();
  for (const match of output.matchAll(
    /^portal: ws:\/\/127\.0\.0\.1:(\d+)\/$/gm,
  )) {
    ports.add(Number(match[1]));
  }
  for (const match of output.matchAll(
    /^portal: control http:\/\/127\.0\.0\.1:(\d+)\/switch$/gm,
  )) {
    ports.add(Number(match[1]));
  }
  return [...ports];
}

function portOpen(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = connect({ host: '127.0.0.1', port });
    const finish = (open: boolean): void => {
      socket.destroy();
      resolve(open);
    };
    socket.setTimeout(PORT_PROBE_TIMEOUT_MS, () => finish(false));
    socket.once('connect', () => finish(true));
    socket.once('error', () => finish(false));
  });
}

async function waitFor(
  predicate: () => boolean,
  timeoutMs: number,
  label: string,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await sleep(POLL_INTERVAL_MS);
  }
  if (!predicate()) {
    throw new Error(`${label} did not settle within ${timeoutMs}ms`);
  }
}

async function finishChild(
  child: Bun.Subprocess,
  output: AbortController,
  pumps: Promise<PromiseSettledResult<string>[]>,
  options: { tag?: string; directory: string; failure?: unknown },
): Promise<void> {
  const deadline = Date.now() + SETTLE_TIMEOUT_MS;
  const problems: unknown[] = [];
  try {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
    }
    await withDeadline(
      child.exited,
      Math.max(1, deadline - Date.now()),
      'lifecycle child exit',
    );
    if (options.tag !== undefined) {
      const { tag } = options;
      killPids(taggedProcesses(tag).map(({ pid }) => pid));
      await waitFor(
        () => taggedProcesses(tag).length === 0,
        Math.max(1, deadline - Date.now()),
        'lifecycle Server exits',
      );
    }
  } catch (error) {
    problems.push(error);
  } finally {
    output.abort();
    try {
      const results = await withDeadline(
        pumps,
        Math.max(1, deadline - Date.now()),
        'lifecycle output pumps',
      );
      for (const result of results) {
        if (result.status === 'rejected' && result.reason !== options.failure) {
          problems.push(result.reason);
        }
      }
    } catch (error) {
      problems.push(error);
    }
  }
  if (problems.length === 0) {
    try {
      rmSync(options.directory, { recursive: true, force: true });
    } catch (error) {
      problems.push(error);
    }
  }
  if (problems.length > 0) {
    throw new AggregateError(
      options.failure === undefined ? problems : [options.failure, ...problems],
      `lifecycle cleanup failed; preserved ${options.directory}`,
    );
  }
}

/**
 * `directory` is the test's own TMPDIR: the shared one also holds concurrent
 * runs' directories under the same prefix.
 */
async function expectNoLifecycleLeftovers(
  output: string,
  dirsBefore: ReadonlySet<string>,
  tag: string,
  directory: string,
): Promise<void> {
  const leaked = [...tempDirs(directory)].filter(
    (name) => !dirsBefore.has(name),
  );
  expect(leaked).toEqual([]);
  for (const port of listeningPorts(output)) {
    expect(await portOpen(port)).toBe(false);
  }
  expect(taggedProcesses(tag)).toEqual([]);
}

interface PortalAddresses {
  readonly url: string;
  readonly controlUrl: string;
}

/** Both addresses from the Portal's own stdout, once both lines are complete. */
function portalAddresses(output: string): PortalAddresses | undefined {
  let url: string | undefined;
  let controlUrl: string | undefined;
  // The last piece may be a partial line whose URL is still cut short.
  for (const line of output.split('\n').slice(0, -1)) {
    const parsed = parsePortalLine(line);
    if (parsed?.kind === 'listening') {
      url = parsed.url;
    } else if (parsed?.kind === 'control') {
      controlUrl = parsed.url;
    }
  }
  return url === undefined || controlUrl === undefined
    ? undefined
    : { url, controlUrl };
}

/**
 * Makes the running Portal write a log line: a switch logs through the
 * executor's logger, a login's Session binding through the connection
 * layer's. The Portal may stop before it answers either; only the line counts.
 */
async function logAfterStartup(
  trigger: 'switch' | 'login',
  addresses: PortalAddresses,
  timeoutMs: number,
): Promise<void> {
  if (trigger === 'switch') {
    await withDeadline(
      fetch(addresses.controlUrl, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ version: 'v2' }),
      })
        .then((response) => response.text())
        .catch(() => ''),
      timeoutMs,
      'switch request',
    );
    return;
  }
  const client = await GameClient.connect({ url: addresses.url, timeoutMs });
  try {
    await client
      .call('game.login', { name: 'late-epipe' })
      .catch(() => undefined);
  } finally {
    await client.close();
  }
}

describe('hot-switch drill lifecycle', () => {
  test('output pump bounds and cancels a read with no next chunk', async () => {
    let cancelled = false;
    let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start: (value) => {
        controller = value;
      },
      cancel: () => {
        cancelled = true;
      },
    });
    const reading = readProcessOutput(stream, 30);
    try {
      const error = await rejectionOf(
        withDeadline(reading, 300, 'outer watchdog'),
      );
      expect(error.message).toContain('process output read');
      expect(cancelled).toBe(true);
      expect(stream.locked).toBe(false);
    } finally {
      if (!cancelled) {
        controller?.close();
      }
      await reading.catch(() => undefined);
    }
  });

  test('output pump does not renew an exhausted budget for an immediately readable chunk', async () => {
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        controller.enqueue(new TextEncoder().encode('first'));
        controller.enqueue(new TextEncoder().encode('second'));
        controller.close();
      },
    });
    const failure = await rejectionOf(
      readProcessOutput(stream, 20, {
        onText: () => {
          Bun.sleepSync(30);
        },
      }),
    );
    expect(failure.message).toContain('process output read');
    expect(stream.locked).toBe(false);
  });

  test('output pump cancels a pending read on abort before its read deadline', async () => {
    const output = new AbortController();
    let cancelled = false;
    let source: ReadableStreamDefaultController<Uint8Array> | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        source = controller;
      },
      cancel: () => {
        cancelled = true;
      },
    });
    const reading = readProcessOutput(stream, 1000, { signal: output.signal });
    try {
      output.abort();
      expect(await withDeadline(reading, 100, 'abort pump join')).toBe('');
      expect(cancelled).toBe(true);
      expect(stream.locked).toBe(false);
    } finally {
      if (!cancelled) {
        source?.close();
      }
      await withDeadline(
        reading.catch(() => undefined),
        1000,
        'abort pump settled',
      );
    }
  });

  test('output pump bounds cancel itself without losing the read failure', async () => {
    const stream = new ReadableStream<Uint8Array>({
      cancel: () => new Promise<void>(() => undefined),
    });
    const error = await rejectionOf(
      withDeadline(readProcessOutput(stream, 30), 300, 'cancel watchdog'),
    );
    expect(error).toBeInstanceOf(AggregateError);
    if (!(error instanceof AggregateError)) {
      throw error;
    }
    expect(
      error.errors.some(
        (problem: unknown) =>
          problem instanceof Error &&
          problem.message.includes('process output read'),
      ),
    ).toBe(true);
    expect(
      error.errors.some(
        (problem: unknown) =>
          problem instanceof Error &&
          problem.message.includes('process output cancel'),
      ),
    ).toBe(true);
    expect(stream.locked).toBe(false);
  });

  test('parses the addresses currently published by the drill', () => {
    expect(
      listeningPorts(
        'portal: ws://127.0.0.1:43210/\nportal: control http://127.0.0.1:43211/switch\n',
      ),
    ).toEqual([43210, 43211]);
  });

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
      const tag = `unannounced-${process.pid}-${Date.now()}`;
      const output = new AbortController();
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
      const code = `
      const fs = await import('node:fs');
      const { readdirSync, readFileSync } = fs;
      const TAG_NAME = ${JSON.stringify(TAG_NAME)};
      const taggedProcesses = ${taggedProcesses.toString()};
      const withOwnedStartupPid = ${withOwnedStartupPid.toString()};
      const tag = process.env[TAG_NAME];
      if (!tag) throw new Error('startup probe test tag is required');
      const ownedPids = () => taggedProcesses(tag).map(({ pid }) => pid);
      const signalServer = (pid, signal) => {
        if (!withOwnedStartupPid(String(pid), ownedPids(), current => process.kill(current, signal))) {
          throw new Error('invalid or unowned startup Server PID');
        }
      };
      const { withDeadline } = await import('mud-framework-test-support');
      const { cleanUp } = await import(process.argv[1]);
      const { spawnPortal } = await import(process.argv[2]);
      const sandbox = process.argv[3];
      const dataDirectory = process.argv[4];
      const gate = process.env.HOT_SWITCH_STARTUP_GATE;
      const handle = spawnPortal(dataDirectory);
      void handle.ready.catch(() => undefined);
      let serverPid;
      try {
        await withDeadline((async () => {
          while (!fs.existsSync(gate)) await Bun.sleep(5);
          if (!withOwnedStartupPid(fs.readFileSync(gate, 'utf8'), ownedPids(), pid => { serverPid = pid; })) {
            throw new Error('invalid or unowned startup gate PID');
          }
          while (!/^State:\\s+T/m.test(fs.readFileSync('/proc/' + serverPid + '/status', 'utf8'))) {
            await Bun.sleep(5);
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
        signalServer(serverPid, 'SIGCONT');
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
        for (const { pid } of taggedProcesses(tag)) {
          try { signalServer(pid, 'SIGKILL'); } catch {}
        }
        await withDeadline(handle.child.exited, 5000, 'probe Portal exit');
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
        ],
        stdout: 'pipe',
        stderr: 'pipe',
        env: {
          ...process.env,
          TMPDIR: sandbox,
          [TAG_NAME]: tag,
          HOT_SWITCH_STARTUP_GATE: join(sandbox, 'before-mkdir'),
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
        await waitFor(
          () => taggedProcesses(tag).length === 0,
          SETTLE_TIMEOUT_MS,
          'startup probe finalizer Server exits',
        );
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
        await waitFor(
          () => taggedProcesses(tag).length === 0,
          Math.max(1, deadline - Date.now()),
          'mkdir SIGINT children',
        );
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
          await waitFor(
            () => taggedProcesses(tag).length === 0,
            Math.max(1, deadline - Date.now()),
            `tagged processes after SIGINT at ${delayMs}ms`,
          );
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
        await waitFor(
          () => taggedProcesses(tag).length === 0,
          Math.max(1, deadline - Date.now()),
          'ready SIGINT children',
        );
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
        await waitFor(
          () => taggedProcesses(tag).length === 0,
          Math.max(1, deadline - Date.now()),
          'tagged processes after a closed stdout',
        );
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
      let stdout = '';
      let pumps: Promise<PromiseSettledResult<string>[]> = Promise.resolve([]);
      let failure: unknown;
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
        // Startup is over, so only a later log line can find the pipe closed.
        dropStdout.abort();
        await withDeadline(
          stdoutPump,
          Math.max(1, deadline - Date.now()),
          'Portal stdout release',
        );
        // Only the trigger may meet the closed pipe. A line the Portal writes
        // on its own would stop it first, and the switch trigger would swallow
        // the refused request, so the Portal must still be running and
        // listening after a grace period.
        await sleep(STDOUT_DROP_GRACE_MS);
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
        await waitFor(
          () => taggedProcesses(tag).length === 0,
          Math.max(1, deadline - Date.now()),
          'tagged processes after a late closed stdout',
        );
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

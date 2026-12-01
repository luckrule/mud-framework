import { expect } from 'bun:test';
import { readdirSync, readFileSync, rmSync } from 'node:fs';
import { connect } from 'node:net';
import { join } from 'node:path';

import { sleep, withDeadline } from 'mud-framework-test-support';

import {
  CLOSE_WAIT_MS,
  GameClient,
} from '../../examples/game-slice/src/client-lib.ts';
import { parsePortalLine } from '../../examples/game-slice/src/portal-log.ts';
import { killPids, readProcessOutput } from './support/two-process-harness.ts';

export const WORKSPACE = join(import.meta.dir, '..', '..');
export const DRILL = join(WORKSPACE, 'examples', 'game-slice', 'hot-switch.ts');
export const PORTAL = join(
  WORKSPACE,
  'examples',
  'game-slice',
  'src',
  'portal.ts',
);
export const TEMP_PREFIX = 'game-slice-hot-switch-';
export const TAG_NAME = 'HOT_SWITCH_LIFECYCLE_TEST';
export const EXIT_TIMEOUT_MS = 20_000;
export const SETTLE_TIMEOUT_MS = 10_000;
export const PROCESS_DEADLINE_MS = EXIT_TIMEOUT_MS + SETTLE_TIMEOUT_MS;
export const PORT_PROBE_TIMEOUT_MS = 500;
export const POLL_INTERVAL_MS = 25;
export const STDOUT_DROP_GRACE_MS = 250;
export const STARTUP_SIGNAL_DELAYS_MS = [25, 40, 55, 70] as const;
export const LOG_TRIGGER_TIMEOUT_MS = 5000;
export const TAG_PREFIX_FIXTURE_TIMEOUT_MS = 5000;
export const MKDIR_FAILURE_WAIT_MS = 500;
export const MKDIR_FAILURE_OUTPUT_TIMEOUT_MS = 1000;

interface ProcessEntry {
  readonly pid: number;
  readonly cmd: string;
}

export function withOwnedStartupPid(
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
export function taggedProcesses(tag: string): ProcessEntry[] {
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

export function tempDirs(directory: string): Set<string> {
  return new Set(
    readdirSync(directory).filter((name) => name.startsWith(TEMP_PREFIX)),
  );
}

export function listeningPorts(output: string): number[] {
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

export function portOpen(port: number): Promise<boolean> {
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

export async function waitFor(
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

export async function finishChild(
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
export async function expectNoLifecycleLeftovers(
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

export interface PortalAddresses {
  readonly url: string;
  readonly controlUrl: string;
}

/** Both addresses from the Portal's own stdout, once both lines are complete. */
export function portalAddresses(output: string): PortalAddresses | undefined {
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
export async function logAfterStartup(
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

export { CLOSE_WAIT_MS, readProcessOutput };

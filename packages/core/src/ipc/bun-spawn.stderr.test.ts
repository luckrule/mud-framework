import { describe, expect, spyOn, test } from 'bun:test';
import {
  closeSync,
  constants,
  existsSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  watch,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  isProcessAlive,
  LineReader,
  parseJsonLine,
  withDeadline,
} from 'mud-framework-test-support';

import { spawnBunServer } from './bun-spawn.ts';

/**
 * The child writes `count` lines to stderr and exits non-zero: the shape of a
 * Server that dies before the handshake, which is the only case the captured
 * tail exists for.
 */
const EXIT_TIMEOUT_MS = 5000;

function writer(lines: number): string {
  return [
    `for (let i = 0; i < ${String(lines)}; i++) process.stderr.write('line' + i + '\\n');`,
    'process.exit(3);',
  ].join(' ');
}

/** Writes a second line only after the test has taken its early snapshot. */
const SIGNALLED_WRITER = [
  "const { writeSync } = require('node:fs');",
  "process.on('message', () => {});",
  "process.on('SIGUSR2', () => { writeSync(2, 'second\\n'); process.exit(0); });",
  "writeSync(2, 'pid ' + process.pid + '\\n');",
].join('\n');

/** Long enough for the failing runs below to report their own deadline. */
const LIFECYCLE_TEST_TIMEOUT_MS = 30_000;
const PORTAL_TIMEOUT_MS = 10_000;
/**
 * A directory watcher keeps the descendant alive independently of its parent.
 * Its buffered write completes only when the inherited pipe drains or breaks.
 */
const GRANDCHILD = [
  "const { appendFileSync, existsSync, watch, writeFileSync, writeSync } = require('node:fs');",
  "const directory = require('node:path').dirname(process.argv[1]);",
  "writeFileSync(process.argv[1] + '.pid', String(process.pid));",
  'const keepalive = watch(directory, () => { if (!existsSync(directory)) process.exit(0); });',
  "process.stderr.on('error', () => {});",
  "process.on('SIGUSR2', async () => {",
  '  const outcome = await new Promise((resolve) => {',
  "    process.stderr.write('late line\\n'.repeat(1 << 17), (error) => resolve(error?.code ?? 'written'));",
  '  });',
  '  appendFileSync(process.argv[1], outcome);',
  '  process.exit(0);',
  '});',
  "writeSync(1, 'ready\\n');",
].join('\n');

/**
 * Starts GRANDCHILD with stderr inherited and exits once its signal handler is
 * installed. The last write has no newline, so only EOF or the end of the
 * drain grace can complete that line.
 */
function serverWithGrandchild(report: string): string {
  return [
    "const { writeSync } = require('node:fs');",
    'const child = Bun.spawn(',
    `  [process.execPath, '-e', ${JSON.stringify(GRANDCHILD)}, ${JSON.stringify(report)}],`,
    "  { stdio: ['ignore', 'pipe', 'inherit'] },",
    ');',
    'await child.stdout.getReader().read();',
    "writeSync(2, 'grandchild ' + child.pid + '\\nunterminated');",
    'process.exit(0);',
  ].join('\n');
}

/**
 * A separate Portal makes process exit observable. Stdin gates startup; a
 * buffered write observes a broken stderr, and mirror writes announce a flood.
 */
const STDERR_MARKER = 'portal stderr still open';
const PORTAL = [
  "const { writeSync } = require('node:fs');",
  'const { spawnBunServer } = await import(process.argv[1]);',
  'await Bun.stdin.text();',
  "let probe = 'written';",
  "try { writeSync(2, '\\n'); } catch (error) { probe = error.code; }",
  "if (probe === 'written' && process.argv[3] === 'until-broken') {",
  "  process.stderr.on('error', () => {});",
  '  probe = await new Promise((resolve) => {',
  "    process.stderr.write('\\n'.repeat(1 << 20), (error) => resolve(error?.code ?? 'written'));",
  '  });',
  '}',
  'let server;',
  'const flooded = Promise.withResolvers();',
  "if (process.argv[3] === 'announce-flood') {",
  "  const { spyOn } = await import('bun:test');",
  "  const stderr = await import(new URL('./bun-spawn-stderr.ts', process.argv[1]).href);",
  '  const createMirror = stderr.portalStderrMirror;',
  "  spyOn(stderr, 'portalStderrMirror').mockImplementation(() => {",
  '    const mirror = createMirror();',
  '    const write = mirror.write;',
  '    mirror.write = (chunk) => {',
  '      write(chunk);',
  "      queueMicrotask(() => { if (server.stderrTail().includes('flooded')) flooded.resolve(); });",
  '    };',
  '    return mirror;',
  '  });',
  '}',
  'server = spawnBunServer({',
  "  command: [process.execPath, '-e', process.argv[2]],",
  '  stderrTailLines: 10,',
  '});',
  "if (process.argv[3] === 'announce-flood') {",
  '  await flooded.promise;',
  "  writeSync(1, 'flooded\\n');",
  '}',
  'const exit = await server.exited;',
  // Fails in the cases that break the Portal's stderr on purpose.
  `try { writeSync(2, ${JSON.stringify(`${STDERR_MARKER}\n`)}); } catch {}`,
  "writeSync(1, JSON.stringify({ probe, exit, tail: server.stderrTail?.(), mirror: server.stderrMirrorStatus?.() }) + '\\n');",
].join('\n');

const SPAWN_MODULE = new URL('./bun-spawn.ts', import.meta.url).href;

function spawnPortal(server: string, probe: 'once' | 'until-broken' = 'once') {
  return Bun.spawn({
    cmd: [process.execPath, '-e', PORTAL, SPAWN_MODULE, server, probe],
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'pipe',
  });
}

/** Floods stderr while the IPC channel keeps the Server alive until signalled. */
const FLOODING_SERVER = [
  "const { writeSync } = require('node:fs');",
  "process.on('SIGUSR2', () => process.exit(0));",
  "writeSync(1, 'server ' + process.pid + '\\n');",
  "writeSync(2, 'x\\n'.repeat(1 << 19) + 'flooded\\n');",
  "process.on('message', () => {});",
].join('\n');

function spawnFloodingPortal(stderr: number) {
  return Bun.spawn({
    cmd: [
      process.execPath,
      '-e',
      PORTAL,
      SPAWN_MODULE,
      FLOODING_SERVER,
      'announce-flood',
    ],
    stdin: 'ignore',
    stdout: 'pipe',
    stderr,
  });
}

function grandchildPid(tail: readonly string[] | undefined): number {
  const line = tail?.find((entry) => entry.startsWith('grandchild '));
  if (line === undefined) {
    throw new Error(`no grandchild pid in ${JSON.stringify(tail)}`);
  }
  return Number(line.slice('grandchild '.length));
}

function recordedGrandchildPid(report: string): number | undefined {
  const path = `${report}.pid`;
  return existsSync(path) ? Number(readFileSync(path, 'utf8')) : undefined;
}

function killQuietly(pid: number | undefined): void {
  if (pid === undefined) {
    return;
  }
  try {
    process.kill(pid, 'SIGKILL');
  } catch {
    // Already gone.
  }
}

function mirroredWhen(check: () => boolean): {
  readonly observed: Promise<void>;
  readonly restore: () => void;
} {
  const observed = Promise.withResolvers<void>();
  const restores: (() => void)[] = [];
  const createWriter = Bun.stderr.writer.bind(Bun.stderr);
  const factory = spyOn(Bun.stderr, 'writer').mockImplementation((...args) => {
    const sink = createWriter(...args);
    const write = sink.write.bind(sink);
    const writes = spyOn(sink, 'write').mockImplementation((chunk) => {
      const result = write(chunk);
      // The pump updates the tail after handing this chunk to the mirror.
      queueMicrotask(() => {
        if (check()) observed.resolve();
      });
      return result;
    });
    restores.push(() => writes.mockRestore());
    return sink;
  });
  return {
    observed: observed.promise,
    restore: () => {
      factory.mockRestore();
      for (const restore of restores) restore();
    },
  };
}

describe('spawnBunServer stderr capture', () => {
  test('inherits stderr and reports no tail by default', async () => {
    const server = spawnBunServer({
      command: [process.execPath, '-e', writer(2)],
    });

    const exit = await withDeadline(
      server.exited,
      EXIT_TIMEOUT_MS,
      'server.exited did not settle',
    );

    // The default must stay byte-for-byte the old behaviour: no pipe, so no
    // tail accessor at all rather than an empty tail.
    expect(exit).toStrictEqual({ code: 3, signal: null, observed: true });
    expect(server.stderrTail).toBeUndefined();
  });

  test('keeps only the last N lines when a tail is requested', async () => {
    const server = spawnBunServer({
      command: [process.execPath, '-e', writer(50)],
      stderrTailLines: 3,
    });

    const exit = await withDeadline(
      server.exited,
      EXIT_TIMEOUT_MS,
      'server.exited did not settle',
    );

    expect(exit.code).toBe(3);
    expect(server.stderrTail?.()).toEqual(['line47', 'line48', 'line49']);
  });

  test('resolves the tail with the exit, not after the channel close', async () => {
    // `exited` is what a failure path awaits, so the tail has to be final by
    // then: Bun reports the exit independently of the pipe, and a snapshot
    // taken at exit time would routinely be empty.
    const server = spawnBunServer({
      command: [process.execPath, '-e', writer(5)],
      stderrTailLines: 20,
    });

    await withDeadline(
      server.exited,
      EXIT_TIMEOUT_MS,
      'server.exited did not settle',
    );

    expect(server.stderrTail?.()).toEqual([
      'line0',
      'line1',
      'line2',
      'line3',
      'line4',
    ]);
  });

  test('exited resolves the exit status alone, with capture on', async () => {
    const server = spawnBunServer({
      command: [process.execPath, '-e', writer(2)],
      stderrTailLines: 10,
    });

    const exit = await withDeadline(
      server.exited,
      EXIT_TIMEOUT_MS,
      'server.exited did not settle',
    );

    // `stderrTail()` is the tail's only channel.
    expect(exit).toStrictEqual({ code: 3, signal: null, observed: true });
    expect(server.stderrTail?.()).toEqual(['line0', 'line1']);
  });

  test('never rewrites a tail it has already handed out', async () => {
    const mirrored = mirroredWhen(
      () => server.stderrTail?.()?.[0]?.startsWith('pid ') === true,
    );
    const server = spawnBunServer({
      command: [process.execPath, '-e', SIGNALLED_WRITER],
      stderrTailLines: 10,
    });
    try {
      await withDeadline(
        mirrored.observed,
        EXIT_TIMEOUT_MS,
        'the pid line was not mirrored',
      );
      const early = server.stderrTail?.() ?? [];
      const read = [...early];
      process.kill(Number(read[0]?.slice('pid '.length)), 'SIGUSR2');

      await withDeadline(
        server.exited,
        EXIT_TIMEOUT_MS,
        'server.exited did not settle',
      );
      const final = server.stderrTail?.();

      expect({ early, final }).toEqual({
        early: read,
        final: [...read, 'second'],
      });
      expect(Object.isFrozen(early)).toBe(true);
      expect(Object.isFrozen(final)).toBe(true);
    } finally {
      mirrored.restore();
      server.kill();
    }
  });

  test('rejects a tail size that cannot describe a bounded tail', () => {
    for (const value of [0, -1, 1.5]) {
      expect(() =>
        spawnBunServer({
          command: [process.execPath, '-e', 'process.exit(0);'],
          stderrTailLines: value,
        }),
      ).toThrow(/stderrTailLines must be a positive integer/);
    }
  });
});

describe('spawnBunServer stderr capture after the Server exits', () => {
  test(
    'releases a pipe a descendant still holds and keeps the reported tail final',
    async () => {
      const directory = mkdtempSync(join(tmpdir(), 'mud-stderr-capture-'));
      const report = join(directory, 'late-write');
      let grandchild: number | undefined;
      let reportWatcher: ReturnType<typeof watch> | undefined;
      try {
        const server = spawnBunServer({
          command: [process.execPath, '-e', serverWithGrandchild(report)],
          stderrTailLines: 10,
        });
        await withDeadline(
          server.exited,
          EXIT_TIMEOUT_MS,
          'server.exited did not settle',
        );
        const settled = server.stderrTail?.();
        grandchild = grandchildPid(settled);

        const reported = Promise.withResolvers<void>();
        reportWatcher = watch(directory, () => {
          if (existsSync(report) && readFileSync(report, 'utf8') !== '') {
            reported.resolve();
          }
        });
        process.kill(grandchild, 'SIGUSR2');
        await withDeadline(
          reported.promise,
          EXIT_TIMEOUT_MS,
          'the late write was not reported',
        );
        expect({
          lateWrite: readFileSync(report, 'utf8'),
          live: server.stderrTail?.(),
        }).toEqual({
          lateWrite: 'EPIPE',
          live: settled,
        });
        // The grace ended before EOF; the line it cut off is still reported.
        expect(settled).toEqual([
          `grandchild ${String(grandchild)}`,
          'unterminated',
        ]);
      } finally {
        reportWatcher?.close();
        killQuietly(grandchild ?? recordedGrandchildPid(report));
        rmSync(directory, { recursive: true, force: true });
      }
    },
    LIFECYCLE_TEST_TIMEOUT_MS,
  );

  test(
    'a descendant holding the pipe does not keep the Portal alive',
    async () => {
      const directory = mkdtempSync(join(tmpdir(), 'mud-stderr-capture-'));
      const report = join(directory, 'late-write');
      const portal = spawnPortal(serverWithGrandchild(report));
      const portalStderr = new Response(portal.stderr).text();
      let grandchild: number | undefined;
      try {
        await portal.stdin.end();
        const line = await withDeadline(
          new LineReader(portal.stdout).nextLine(),
          PORTAL_TIMEOUT_MS,
          'the Portal did not report the exit',
        );
        const tail = parseJsonLine(line ?? '', 'portal report').tail as
          | readonly string[]
          | undefined;
        grandchild = grandchildPid(tail);

        const code = await withDeadline(
          portal.exited,
          PORTAL_TIMEOUT_MS,
          'the Portal did not exit while a descendant held the stderr pipe',
        );
        expect(code).toBe(0);
        // Still running: the Portal ended without waiting for it.
        expect(isProcessAlive(grandchild)).toBe(true);
        const stderr = await portalStderr;
        // The mirror kept showing the child's output on the Portal's stderr.
        expect(stderr).toContain(`grandchild ${String(grandchild)}`);
        // `FileSink.end()` is documented to close its fd; on fd 2 it must not.
        expect(stderr).toContain(STDERR_MARKER);
      } finally {
        killQuietly(grandchild ?? recordedGrandchildPid(report));
        portal.kill();
        rmSync(directory, { recursive: true, force: true });
      }
    },
    LIFECYCLE_TEST_TIMEOUT_MS,
  );

  test(
    'a Portal whose stderr reader is gone still exits as the Server did',
    async () => {
      const portal = spawnPortal(
        "require('node:fs').writeSync(2, 'server line\\n'); process.exit(0);",
        'until-broken',
      );
      try {
        // Closed before the Server starts, so every mirrored write fails.
        await portal.stderr.cancel();
        await portal.stdin.end();
        const [stdout, code] = await withDeadline(
          Promise.all([new Response(portal.stdout).text(), portal.exited]),
          PORTAL_TIMEOUT_MS,
          'the Portal did not exit',
        );
        expect(code).toBe(0);
        expect(
          stdout === '' ? undefined : parseJsonLine(stdout.trim()),
        ).toMatchObject({
          probe: 'EPIPE',
          exit: { code: 0, signal: null, observed: true },
          tail: ['server line'],
          mirror: { state: 'failed' },
        });
      } finally {
        portal.kill();
      }
    },
    LIFECYCLE_TEST_TIMEOUT_MS,
  );

  test(
    'a Portal whose stderr fills up and then breaks still exits as the Server did',
    async () => {
      // Unlike the case above, the mirrored writes fail after they were
      // queued, so the failure arrives as a rejected promise, not a throw.
      const directory = mkdtempSync(join(tmpdir(), 'mud-stderr-capture-'));
      const fifo = join(directory, 'stderr');
      let stalled: number | undefined;
      let portal: ReturnType<typeof spawnFloodingPortal> | undefined;
      let server: number | undefined;
      try {
        expect(Bun.spawnSync(['mkfifo', fifo]).exitCode).toBe(0);
        // Never read, so the Portal's stderr fills up. Non-blocking, so the
        // open does not wait for a writer.
        stalled = openSync(fifo, constants.O_RDONLY | constants.O_NONBLOCK);
        const target = openSync(fifo, 'w');
        portal = spawnFloodingPortal(target);
        closeSync(target);
        const lines = new LineReader(portal.stdout);

        const started = /^server ([1-9]\d*)$/.exec(
          (await withDeadline(
            lines.nextLine(),
            PORTAL_TIMEOUT_MS,
            'the Server did not start',
          )) ?? '',
        );
        if (started === null) {
          throw new Error('the Server did not report its pid');
        }
        server = Number(started[1]);
        expect(
          await withDeadline(
            lines.nextLine(),
            PORTAL_TIMEOUT_MS,
            'the Portal did not mirror the flood',
          ),
        ).toBe('flooded');

        closeSync(stalled);
        stalled = undefined;
        // No reader is left anywhere, so the writes queued in the sink fail
        // while the Server, and with it the Portal, still runs.
        expect(() =>
          openSync(fifo, constants.O_WRONLY | constants.O_NONBLOCK),
        ).toThrow('ENXIO');
        process.kill(server, 'SIGUSR2');

        const [report, code] = await withDeadline(
          Promise.all([lines.nextLine(), portal.exited]),
          PORTAL_TIMEOUT_MS,
          'the Portal did not exit',
        );
        expect(code).toBe(0);
        const details =
          report === undefined
            ? undefined
            : parseJsonLine(report, 'portal report');
        expect(details).toMatchObject({
          probe: 'written',
          exit: { code: 0, signal: null, observed: true },
          tail: [...Array.from({ length: 9 }, () => 'x'), 'flooded'],
          mirror: { state: 'failed' },
        });
      } finally {
        killQuietly(server);
        portal?.kill();
        if (stalled !== undefined) {
          closeSync(stalled);
        }
        rmSync(directory, { recursive: true, force: true });
      }
    },
    LIFECYCLE_TEST_TIMEOUT_MS,
  );
});

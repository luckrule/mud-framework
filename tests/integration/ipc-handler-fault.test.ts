import { describe, expect, test } from 'bun:test';

import {
  LineReader,
  parseJsonLine,
  withDeadline,
} from 'mud-framework-test-support';

import type { IpcMessage } from '../../packages/core/src/ipc/protocol.ts';
import { parseIpcMessage } from '../../packages/core/src/ipc/protocol.ts';
import { ABORT_TIMEOUT_MS } from '../../packages/core/src/server/server-shutdown.ts';
import {
  closeBudget,
  EXIT_WAIT_TIMEOUT_MS,
} from '../../packages/core/src/shared/budget.ts';

import { realProcessTestTimeout } from './support/two-process-harness.ts';

const CORE_URL = new URL('../../packages/core/src/index.ts', import.meta.url)
  .href;
const SERVER_URL = new URL(
  '../../packages/core/src/server/server-process.ts',
  import.meta.url,
).href;
const BACKEND_URL = new URL(
  '../../packages/core/src/testing/memory-backend.ts',
  import.meta.url,
).href;
const WAIT_MS = 5000;
const REQUEST_TIMEOUT_MS = 3000;
const START_TIMEOUT_MS = 2000;
const SHUTDOWN_TIMEOUT_MS = 100;
const TEST_ABORT_TIMEOUT_MS = 50;
const PORTAL_EXIT_BUDGET_MS =
  2 * START_TIMEOUT_MS + REQUEST_TIMEOUT_MS + closeBudget(SHUTDOWN_TIMEOUT_MS);

const ABORT_LISTENER_SERVER = `
const { runServerProcessWithTestOptions } = await import(${JSON.stringify(SERVER_URL)});
const { MemoryStorageBackend } = await import(${JSON.stringify(BACKEND_URL)});
const { createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const logger = createJsonLogger({ level: 'debug', bindings: { pid: process.pid } });
const backend = new MemoryStorageBackend();
backend.close = async () => {
  logger.info({ stage: 'backend-close-called' }, 'backend close started');
  await new Promise(() => undefined);
};
try {
  await runServerProcessWithTestOptions({
    logger,
    timeoutMs: 3000,
    createBackend: () => backend,
    extensions: [{ name: 'stalled', register(_registrar, { signal }) {
      logger.info({ stage: 'abort-listener-registered' }, 'listener registered');
      signal.addEventListener('abort', () => {
        logger.info({ stage: 'abort-listener-fired' }, 'listener fired');
        throw new Error('abort listener exploded');
      });
      return new Promise(() => undefined);
    } }],
  });
  logger.info({ stage: 'entry-completed' }, 'Server entry completed once');
} catch {
  process.exitCode = 1;
  logger.info({ stage: 'entry-failed' }, 'Server entry mapped failure to exit 1');
}
`;

const ABORT_BUDGET_SERVER = `
const { runServerProcessWithTestOptions } = await import(${JSON.stringify(SERVER_URL)});
const { MemoryStorageBackend } = await import(${JSON.stringify(BACKEND_URL)});
const { createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const logger = createJsonLogger({ level: 'debug', bindings: { pid: process.pid } });
const backend = new MemoryStorageBackend();
backend.close = async () => {
  logger.info({ stage: 'backend-close-called' }, 'backend close started');
  await new Promise(() => undefined);
};
try {
  await runServerProcessWithTestOptions({
    logger,
    timeoutMs: 30_000,
    abortTimeoutMs: ${TEST_ABORT_TIMEOUT_MS},
    createBackend: () => backend,
    extensions: [{ name: 'pending', register(registrar) {
      registrar.register('pending', async () => {
        logger.info({ stage: 'request-started' }, 'handler kept in flight');
        await new Promise(() => undefined);
      }, { access: 'public' });
    } }],
    wrapChannel: (channel) => ({
      ...channel,
      onMessage: (handler) => channel.onMessage((raw) => {
        handler(raw);
        if (raw.type === 'request') throw new Error('server drain fault');
      }),
    }),
  });
  logger.info({ stage: 'entry-completed' }, 'Server entry completed once');
} catch {
  process.exitCode = 1;
  logger.info({ stage: 'entry-failed' }, 'Server entry mapped failure to exit 1');
  process.exit(1);
}
`;

const SERVER = `
const { runServerProcessWithTestOptions } = await import(${JSON.stringify(SERVER_URL)});
const { MemoryStorageBackend } = await import(${JSON.stringify(BACKEND_URL)});
const { createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const broken = process.argv[1] === 'broken';
const duringShutdown = process.argv[1] === 'shutdown-fault';
const bufferedReplay = process.argv[1] === 'buffered-replay';
const drainBudget = process.argv[1] === 'abort-budget';
const logger = createJsonLogger({ bindings: { pid: process.pid } });
const backend = new MemoryStorageBackend();
const close = backend.close.bind(backend);
let closeCalls = 0;
backend.close = async () => {
  closeCalls += 1;
  logger.info({ stage: 'backend-close-called' }, 'backend close started');
  if ((broken && process.argv[2] === 'hanging') || drainBudget) await new Promise(() => undefined);
  await close();
  logger.info({ stage: 'backend-closed' }, 'fault cleanup finished');
};
let replayCount;
try {
  await runServerProcessWithTestOptions({
    logger, timeoutMs: ${REQUEST_TIMEOUT_MS},
    abortTimeoutMs: ${TEST_ABORT_TIMEOUT_MS},
    createBackend: () => backend,
    extensions: [{ name: 'probe', register(registrar) {
      registrar.register('probe', async () => {
        if (drainBudget) {
          logger.info({ stage: 'request-started' }, 'handler kept in flight');
          await new Promise(() => undefined);
        }
        return { replayCount };
      }, { access: 'public' });
    } }],
    wrapChannel: (channel) => ({
      ...channel,
      send: (message) => {
        channel.send(message);
        if (bufferedReplay && message.type === 'prepared') channel.send(message);
      },
      onMessage: (handler) => channel.onMessage((raw) => {
        if (raw.type === 'request') {
          replayCount = raw.replayCount;
          if (drainBudget) {
            handler(raw);
            throw new Error('server drain fault');
          }
          if (broken) throw new Error('server handler broke');
        }
        handler(raw);
        if (duringShutdown && raw.type === 'shutdown') throw new Error('shutdown handler broke');
      }),
    }),
  });
  if (duringShutdown) logger.info({ stage: 'entry-completed' }, 'Server entry completed once');
  process.exit(process.exitCode ?? 0);
} catch {
  process.exitCode = 1;
  logger.info({ stage: 'entry-failed' }, 'Server entry mapped failure to exit 1');
}
`;

function portalCode(
  side: 'server' | 'portal' | 'portal-replay',
  hangingClose: boolean,
): string {
  return `
const { spawnBunServer, IpcExecutor, createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const logger = createJsonLogger({ level: 'debug' });
const servers = [];
let calls = 0;
const closes = [];
const bufferedReplay = ${JSON.stringify(side)} === 'portal-replay';
let bufferedMessages = 0;
let replaying = false;
let replayCalls = 0;
let replayCallsDuringRegistration = 0;
let registerBuffered;
let firstKills = 0;
let oldExitObservedBeforeRestart = false;
const firstSends = [];
const executor = new IpcExecutor({
  timeoutMs: ${REQUEST_TIMEOUT_MS}, startTimeoutMs: ${START_TIMEOUT_MS},
  shutdownTimeoutMs: ${SHUTDOWN_TIMEOUT_MS},
  restartBackoffMs: 1, maxReplays: 1, logger,
  spawn() {
    const first = servers.length === 0;
    if (!first) oldExitObservedBeforeRestart = servers[0].lastExit()?.observed === true;
    const spawn = Bun.spawn;
    if (first && bufferedReplay) {
      // Observe native delivery after enqueueing, without registering an inbox handler.
      Bun.spawn = (options) => spawn({
        ...options,
        ipc(raw, child) {
          options.ipc(raw, child);
          bufferedMessages += 1;
          if (bufferedMessages === 2) {
            replaying = true;
            try { registerBuffered(); } finally { replaying = false; }
          }
        },
      });
    }
    let server;
    try {
      server = spawnBunServer({
        command: [process.execPath, '-e', ${JSON.stringify(SERVER)},
          first && bufferedReplay ? 'buffered-replay' :
            ${JSON.stringify(side)} === 'server' && first ? 'broken' : 'healthy',
          ${hangingClose} ? 'hanging' : 'normal'],
        logger,
      });
    } finally {
      Bun.spawn = spawn;
    }
    if (first) {
      const send = server.channel.send.bind(server.channel);
      server.channel.send = (message) => {
        send(message);
        firstSends.push(message.type);
      };
      const kill = server.kill.bind(server);
      server.kill = () => { firstKills += 1; kill(); };
    }
    const register = server.channel.onMessage.bind(server.channel);
    server.channel.onMessage = (handler) => {
      const wrapped = (raw) => {
        calls += 1;
        if (first && bufferedReplay) {
          replayCalls += 1;
          if (replaying) replayCallsDuringRegistration += 1;
          throw new Error('portal handler broke');
        }
        if (${JSON.stringify(side)} === 'portal' && first && raw.type === 'result') {
          throw new Error('portal handler broke');
        }
        handler(raw);
      };
      if (first && bufferedReplay) registerBuffered = () => register(wrapped);
      else register(wrapped);
    };
    const onClose = server.channel.onClose.bind(server.channel);
    server.channel.onClose = (handler) => onClose((reason) => {
      if (first) closes.push(reason);
      handler(reason);
    });
    servers.push(server);
    return server;
  },
});
try {
  await executor.start();
  const outcome = await executor.execute({ requestId: 'fault-request', connectionId: 'c1',
    method: 'probe', payload: null });
  let rejectedSend = false;
  try { servers[0].channel.send({ type: 'hello' }); }
  catch { rejectedSend = true; }
  await executor.close();
  const exits = await Promise.all(servers.map((server) => server.exited));
  console.log(JSON.stringify({ test: 'summary', outcome, spawns: servers.length,
    closes, rejectedSend, exits, calls, exitCode: process.exitCode ?? 0,
    bufferedMessages, replayCalls, replayCallsDuringRegistration, firstSends,
    firstKills, oldExitObservedBeforeRestart }));
} finally {
  await executor.close();
  for (const server of servers) {
    if (server.lastExit()?.observed !== true) server.kill();
  }
}
`;
}

describe('IPC handler fault supervision over real Bun processes', () => {
  test.each([
    ['server', 'normal'],
    ['portal', 'normal'],
    ['server', 'hanging'],
    ['portal-replay', 'normal'],
  ] as const)(
    '%s fault retires the generation and keeps Portal exit clean (%s close)',
    async (side, closing) => {
      const portal = Bun.spawn({
        cmd: [process.execPath, '-e', portalCode(side, closing === 'hanging')],
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const output = new Response(portal.stdout).text();
      const errors = new Response(portal.stderr).text();
      try {
        const code = await withDeadline(
          portal.exited,
          PORTAL_EXIT_BUDGET_MS,
          'Portal did not finish fault recovery',
        );
        const [out, err] = await Promise.all([output, errors]);
        const logs = out
          .split('\n')
          .filter((line) => line.length > 0)
          .map((line) => parseJsonLine(line, 'fault recovery log'));
        const summary = logs.find((line) => line.test === 'summary');
        const faultSide = side === 'portal-replay' ? 'portal' : side;

        expect(code).toBe(0);
        expect(err).toBe('');
        expect(
          logs.filter((line) => line.code === 'IPC_HANDLER_FAILED'),
        ).toEqual([
          expect.objectContaining({
            level: 'error',
            side: faultSide,
            reason: `${faultSide} handler broke`,
          }),
        ]);
        expect(summary).toMatchObject({
          spawns: 2,
          rejectedSend: true,
          outcome: {
            ok: true,
            result: { replayCount: side === 'portal-replay' ? 0 : 1 },
          },
          exitCode: 0,
        });
        expect(summary?.closes).toHaveLength(1);
        expect(
          logs.filter((line) => line.msg === 'server process lost'),
        ).toHaveLength(1);
        const replays = logs.filter((line) => line.msg === 'request replayed');
        if (side === 'portal-replay') {
          expect(replays).toEqual([]);
          expect(summary).toMatchObject({
            bufferedMessages: 2,
            replayCalls: 1,
            replayCallsDuringRegistration: 1,
            firstSends: ['hello'],
            firstKills: 1,
            oldExitObservedBeforeRestart: true,
            closes: ['message handler failed: portal handler broke'],
          });
        } else {
          expect(replays).toEqual([
            expect.objectContaining({
              requestId: 'fault-request',
              replayCount: 1,
            }),
          ]);
        }
        if (side === 'server') {
          const faultIndex = logs.findIndex(
            (line) => line.code === 'IPC_HANDLER_FAILED',
          );
          const pid = logs[faultIndex]?.pid;
          const cleanupIndex = logs.findIndex(
            (line) =>
              line.pid === pid &&
              (closing === 'hanging'
                ? line.code === 'STORAGE_CLOSE_TIMEOUT'
                : line.stage === 'backend-closed'),
          );
          const entryIndex = logs.findIndex(
            (line) => line.pid === pid && line.stage === 'entry-failed',
          );
          expect(cleanupIndex).toBeGreaterThan(faultIndex);
          expect(entryIndex).toBeGreaterThan(cleanupIndex);
        }
        expect(summary?.exits).toEqual([
          expect.objectContaining({ observed: true }),
          { code: 0, signal: null, observed: true },
        ]);
      } finally {
        if (portal.exitCode === null) portal.kill();
      }
    },
    realProcessTestTimeout({
      waitsMs: [PORTAL_EXIT_BUDGET_MS],
      cleanupMs: EXIT_WAIT_TIMEOUT_MS,
    }),
  );

  test(
    'a startup abort listener throw exits 1 and may race with closed',
    async () => {
      const prepared = Promise.withResolvers<void>();
      const listenerRegistered = Promise.withResolvers<void>();
      const received: IpcMessage[] = [];
      const child = Bun.spawn({
        cmd: [process.execPath, '-e', ABORT_LISTENER_SERVER],
        ipc: (raw: unknown) => {
          const parsed = parseIpcMessage(raw);
          if (!parsed.ok) return;
          received.push(parsed.message);
          if (parsed.message.type === 'prepared') prepared.resolve();
        },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const reader = new LineReader(child.stdout);
      const logs: Record<string, unknown>[] = [];
      const output = (async () => {
        for (;;) {
          const line = await reader.nextLine();
          if (line === undefined) return;
          if (line.length === 0) continue;
          const parsed = parseJsonLine(line, 'startup abort listener log');
          logs.push(parsed);
          if (parsed.stage === 'abort-listener-registered')
            listenerRegistered.resolve();
        }
      })();
      const errors = new Response(child.stderr).text();

      try {
        child.send({ type: 'hello' });
        await withDeadline(
          prepared.promise,
          START_TIMEOUT_MS,
          'Server did not prepare',
        );
        child.send({ type: 'activate' });
        await withDeadline(
          listenerRegistered.promise,
          START_TIMEOUT_MS,
          'startup abort listener was not registered',
        );
        child.send({ type: 'shutdown', timeoutMs: 1000 });
        const [code, err] = await Promise.all([child.exited, errors, output]);

        expect(code).toBe(1);
        expect(err).toContain('abort listener exploded');
        expect(
          logs.filter((line) => line.stage === 'abort-listener-fired'),
        ).toHaveLength(1);
        expect(
          received.filter((message) => message.type === 'prepared'),
        ).toHaveLength(1);
        const closed = received.filter((message) => message.type === 'closed');
        expect(closed.length).toBeLessThanOrEqual(1);
        console.log(
          `[startup-abort-listener] exit=1 closedObserved=${String(closed.length > 0)}`,
        );
      } finally {
        if (child.exitCode === null) child.kill('SIGKILL');
        await Promise.all([child.exited, errors, output]);
      }
    },
    realProcessTestTimeout({
      waitsMs: [2 * START_TIMEOUT_MS, EXIT_WAIT_TIMEOUT_MS],
      cleanupMs: EXIT_WAIT_TIMEOUT_MS,
    }),
  );

  test(
    'the 5s default and injected abort budget preserve drain-before-close ordering',
    async () => {
      expect(ABORT_TIMEOUT_MS).toBe(5000);
      const prepared = Promise.withResolvers<void>();
      const ready = Promise.withResolvers<void>();
      const entryFailed = Promise.withResolvers<void>();
      const received: IpcMessage[] = [];
      const server = Bun.spawn({
        cmd: [process.execPath, '-e', ABORT_BUDGET_SERVER],
        ipc: (raw: unknown) => {
          const parsed = parseIpcMessage(raw);
          if (!parsed.ok) return;
          received.push(parsed.message);
          if (parsed.message.type === 'prepared') prepared.resolve();
          if (parsed.message.type === 'ready') ready.resolve();
        },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const reader = new LineReader(server.stdout);
      const logs: Record<string, unknown>[] = [];
      const output = (async () => {
        for (;;) {
          const line = await reader.nextLine();
          if (line === undefined) return;
          if (line.length === 0) continue;
          const parsed = parseJsonLine(line, 'abort budget log');
          logs.push(parsed);
          if (parsed.stage === 'entry-failed') entryFailed.resolve();
        }
      })();
      const errors = new Response(server.stderr).text();

      try {
        server.send({ type: 'hello' });
        await withDeadline(
          prepared.promise,
          START_TIMEOUT_MS,
          'Server did not prepare',
        );
        server.send({ type: 'activate' });
        await withDeadline(
          ready.promise,
          START_TIMEOUT_MS,
          'Server did not become ready',
        );
        const startedAt = performance.now();
        server.send({
          type: 'request',
          requestId: 'abort-budget-request',
          connectionId: 'c1',
          clientRequestId: 'c1-request',
          method: 'pending',
          payload: null,
          timeoutMs: 30_000,
          replayCount: 0,
        });
        await withDeadline(
          entryFailed.promise,
          TEST_ABORT_TIMEOUT_MS + 1000,
          'Server entry did not settle within the injected abort budget',
        );
        const elapsedMs = performance.now() - startedAt;
        const code = await server.exited;
        const err = await errors;
        await output;
        const stages = logs
          .filter(
            (line) =>
              line.code === 'IPC_HANDLER_FAILED' ||
              line.code === 'SHUTDOWN_DRAIN_TIMEOUT' ||
              line.code === 'STORAGE_CLOSE_TIMEOUT' ||
              line.stage !== undefined,
          )
          .map((line) => line.code ?? line.stage);

        expect(code).toBe(1);
        expect(err).toBe('');
        expect(elapsedMs).toBeGreaterThanOrEqual(TEST_ABORT_TIMEOUT_MS);
        expect(elapsedMs).toBeLessThan(TEST_ABORT_TIMEOUT_MS + 1000);
        expect(stages).toEqual([
          'IPC_HANDLER_FAILED',
          'request-started',
          'SHUTDOWN_DRAIN_TIMEOUT',
          'backend-close-called',
          'STORAGE_CLOSE_TIMEOUT',
          'entry-failed',
        ]);
        expect(
          logs.filter((line) => line.code === 'SHUTDOWN_DRAIN_TIMEOUT'),
        ).toEqual([
          expect.objectContaining({
            timeoutMs: TEST_ABORT_TIMEOUT_MS,
            pendingRequests: 1,
          }),
        ]);
        expect(
          logs.filter((line) => line.code === 'STORAGE_CLOSE_TIMEOUT'),
        ).toEqual([expect.objectContaining({ timeoutMs: 1 })]);
        expect(
          logs.filter((line) => line.stage === 'entry-failed'),
        ).toHaveLength(1);
        expect(received.map((message) => message.type)).toEqual([
          'prepared',
          'ready',
        ]);
      } finally {
        if (server.exitCode === null) server.kill('SIGKILL');
        await withDeadline(
          server.exited,
          EXIT_WAIT_TIMEOUT_MS,
          'Server cleanup did not finish',
        ).catch(() => undefined);
        await output;
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        2 * START_TIMEOUT_MS,
        TEST_ABORT_TIMEOUT_MS + 1000,
        EXIT_WAIT_TIMEOUT_MS,
      ],
      cleanupMs: EXIT_WAIT_TIMEOUT_MS,
    }),
  );

  test('a handler fault after shutdown starts only logs and preserves one successful close', async () => {
    const prepared = Promise.withResolvers<void>();
    const ready = Promise.withResolvers<void>();
    const received: IpcMessage[] = [];
    const server = Bun.spawn({
      cmd: [process.execPath, '-e', SERVER, 'shutdown-fault', 'normal'],
      ipc: (raw: unknown) => {
        const parsed = parseIpcMessage(raw);
        if (!parsed.ok) return;
        received.push(parsed.message);
        if (parsed.message.type === 'prepared') prepared.resolve();
        if (parsed.message.type === 'ready') ready.resolve();
      },
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const output = new Response(server.stdout).text();
    const errors = new Response(server.stderr).text();

    try {
      server.send({ type: 'hello' });
      await withDeadline(prepared.promise, WAIT_MS, 'Server did not prepare');
      server.send({ type: 'activate' });
      await withDeadline(ready.promise, WAIT_MS, 'Server did not become ready');
      server.send({ type: 'shutdown', timeoutMs: 1000 });
      const code = await withDeadline(
        server.exited,
        WAIT_MS,
        'Server did not finish shutdown after its handler fault',
      );
      const [out, err] = await Promise.all([output, errors]);
      const logs = out
        .split('\n')
        .filter((line) => line.length > 0)
        .map((line) => parseJsonLine(line, 'shutdown handler fault log'));

      expect(code).toBe(0);
      expect(err).toBe('');
      expect(received.map((message) => message.type)).toEqual([
        'prepared',
        'ready',
        'closed',
      ]);
      expect(received.filter((message) => message.type === 'closed')).toEqual([
        { type: 'closed', reason: 'shutdown' },
      ]);
      expect(logs.filter((line) => line.code === 'IPC_HANDLER_FAILED')).toEqual(
        [
          expect.objectContaining({
            level: 'error',
            side: 'server',
            reason: 'shutdown handler broke',
          }),
        ],
      );
      expect(
        logs
          .filter((line) => line.stage !== undefined)
          .map((line) => line.stage),
      ).toEqual(['backend-close-called', 'backend-closed', 'entry-completed']);
      expect(
        logs.filter(
          (line) =>
            line.code === 'SHUTDOWN_DRAIN_TIMEOUT' ||
            line.code === 'STORAGE_CLOSE_TIMEOUT',
        ),
      ).toEqual([]);
      const shutdownIndex = logs.findIndex(
        (line) => line.msg === 'server shutting down' && line.budgetMs === 1000,
      );
      const faultIndex = logs.findIndex(
        (line) => line.code === 'IPC_HANDLER_FAILED',
      );
      const closeIndex = logs.findIndex(
        (line) => line.stage === 'backend-closed',
      );
      expect(shutdownIndex).toBeGreaterThanOrEqual(0);
      expect(faultIndex).toBeGreaterThan(shutdownIndex);
      expect(closeIndex).toBeGreaterThan(faultIndex);
    } finally {
      if (server.exitCode === null) server.kill();
    }
  });
});

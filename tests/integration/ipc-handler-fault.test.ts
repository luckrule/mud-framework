import { describe, expect, test } from 'bun:test';

import { parseJsonLine, withDeadline } from 'mud-framework-test-support';

import type { IpcMessage } from '../../packages/core/src/ipc/protocol.ts';
import { parseIpcMessage } from '../../packages/core/src/ipc/protocol.ts';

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

const SERVER = `
const { runServerProcessWithTestOptions } = await import(${JSON.stringify(SERVER_URL)});
const { MemoryStorageBackend } = await import(${JSON.stringify(BACKEND_URL)});
const { createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const broken = process.argv[1] === 'broken';
const duringShutdown = process.argv[1] === 'shutdown-fault';
const logger = createJsonLogger({ bindings: { pid: process.pid } });
const backend = new MemoryStorageBackend();
const close = backend.close.bind(backend);
backend.close = async () => {
  if (broken && process.argv[2] === 'hanging') await new Promise(() => undefined);
  await Bun.sleep(10);
  await close();
  logger.info({ stage: 'backend-closed' }, 'fault cleanup finished');
};
let replayCount;
try {
  await runServerProcessWithTestOptions({
    logger, timeoutMs: 3000, abortTimeoutMs: 50, createBackend: () => backend,
    extensions: [{ name: 'probe', register(registrar) {
      registrar.register('probe', () => Promise.resolve({ replayCount }), { access: 'public' });
    } }],
    wrapChannel: (channel) => ({
      ...channel,
      onMessage: (handler) => channel.onMessage((raw) => {
        if (raw.type === 'request') {
          replayCount = raw.replayCount;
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

function portalCode(side: 'server' | 'portal', hangingClose: boolean): string {
  return `
const { spawnBunServer, IpcExecutor, createJsonLogger } = await import(${JSON.stringify(CORE_URL)});
const logger = createJsonLogger({ level: 'debug' });
const servers = [];
let calls = 0;
const closes = [];
const executor = new IpcExecutor({
  timeoutMs: 3000, startTimeoutMs: 2000, shutdownTimeoutMs: 100,
  restartBackoffMs: 1, maxReplays: 1, logger,
  spawn() {
    const first = servers.length === 0;
    const server = spawnBunServer({
      command: [process.execPath, '-e', ${JSON.stringify(SERVER)},
        ${JSON.stringify(side)} === 'server' && first ? 'broken' : 'healthy',
        ${hangingClose} ? 'hanging' : 'normal'],
      logger,
    });
    const register = server.channel.onMessage.bind(server.channel);
    server.channel.onMessage = (handler) => register((raw) => {
      calls += 1;
      if (${JSON.stringify(side)} === 'portal' && first && raw.type === 'result') {
        throw new Error('portal handler broke');
      }
      handler(raw);
    });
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
    closes, rejectedSend, exits, calls, exitCode: process.exitCode ?? 0 }));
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
          WAIT_MS,
          'Portal did not finish fault recovery',
        );
        const [out, err] = await Promise.all([output, errors]);
        const logs = out
          .split('\n')
          .filter((line) => line.length > 0)
          .map((line) => parseJsonLine(line, 'fault recovery log'));
        const summary = logs.find((line) => line.test === 'summary');

        expect(code).toBe(0);
        expect(err).toBe('');
        expect(
          logs.filter((line) => line.code === 'IPC_HANDLER_FAILED'),
        ).toEqual([
          expect.objectContaining({
            level: 'error',
            side,
            reason: `${side} handler broke`,
          }),
        ]);
        expect(summary).toMatchObject({
          spawns: 2,
          rejectedSend: true,
          outcome: { ok: true, result: { replayCount: 1 } },
          exitCode: 0,
        });
        expect(summary?.closes).toHaveLength(1);
        expect(
          logs.filter((line) => line.msg === 'server process lost'),
        ).toHaveLength(1);
        expect(logs.filter((line) => line.msg === 'request replayed')).toEqual([
          expect.objectContaining({
            requestId: 'fault-request',
            replayCount: 1,
          }),
        ]);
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
    10000,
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
      ).toEqual(['backend-closed', 'entry-completed']);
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

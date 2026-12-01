import { describe, expect, test } from 'bun:test';

import { parseJsonLine, withDeadline } from 'mud-framework-test-support';

import {
  createInMemoryChannelPair,
  IpcChannelClosedError,
} from '../../ipc/channel.ts';
import { parseIpcMessage } from '../../ipc/protocol.ts';
import type { ServerExitStatus, SpawnedServer } from '../../ipc/spawn-port.ts';
import { createJsonLogger } from '../../logging/json-logger.ts';
import { readyMessage, request, waitFor } from '../../testing/ipc-executor.ts';
import { IpcExecutor } from './ipc-executor.ts';

describe('IpcExecutor handler fault recovery with in-memory channels', () => {
  test.each(['portal', 'server'] as const)(
    '%s fault keeps the writer barrier and spends the replay allowance',
    async (side) => {
      const lines: string[] = [];
      const logger = createJsonLogger({
        level: 'debug',
        sink: (line) => lines.push(line),
      });
      const servers: SpawnedServer[] = [];
      const received: number[][] = [];
      let kills = 0;
      const firstExit = Promise.withResolvers<ServerExitStatus>();
      const executor = new IpcExecutor({
        timeoutMs: 2000,
        startTimeoutMs: 1000,
        shutdownTimeoutMs: 20,
        maxReplays: 1,
        logger,
        spawn: () => {
          const generation = servers.length;
          const [portal, server] = createInMemoryChannelPair({ logger });
          const exit =
            generation === 0
              ? firstExit
              : Promise.withResolvers<ServerExitStatus>();
          let recorded: ServerExitStatus | undefined;
          const finish = (status: ServerExitStatus): void => {
            recorded = status;
            exit.resolve(status);
          };
          const attempts: number[] = [];
          received.push(attempts);
          const handle: SpawnedServer = {
            channel: portal,
            exited: exit.promise,
            lastExit: () => recorded,
            kill: () => {
              kills += 1;
            },
          };
          if (generation === 0 && side === 'portal') {
            const register = portal.onMessage.bind(portal);
            portal.onMessage = (handler) =>
              register((raw) => {
                const parsed = parseIpcMessage(raw);
                if (parsed.ok && parsed.message.type === 'result') {
                  throw new Error('portal handler broke');
                }
                handler(raw);
              });
          }
          server.onMessage((raw) => {
            const parsed = parseIpcMessage(raw);
            if (!parsed.ok) return;
            const message = parsed.message;
            switch (message.type) {
              case 'hello':
                server.send({ type: 'prepared', pid: 100 + generation });
                return;
              case 'activate':
                server.send(readyMessage(2000, 100 + generation));
                return;
              case 'request':
                attempts.push(message.replayCount);
                if (generation === 0 && side === 'server') {
                  throw new Error('server handler broke');
                }
                server.send({
                  type: 'result',
                  requestId: message.requestId,
                  ok: true,
                  result: 'recovered',
                });
                return;
              case 'shutdown':
                server.send({ type: 'closed', reason: 'shutdown' });
                finish({ code: 0, signal: null, observed: true });
                server.close();
                break;
              case 'cancel':
              case 'closed':
              case 'prepared':
              case 'ready':
              case 'result':
                break;
            }
          });
          servers.push(handle);
          return handle;
        },
      });

      try {
        await executor.start();
        const outcome = executor.execute(request());
        await waitFor(() => kills === 1);
        expect(servers).toHaveLength(1);
        expect(() => servers[0]?.channel.send({ type: 'hello' })).toThrow(
          IpcChannelClosedError,
        );
        firstExit.resolve({ code: 1, signal: null, observed: true });

        expect(
          await withDeadline(outcome, 2000, 'faulted request did not recover'),
        ).toEqual({ ok: true, result: 'recovered' });
        expect(servers).toHaveLength(2);
        expect(received).toEqual([[0], [1]]);
        const logs = lines.map((line) =>
          parseJsonLine(line, 'memory fault log'),
        );
        expect(
          logs.filter((line) => line.code === 'IPC_HANDLER_FAILED'),
        ).toEqual([
          expect.objectContaining({
            level: 'error',
            side,
            reason: `${side} handler broke`,
          }),
        ]);
        expect(
          logs.filter((line) => line.msg === 'server process lost'),
        ).toHaveLength(1);
      } finally {
        firstExit.resolve({ code: 1, signal: null, observed: true });
        await executor.close();
      }
    },
  );
});

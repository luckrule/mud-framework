import { describe, expect, test } from 'bun:test';

import { withDeadline } from 'mud-framework-test-support';

import { createProcessChannel } from '../ipc/bun-child.ts';
import type { IpcChannel } from '../ipc/channel.ts';
import { createInMemoryChannelPair } from '../ipc/channel.ts';
import { createJsonLogger } from '../logging/json-logger.ts';
import { BusinessError } from '../shared/wire-codes.ts';
import type { StorageBackend } from '../storage/types.ts';
import {
  isRecord,
  rejectionOf,
  throwingLogger,
  tick,
} from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import {
  echoRegistration,
  fieldsOf,
  parseLine,
  requestMessage,
  results,
  sendRaw,
  startServer,
} from '../testing/server-process.ts';
import {
  ServerChannelClosedError,
  runServerProcessWithTestOptions,
} from './server-process.ts';

describe('createProcessChannel singleton', () => {
  test('refuses a second channel in the same process', () => {
    // `process.send` and the `message`/`disconnect` events are process-global,
    // so a second channel would add a second listener and deliver every inbound
    // message to both — two Servers executing the same request.
    //
    // `bun test` has no `process.send`, so construction logs `IPC_UNAVAILABLE`;
    // a throwing logger proves that warn cannot change the singleton result.
    createProcessChannel({ logger: throwingLogger() });

    expect(() => createProcessChannel({ logger: throwingLogger() })).toThrow(
      /already exists/,
    );
  });
});

/**
 * A running Server whose link close always throws, as an injected channel
 * may. `readParentPid` turns on the parent-liveness poll.
 */
function serverWithRefusingClose(readParentPid?: () => number) {
  const [portal, serverChannel] = createInMemoryChannelPair();
  portal.onMessage((raw) => {
    if (isRecord(raw) && raw.type === 'prepared') {
      portal.send({ type: 'activate' });
    }
  });
  const lines: string[] = [];
  let closes = 0;
  const channel: IpcChannel = {
    send: (message) => serverChannel.send(message),
    onMessage: (handler) => serverChannel.onMessage(handler),
    onClose: (handler) => serverChannel.onClose(handler),
    close: (reason) => {
      closes += 1;
      serverChannel.close(reason);
      throw new Error('the portal link refused to close');
    },
  };
  const done = runServerProcessWithTestOptions({
    createBackend: () => new MemoryStorageBackend(),
    extensions: [{ name: 'echo', register: echoRegistration }],
    timeoutMs: 1000,
    logger: createJsonLogger({ sink: (line) => lines.push(line) }),
    channel,
    parentCheckIntervalMs: readParentPid === undefined ? 0 : 5,
    readParentPid,
  });
  portal.send({ type: 'hello' });
  return {
    portal,
    done,
    logs: () => lines.map(parseLine),
    closes: () => closes,
  };
}

describe('runServerProcess lifecycle', () => {
  test('rejects when the link closes without shutdown', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
    });
    await tick();

    harness.portal.close('portal gone');

    const error = await rejectionOf(harness.done);
    if (!(error instanceof ServerChannelClosedError)) {
      throw new Error(`expected ServerChannelClosedError, got ${error.name}`);
    }
    expect(error.reason).toBe('portal gone');
  });

  test('logs a warning for an invalid message and keeps running', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
    });
    await tick();

    sendRaw(harness.portal, { type: 'nonsense' });
    sendRaw(harness.portal, { type: 'request' });
    harness.portal.send(requestMessage());
    await tick();

    expect(results(harness.messages)).toEqual([
      { type: 'result', requestId: 'req-1', ok: true, result: 'hi' },
    ]);
    const rejected = harness
      .logs()
      .filter((line) => line.code === 'INVALID_IPC_MESSAGE');
    expect(rejected).toHaveLength(2);
    expect(rejected[0]?.reason).toContain('nonsense');
    await harness.stop();
  });

  test('logs a business refusal at warn and a framework failure at error', async () => {
    const harness = startServer({
      extensions: [
        {
          name: 'failures',
          register: (dispatcher) => {
            dispatcher.register(
              'denied',
              () =>
                Promise.reject(
                  new BusinessError('PLAYER_NOT_FOUND', 'no such player'),
                ),
              { access: 'public' },
            );
            dispatcher.register(
              'explode',
              () => Promise.reject(new Error('internal boom')),
              { access: 'public' },
            );
          },
        },
      ],
    });
    await tick();

    harness.portal.send(requestMessage({ method: 'denied' }));
    harness.portal.send(
      requestMessage({ requestId: 'req-2', method: 'explode' }),
    );
    await tick();

    // An expected business refusal must not be recorded at error
    // level. `PLAYER_NOT_FOUND` is not a framework code, so it is a refusal.
    const failures = harness
      .logs()
      .filter((line) => line.msg === 'request failed');
    expect(failures.map((line) => [line.code, line.level])).toEqual([
      ['PLAYER_NOT_FOUND', 'warn'],
      ['INTERNAL_ERROR', 'error'],
    ]);
    await harness.stop();
  });

  test('aborts within a fixed short budget when the channel closes with a stuck handler', async () => {
    // The bug this covers: the abort budget was `2 * timeoutMs`, which is four
    // minutes at `timeoutMs = 60s`. A Portal that died is not waiting for this
    // process, and every extra second is a second of two writers.
    const release = Promise.withResolvers<void>();
    const inner = new MemoryStorageBackend();
    const backend: StorageBackend = {
      capabilities: () => inner.capabilities(),
      transaction: (fn) => inner.transaction(fn),
      async close(): Promise<void> {
        await release.promise;
        await inner.close();
      },
    };
    const harness = startServer({
      backend,
      timeoutMs: 60_000,
      abortTimeoutMs: 20,
      extensions: [
        {
          name: 'stuck',
          register: (dispatcher) => {
            dispatcher.register(
              'stuck',
              async () => {
                await release.promise;
                return 'late';
              },
              { access: 'public' },
            );
          },
        },
      ],
    });
    await tick();

    harness.portal.send(requestMessage({ method: 'stuck' }));
    await tick();
    const started = Date.now();
    harness.portal.close('portal died');

    const error = await rejectionOf(harness.done);

    expect(error).toBeInstanceOf(ServerChannelClosedError);
    // Not four minutes: the fixed abort budget, injected here as 20ms per step.
    expect(Date.now() - started).toBeLessThan(2000);
    const drainTimeouts = harness
      .logs()
      .filter((line) => line.code === 'SHUTDOWN_DRAIN_TIMEOUT');
    expect(drainTimeouts).toHaveLength(1);
    expect(drainTimeouts[0]?.timeoutMs).toBe(20);
    release.resolve();
    await tick();
  });

  test('a throwing channel close during abort still rejects run() instead of hanging', async () => {
    // The parent is gone but the link is still open, so the abort's own close
    // is the one that has to end the process.
    let parentPid = 1000;
    const server = serverWithRefusingClose(() => parentPid);
    await tick();

    parentPid = 2000;
    const error = await withDeadline(
      rejectionOf(server.done),
      1000,
      'run() did not settle after a throwing channel close',
    );

    expect(error).toBeInstanceOf(ServerChannelClosedError);
    const logged = server
      .logs()
      .filter((line) => line.code === 'IPC_CLOSE_FAILED');
    expect(logged).toEqual([
      expect.objectContaining({ level: 'error', stage: 'abort' }),
    ]);
    expect(fieldsOf(logged[0])).toEqual(['code', 'reason', 'stage']);
    expect(logged[0]?.reason).toContain('refused to close');
  });

  test('does not close a link Portal closed before the abort', async () => {
    const server = serverWithRefusingClose();
    await tick();

    server.portal.close('portal died');
    const error = await withDeadline(
      rejectionOf(server.done),
      1000,
      'run() did not settle after the link closed',
    );

    expect(error).toBeInstanceOf(ServerChannelClosedError);
    // Closing it again could only report a failure that did not happen.
    expect(server.closes()).toBe(0);
    expect(
      server.logs().filter((line) => line.code === 'IPC_CLOSE_FAILED'),
    ).toEqual([]);
  });

  test('a throwing channel close at the end of a shutdown still resolves run()', async () => {
    const server = serverWithRefusingClose();
    await tick();

    server.portal.send({ type: 'shutdown', timeoutMs: 1000 });
    await withDeadline(
      server.done,
      1000,
      'run() did not resolve after a throwing channel close',
    );

    const logs = server.logs();
    const failures = logs.filter((line) => line.code === 'IPC_CLOSE_FAILED');
    expect(failures).toEqual([
      expect.objectContaining({ level: 'error', stage: 'shutdown' }),
    ]);
    expect(fieldsOf(failures[0])).toEqual(['code', 'reason', 'stage']);
    // A link that would not close is not the shutdown flow failing: the flow
    // still ends the way an orderly shutdown does.
    expect(logs.filter((line) => line.code === 'SHUTDOWN_FAILED')).toEqual([]);
    expect(
      logs.filter((line) => line.msg === 'server process stopped'),
    ).toHaveLength(1);
  });

  test('aborts when the parent process is gone', async () => {
    // `disconnect` does not fire for an abrupt parent death, so the poll is the
    // only signal an orphan gets; without it the process keeps writing.
    let parentPid = 1000;
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
      parentCheckIntervalMs: 10,
      readParentPid: () => parentPid,
    });
    await tick();

    parentPid = 2000;
    const error = await rejectionOf(harness.done);

    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(error.message).toContain('parent process is gone');
    const logged = harness
      .logs()
      .filter((line) => line.code === 'IPC_PARENT_GONE');
    expect(logged).toHaveLength(1);
    expect(logged[0]?.level).toBe('error');
  });
});

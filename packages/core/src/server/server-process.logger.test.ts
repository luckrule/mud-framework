import { describe, expect, test } from 'bun:test';

import type { StorageBackend } from '../storage/types.ts';
import { rejectionOf, throwingLogger, tick } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import {
  echoRegistration,
  received,
  requestMessage,
  results,
  startServer,
} from '../testing/server-process.ts';
import { ServerStartupError } from './server-startup.ts';

describe('ServerProcess logger safety', () => {
  test('preserves startup failure when logging and close error coercion throw', async () => {
    const original = new ServerStartupError('extension refused');
    const closeError = Object.defineProperty(
      new Error('close failed'),
      'message',
      {
        value: {
          [Symbol.toPrimitive]() {
            throw new Error('close error coercion failed');
          },
        },
      },
    );
    const inner = new MemoryStorageBackend();
    const backend: StorageBackend = {
      capabilities: () => inner.capabilities(),
      transaction: (fn) => inner.transaction(fn),
      close: async () => {
        await inner.close();
        throw closeError;
      },
    };
    const harness = startServer({
      backend,
      logger: throwingLogger(),
      extensions: [
        {
          name: 'refusing',
          register: () => {
            throw original;
          },
        },
      ],
    });

    const error = await rejectionOf(harness.done);

    expect(error).toBe(original);
    expect(() => inner.capabilities()).toThrow('storage backend is closed');
    expect(received(harness.messages).map((message) => message.type)).toEqual([
      'prepared',
    ]);
  });

  test('reaches ready, answers a request and shuts down when the logger throws', async () => {
    const harness = startServer({
      extensions: [{ name: 'echo', register: echoRegistration }],
      logger: throwingLogger(),
    });
    await tick();

    expect(
      received(harness.messages).filter((message) => message.type === 'ready'),
    ).toHaveLength(1);

    harness.portal.send(requestMessage());
    await tick();
    expect(results(harness.messages)).toEqual([
      { type: 'result', requestId: 'req-1', ok: true, result: 'hi' },
    ]);

    harness.portal.send({ type: 'shutdown', timeoutMs: 100 });
    await harness.done;
  }, 2000);
});

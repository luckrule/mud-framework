import { describe, expect, test } from 'bun:test';

import type { IpcChannel } from '../ipc/channel.ts';
import { rejectionOf, tick } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import {
  echoRegistration,
  received,
  requestMessage,
  results,
} from '../testing/server-process.ts';
import {
  activate,
  activationHarness,
  hello,
} from './server-process.activation.support.ts';
import { ServerChannelClosedError } from './server-process.ts';

describe('runServerProcess inbound registration', () => {
  test('the first IPC handlers forward to the active runner and close path', async () => {
    const backend = new MemoryStorageBackend();
    const messageHandlers: Parameters<IpcChannel['onMessage']>[0][] = [];
    const closeHandlers: Parameters<IpcChannel['onClose']>[0][] = [];
    const h = activationHarness({
      createBackend: () => Promise.resolve(backend),
      extensions: [{ name: 'echo', register: echoRegistration }],
      wrapChannel: (channel) => ({
        ...channel,
        onMessage: (handler) => {
          messageHandlers.push(handler);
          channel.onMessage(handler);
        },
        onClose: (handler) => {
          closeHandlers.push(handler);
          channel.onClose(handler);
        },
      }),
    });

    hello(h);
    activate(h);
    await tick();

    try {
      const firstMessage = messageHandlers[0];
      const firstClose = closeHandlers[0];
      if (firstMessage === undefined || firstClose === undefined) {
        throw new Error('initial IPC handlers were not installed');
      }
      firstMessage(requestMessage({ payload: 'first handler still routes' }));
      await tick();
      expect(results(h.messages)).toEqual([
        {
          type: 'result',
          requestId: 'req-1',
          ok: true,
          result: 'first handler still routes',
        },
      ]);

      firstClose('first close still routes');
      const error = await rejectionOf(h.done);
      expect(error).toBeInstanceOf(ServerChannelClosedError);
      expect(error.message).toContain('first close still routes');
      expect(() => backend.capabilities()).toThrow('storage backend is closed');
    } finally {
      await h.stop();
    }
  });

  test('registers each IPC forwarder only once across activation', async () => {
    let messageRegistrations = 0;
    let closeRegistrations = 0;
    const h = activationHarness({
      wrapChannel: (channel) => ({
        ...channel,
        onMessage: (handler) => {
          messageRegistrations += 1;
          channel.onMessage(handler);
        },
        onClose: (handler) => {
          closeRegistrations += 1;
          channel.onClose(handler);
        },
      }),
    });

    hello(h);
    activate(h);
    await tick();

    try {
      expect(received(h.messages).map((message) => message.type)).toEqual([
        'prepared',
        'ready',
      ]);
      expect(messageRegistrations).toBe(1);
      expect(closeRegistrations).toBe(1);
    } finally {
      await h.stop();
    }
  });

  test.each(['onMessage', 'onClose'] as const)(
    'preserves the first %s registration failure before opening storage',
    async (setter) => {
      const cause = new Error('channel unavailable');
      const original = new Error('initial registration refused', { cause });
      const h = activationHarness({
        wrapChannel: (channel) => ({
          ...channel,
          onMessage: (handler) => {
            if (setter === 'onMessage') {
              throw original;
            }
            channel.onMessage(handler);
          },
          onClose: (handler) => {
            if (setter === 'onClose') {
              throw original;
            }
            channel.onClose(handler);
          },
        }),
      });

      const error = await rejectionOf(h.done);

      expect(error).toBe(original);
      expect(error.cause).toBe(cause);
      expect(h.created()).toBe(0);
      expect(h.messages).toEqual([]);
      expect(() => hello(h)).toThrow(/closed/);
    },
  );
});

import { describe, expect, jest, test } from 'bun:test';
import { getEventListeners } from 'node:events';

import { rejectionOf, withDeadline } from './assertions.ts';
import { nextMessage, openClient } from './ws-client.ts';

async function withSocket(
  use: (socket: WebSocket) => Promise<void>,
): Promise<void> {
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch(request, listener) {
      return listener.upgrade(request)
        ? undefined
        : new Response('upgrade required', { status: 400 });
    },
    websocket: { message() {} },
  });
  let socket: WebSocket | undefined;
  try {
    socket = await openClient(`ws://127.0.0.1:${server.port}/`, {
      timeoutMs: 1000,
    });
    await use(socket);
  } finally {
    socket?.close();
    await server.stop(true);
  }
}

function listenerCounts(socket: WebSocket): number[] {
  return ['message', 'error', 'close'].map(
    (type) => getEventListeners(socket, type).length,
  );
}

const unrelated = (): void => {};

describe('nextMessage', () => {
  test.each([
    ['error', 'socket errored before a reply arrived'],
    ['invalid', 'unexpected message type: number'],
    ['close', 'socket closed before a reply arrived'],
  ])('%s rejects and removes every owned listener', async (event, message) => {
    await withSocket(async (socket) => {
      const reply = rejectionOf(nextMessage(socket));
      socket.dispatchEvent(
        event === 'invalid'
          ? new MessageEvent('message', { data: 42 })
          : new Event(event),
      );
      const error = await withDeadline(reply, 100, 'wait rejected');
      expect(error.message).toBe(message);
      expect(listenerCounts(socket)).toEqual([0, 0, 0]);
    });
  });

  test.each([false, true])(
    'abandoning a wait releases listeners (already aborted: %p)',
    async (alreadyAborted) => {
      await withSocket(async (socket) => {
        const controller = new AbortController();
        const reason = new Error('caller abandoned reply');
        if (alreadyAborted) {
          controller.abort(reason);
        }
        const reply = rejectionOf(
          nextMessage(socket, { signal: controller.signal }),
        );
        controller.abort(reason);
        expect(await withDeadline(reply, 100, 'abandoned wait rejected')).toBe(
          reason,
        );
        expect(listenerCounts(socket)).toEqual([0, 0, 0]);
        expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0);
      });
    },
  );

  test('a non-Error abort reason still rejects with an Error', async () => {
    await withSocket(async (socket) => {
      const controller = new AbortController();
      const reply = rejectionOf(
        nextMessage(socket, { signal: controller.signal }),
      );
      controller.abort('caller gave up');
      const error = await withDeadline(reply, 100, 'abandoned wait rejected');
      expect(error.message).toBe('reply wait aborted');
      expect(error.cause).toBe('caller gave up');
      expect(listenerCounts(socket)).toEqual([0, 0, 0]);
    });
  });

  test('a wait on an already closed socket rejects at once without listeners', async () => {
    await withSocket(async (socket) => {
      const closed = Promise.withResolvers<void>();
      socket.addEventListener('close', () => closed.resolve(), { once: true });
      socket.close();
      await withDeadline(closed.promise, 1000, 'socket closed');
      const error = await withDeadline(
        rejectionOf(nextMessage(socket)),
        100,
        'wait on a closed socket rejected',
      );
      expect(error.message).toBe('socket closed before a reply arrived');
      expect(listenerCounts(socket)).toEqual([0, 0, 0]);
    });
  });

  test('a wait on a closing socket rejects at once without listeners', async () => {
    await withSocket(async (socket) => {
      socket.close();
      expect(socket.readyState).toBe(WebSocket.CLOSING);
      const wait = nextMessage(socket);
      const rejected = rejectionOf(wait);
      expect(Bun.peek.status(wait)).toBe('rejected');
      expect((await rejected).message).toBe(
        'socket closed before a reply arrived',
      );
      expect(listenerCounts(socket)).toEqual([0, 0, 0]);
    });
  });

  test.each([false, true])(
    'repeated replies remove only the listeners owned by each wait (shared signal: %p)',
    async (withSignal) => {
      await withSocket(async (socket) => {
        const shared = new AbortController();
        socket.addEventListener('error', unrelated);
        try {
          for (let index = 0; index < 20; index += 1) {
            const reply = nextMessage(
              socket,
              withSignal ? { signal: shared.signal } : {},
            );
            socket.dispatchEvent(
              new MessageEvent('message', { data: 'reply' }),
            );
            expect(await reply).toBe('reply');
            expect(listenerCounts(socket)).toEqual([0, 1, 0]);
            expect(getEventListeners(shared.signal, 'abort')).toHaveLength(0);
          }
        } finally {
          socket.removeEventListener('error', unrelated);
        }
      });
    },
  );
});

describe('openClient', () => {
  test('a connection that never opens is bounded by default', async () => {
    const listener = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: { data() {} },
    });
    const url = `ws://127.0.0.1:${listener.port}/`;
    // Fake timers so the 5s default costs no wall-clock time.
    jest.useFakeTimers();
    try {
      const client = openClient(url);
      const rejected = rejectionOf(client);
      jest.advanceTimersByTime(4999);
      expect(Bun.peek.status(client)).toBe('pending');
      jest.advanceTimersByTime(1);
      expect(Bun.peek.status(client)).toBe('rejected');
      expect((await rejected).message).toBe(
        `connection to ${url} timed out after 5000ms`,
      );
    } finally {
      jest.useRealTimers();
      listener.stop(true);
    }
  });
});

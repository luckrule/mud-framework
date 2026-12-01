import { expect, test } from 'bun:test';

import { GameClient } from './client-lib.ts';

class ControlledSocket extends EventTarget {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static latest: ControlledSocket | undefined;

  readyState: number = ControlledSocket.CONNECTING;
  closeCalls = 0;
  readonly sent: string[] = [];

  constructor(_url: string | URL) {
    super();
    ControlledSocket.latest = this;
  }

  open(): void {
    this.readyState = ControlledSocket.OPEN;
    this.dispatchEvent(new Event('open'));
  }

  send(data: string): void {
    this.sent.push(data);
  }

  receive(data: unknown): void {
    this.dispatchEvent(new MessageEvent('message', { data }));
  }

  close(): void {
    this.closeCalls += 1;
    this.readyState = ControlledSocket.CLOSING;
  }

  finishClose(): void {
    this.readyState = ControlledSocket.CLOSED;
    this.dispatchEvent(new Event('close'));
  }
}

async function withClient(
  run: (client: GameClient, socket: ControlledSocket) => Promise<void>,
  timeoutMs = 5000,
): Promise<void> {
  const nativeWebSocket = Object.getOwnPropertyDescriptor(
    globalThis,
    'WebSocket',
  );
  if (nativeWebSocket === undefined) {
    throw new Error('expected a global WebSocket constructor');
  }
  // Only the browser socket boundary is replaced; the client remains real.
  Object.defineProperty(globalThis, 'WebSocket', {
    configurable: true,
    writable: true,
    value: ControlledSocket,
  });
  let socket: ControlledSocket | undefined;
  try {
    const connecting = GameClient.connect({
      url: 'ws://game.test/',
      timeoutMs,
    });
    socket = ControlledSocket.latest;
    if (socket === undefined) {
      throw new Error('expected a socket');
    }
    socket.open();
    await run(await connecting, socket);
  } finally {
    socket?.finishClose();
    ControlledSocket.latest = undefined;
    Object.defineProperty(globalThis, 'WebSocket', nativeWebSocket);
  }
}

/** Runs `action` in a timer callback, so it keeps its place in timer order. */
function afterDelay(delayMs: number, action: () => void): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(() => {
      action();
      resolve();
    }, delayMs);
  });
}

test.each(['connect', 'nextEvent'] as const)(
  '%s rejects a timeout above the platform timer limit',
  async (operation) => {
    await withClient(async (client) => {
      expect(() => {
        const waiting =
          operation === 'connect'
            ? GameClient.connect({
                url: 'ws://game.test/',
                timeoutMs: 2_147_483_648,
              })
            : client.nextEvent(() => true, 2_147_483_648);
        void waiting.catch(() => undefined);
        if (operation === 'connect') {
          ControlledSocket.latest?.finishClose();
        }
      }).toThrow(RangeError);
    });
  },
);

test.each([0, -1, NaN, Infinity, -Infinity])(
  'connect and nextEvent still reject invalid timeout %d',
  async (timeoutMs) => {
    await withClient(async (client) => {
      expect(() =>
        GameClient.connect({ url: 'ws://game.test/', timeoutMs }),
      ).toThrow(RangeError);
      expect(() => client.nextEvent(() => true, timeoutMs)).toThrow(RangeError);
    });
  },
);

test.each([0.5, 2_147_483_647])(
  'accepts timeout %d for connection, requests and events',
  async (timeoutMs) => {
    await withClient(async (client, socket) => {
      const call = client.call(
        'game.look',
        { room: 'square' },
        'bounded-request',
      );
      const event = client.nextEvent(() => true, timeoutMs);
      expect(socket.sent).toEqual([
        '{"id":"bounded-request","method":"game.look","payload":{"room":"square"}}',
      ]);

      socket.receive(
        '{"id":"bounded-request","ok":true,"result":{"room":"square"}}',
      );
      socket.receive(
        '{"kind":"event","eventId":"move:0","event":"room.left","payload":{"player":"mover"}}',
      );
      expect(await call).toEqual({ room: 'square' });
      expect(await event).toEqual({
        eventId: 'move:0',
        event: 'room.left',
        payload: { player: 'mover' },
      });
    }, timeoutMs);
  },
);

test('unknown frames do not settle calls or consume the next valid event', async () => {
  await withClient(async (client, socket) => {
    let settled = false;
    const call = client
      .call('game.move', undefined, 'known-request')
      .finally(() => {
        settled = true;
      })
      .catch((error: unknown) => error);
    const event = client.nextEvent();
    for (const frame of [
      'not JSON',
      '{}',
      '{"kind":"event","eventId":"","event":"room.left"}',
      '{"id":"known-request","ok":false}',
      '{"id":"other-request","ok":true,"result":{}}',
      '{"kind":"future-frame","id":"known-request","ok":true,"result":"unexpected"}',
      '{"kind":"future-frame","id":"known-request","ok":false,"error":{"code":"UNEXPECTED","message":"unexpected"}}',
      '{"kind":null,"id":"known-request","ok":true,"result":"unexpected"}',
      new Uint8Array([1, 2]),
    ]) {
      socket.receive(frame);
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(settled).toBe(false);

    socket.receive(
      '{"id":"known-request","ok":false,"error":{"code":"NO_EXIT","message":"no exit here"}}',
    );
    socket.receive(
      '{"kind":"event","eventId":"say:0","event":"room.say","payload":{"text":"hello"}}',
    );
    expect(await call).toMatchObject({
      name: 'GameClientError',
      code: 'NO_EXIT',
      message: 'no exit here',
    });
    expect(await event).toEqual({
      eventId: 'say:0',
      event: 'room.say',
      payload: { text: 'hello' },
    });
  });
});

test('a call the default codec would reject is refused before it is sent', async () => {
  await withClient(async (client, socket) => {
    const refused = await client
      .call('', undefined, 'no-method')
      .catch((error: unknown) => error);
    expect(refused).toMatchObject({
      name: 'GameClientError',
      code: 'INVALID_ENVELOPE',
    });
    expect(socket.sent).toEqual([]);

    const call = client.call('game.look', undefined, 'no-method');
    socket.receive('{"id":"no-method","ok":true,"result":"looked"}');
    expect(await call).toBe('looked');
  });
});

test('a late answer to a timed-out attempt does not settle a retry under the same id', async () => {
  await withClient(async (client, socket) => {
    const request =
      '{"id":"move-1","method":"game.move","payload":{"direction":"north"}}';
    const first = client
      .call('game.move', { direction: 'north' }, 'move-1')
      .catch((error: unknown) => error);
    expect(await first).toMatchObject({ code: 'CLIENT_TIMEOUT' });

    const retry = client
      .call('game.move', { direction: 'north' }, 'move-1')
      .catch((error: unknown) => error);
    socket.receive('{"id":"move-1","ok":true,"result":{"attempt":"first"}}');
    socket.receive(
      '{"id":"move-1","ok":false,"error":{"code":"NO_EXIT","message":"retry refused"}}',
    );

    expect(await retry).toMatchObject({
      name: 'GameClientError',
      code: 'NO_EXIT',
      message: 'retry refused',
    });
    expect(socket.sent).toEqual([request, request]);
  }, 50);
});

test('a retry that times out while held back leaves the id reusable after the late answer', async () => {
  await withClient(async (client, socket) => {
    const request = '{"id":"look-1","method":"game.look"}';
    const first = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);
    expect(await first).toMatchObject({ code: 'CLIENT_TIMEOUT' });
    const retry = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);
    expect(await retry).toMatchObject({ code: 'CLIENT_TIMEOUT' });
    expect(socket.sent).toEqual([request]);

    socket.receive('{"id":"look-1","ok":true,"result":"first"}');
    const third = client.call('game.look', undefined, 'look-1');
    socket.receive('{"id":"look-1","ok":true,"result":"third"}');

    expect(await third).toBe('third');
    expect(socket.sent).toEqual([request, request]);
  }, 50);
});

test('a retry held back when the connection closes is rejected without being sent', async () => {
  await withClient(async (client, socket) => {
    const first = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);
    expect(await first).toMatchObject({ code: 'CLIENT_TIMEOUT' });
    const retry = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);

    socket.finishClose();

    expect(await retry).toMatchObject({
      name: 'GameClientError',
      code: 'CLIENT_CLOSED',
    });
    expect(socket.sent).toEqual(['{"id":"look-1","method":"game.look"}']);
  }, 50);
});

test('a released retry keeps the deadline that started at its call', async () => {
  await withClient(async (client, socket) => {
    const request = '{"id":"look-1","method":"game.look"}';
    const first = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);
    expect(await first).toMatchObject({ code: 'CLIENT_TIMEOUT' });
    const retry = client
      .call('game.look', undefined, 'look-1')
      .catch((error: unknown) => error);

    // Timers fire in due order even under load: the late answer releases the
    // retry inside its 100ms deadline, and its own answer arrives after it.
    await Promise.all([
      afterDelay(40, () => {
        socket.receive(
          '{"id":"look-1","ok":true,"result":{"attempt":"first"}}',
        );
      }),
      afterDelay(120, () => {
        socket.receive(
          '{"id":"look-1","ok":true,"result":{"attempt":"retry"}}',
        );
      }),
    ]);

    expect(await retry).toMatchObject({ code: 'CLIENT_TIMEOUT' });
    expect(socket.sent).toEqual([request, request]);
  }, 100);
});

test.each([
  ControlledSocket.OPEN,
  ControlledSocket.CONNECTING,
  ControlledSocket.CLOSING,
])(
  'repeated close waits for socket state %i to close physically',
  async (state) => {
    await withClient(async (client, socket) => {
      socket.readyState = state;
      let finished = false;
      const closing = Promise.all([client.close(), client.close()]).then(() => {
        finished = true;
        return true;
      });

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      expect(finished).toBe(false);
      expect(socket.closeCalls).toBe(
        state === ControlledSocket.CLOSING ? 0 : 1,
      );
      socket.finishClose();
      await closing;
      await client.close();
      expect(finished).toBe(true);
      expect(socket.closeCalls).toBe(
        state === ControlledSocket.CLOSING ? 0 : 1,
      );
    });
  },
);

test('a socket error rejects work but does not confirm physical closure', async () => {
  await withClient(async (client, socket) => {
    const call = client.call('game.look').catch((error: unknown) => error);
    socket.dispatchEvent(new Event('error'));
    expect(await call).toMatchObject({ code: 'CLIENT_CLOSED' });
    let finished = false;
    const closing = client.close().then(() => {
      finished = true;
      return true;
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(finished).toBe(false);
    socket.finishClose();
    await closing;
    expect(finished).toBe(true);
  });
});

test('close still finishes within its budget when no close callback arrives', async () => {
  await withClient(async (client, socket) => {
    const startedAt = performance.now();
    await Promise.all([client.close(), client.close()]);

    expect(performance.now() - startedAt).toBeGreaterThanOrEqual(900);
    expect(performance.now() - startedAt).toBeLessThan(2000);
    expect(socket.readyState).toBe(ControlledSocket.CLOSING);
    expect(socket.closeCalls).toBe(1);
  });
});

test('close returns immediately for an already closed socket without another callback', async () => {
  await withClient(async (client, socket) => {
    socket.readyState = ControlledSocket.CLOSED;

    const confirmed = await Promise.race([
      client.close().then(() => true),
      Bun.sleep(20).then(() => false),
    ]);

    expect(confirmed).toBe(true);
    expect(socket.closeCalls).toBe(0);
  });
});

test('close rejects pending work immediately but waits for the physical close', async () => {
  await withClient(async (client, socket) => {
    const call = client.call('game.look').catch((error: unknown) => error);
    const event = client.nextEvent().catch((error: unknown) => error);
    let finished = false;
    const closing = client.close().then(() => {
      finished = true;
      return true;
    });

    expect(await call).toMatchObject({ code: 'CLIENT_CLOSED' });
    expect(await event).toMatchObject({ code: 'CLIENT_CLOSED' });
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(finished).toBe(false);
    expect(socket.closeCalls).toBe(1);

    socket.finishClose();
    await closing;
    expect(finished).toBe(true);
  });
});

import { describe, expect, jest, test } from 'bun:test';
import { getEventListeners } from 'node:events';
import { existsSync } from 'node:fs';

import {
  isProcessAlive,
  openClient,
  rejectionOf,
  sleep,
  tempDatabase,
  withDeadline,
} from 'mud-framework-test-support';

import {
  call,
  callOnSocket,
  createPortal,
  REPLY_TIMEOUT_MS,
  realProcessTestTimeout,
  serverPids,
  stopQuietly,
  stopQuietlyBudgetMs,
} from './support/two-process-harness.ts';

const START_TIMEOUT_MS = 10_000;
const OPEN_TIMEOUT_MS = 1000;

async function withPeer(
  behavior: 'silent' | 'close' | 'echo',
  use: (
    url: string,
    closed: Promise<void>,
    received: Promise<void>,
  ) => Promise<void>,
  handshakeDelayMs = 0,
): Promise<void> {
  const closed = Promise.withResolvers<void>();
  const received = Promise.withResolvers<void>();
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request, listener) {
      if (handshakeDelayMs > 0) {
        await sleep(handshakeDelayMs);
      }
      return listener.upgrade(request)
        ? undefined
        : new Response('upgrade required', { status: 400 });
    },
    websocket: {
      message(socket, raw) {
        received.resolve();
        if (behavior === 'close') {
          socket.close();
        } else if (behavior === 'echo') {
          socket.send(raw);
        }
      },
      close() {
        closed.resolve();
      },
    },
  });
  try {
    await use(
      `ws://127.0.0.1:${server.port}/`,
      closed.promise,
      received.promise,
    );
  } finally {
    await server.stop(true);
  }
}

function listenerCounts(socket: WebSocket): number[] {
  return ['message', 'error', 'close'].map(
    (type) => getEventListeners(socket, type).length,
  );
}

describe('two-process reply waits', () => {
  test.each([
    ['silent', 20, /^reply to fresh within 20ms$/],
    ['close', 1000, /^socket closed before a reply arrived$/],
  ] as const)(
    'a fresh-socket call bounds %s replies and closes its owned socket',
    async (behavior, timeoutMs, expected) => {
      jest.useFakeTimers();
      try {
        await withPeer(behavior, async (url, closed, received) => {
          let rejected = false;
          const rejecting = rejectionOf(
            call(url, { id: 'fresh', method: 'echo' }, timeoutMs),
          ).then((error) => {
            rejected = true;
            return error;
          });
          // The real handshake must finish before the reply clock can expire.
          await received;
          if (behavior === 'silent') {
            jest.advanceTimersByTime(timeoutMs - 1);
            await Promise.resolve();
            expect(rejected).toBe(false);
            jest.advanceTimersByTime(1);
          }
          const error = await rejecting;
          expect(error.message).toMatch(expected);
          await closed;
        });
      } finally {
        jest.useRealTimers();
      }
    },
  );

  test('a fresh-socket call spends one deadline across a slow handshake and its reply', async () => {
    const timeoutMs = 500;
    const handshakeMs = 250;
    await withPeer(
      'silent',
      async (url, closed) => {
        const started = performance.now();
        const error = await withDeadline(
          rejectionOf(call(url, { id: 'slow', method: 'echo' }, timeoutMs)),
          2000,
          'slow-handshake call rejected',
        );
        const elapsedMs = performance.now() - started;
        expect(error.message).toMatch(/^reply to slow within \d+ms$/);
        // A per-phase budget lands at timeoutMs + handshakeMs or later.
        expect(elapsedMs).toBeLessThan(timeoutMs + handshakeMs / 2);
        await withDeadline(closed, 250, 'owned socket closed');
      },
      handshakeMs,
    );
  });

  test('a fresh-socket call bounds a connection that never opens', async () => {
    const listener = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: { data() {} },
    });
    try {
      const url = `ws://127.0.0.1:${listener.port}/`;
      const error = await withDeadline(
        rejectionOf(
          call(
            url,
            {
              id: 'unopened',
              method: 'echo',
            },
            20,
          ),
        ),
        250,
        'unopened call rejected',
      );
      expect(error.message).toBe(`connection to ${url} timed out after 20ms`);
    } finally {
      listener.stop(true);
    }
  });

  test('the default reply deadline leaves time for real-process cleanup before the runner timeout', () => {
    expect(REPLY_TIMEOUT_MS).toBe(5000);
    const cleanupMs = stopQuietlyBudgetMs();
    expect(
      realProcessTestTimeout({
        waitsMs: [START_TIMEOUT_MS, OPEN_TIMEOUT_MS, REPLY_TIMEOUT_MS],
        cleanupMs,
      }),
    ).toBeGreaterThan(
      START_TIMEOUT_MS + OPEN_TIMEOUT_MS + REPLY_TIMEOUT_MS + cleanupMs,
    );
  });

  const replyTimeoutMs = 50;
  const replyCleanupWatchdogMs = replyTimeoutMs + 1000;
  const replyTestTimeoutMs = realProcessTestTimeout({
    waitsMs: [START_TIMEOUT_MS, OPEN_TIMEOUT_MS, replyTimeoutMs],
    cleanupMs: stopQuietlyBudgetMs(),
  });

  test(
    'a missing reply reaches real-process cleanup before the runner timeout with an injected deadline',
    async () => {
      expect(replyCleanupWatchdogMs).toBeLessThan(replyTestTimeoutMs);
      await withPeer('silent', async (url, closed) => {
        const database = tempDatabase({ prefix: 'mud-reply-timeout-' });
        const portal = createPortal({
          databasePath: database.path,
          behavior: 'echo',
          startTimeoutMs: START_TIMEOUT_MS,
        });
        let socket: WebSocket | undefined;
        let running: Promise<unknown> | undefined;
        let cleaned = false;
        try {
          await portal.layer.start();
          const pids = serverPids(portal.logs);
          expect(pids.length).toBeGreaterThan(0);
          const client = await openClient(url, { timeoutMs: OPEN_TIMEOUT_MS });
          socket = client;
          const clientClosed = new Promise<void>((resolve) => {
            client.addEventListener('close', () => resolve(), { once: true });
          });
          running = (async () => {
            let failure: unknown;
            try {
              return await callOnSocket(
                client,
                {
                  id: 'silent-injected',
                  method: 'echo',
                },
                replyTimeoutMs,
              );
            } catch (error) {
              failure = error;
              throw error;
            } finally {
              client.close();
              await stopQuietly(portal, {
                failure,
                remove: () => database.remove(),
              });
              await Promise.all([closed, clientClosed]);
              cleaned = true;
            }
          })();
          const error = await withDeadline(
            rejectionOf(running),
            replyCleanupWatchdogMs,
            'reply and cleanup watchdog',
          );
          expect(error.message).toBe(
            `reply to silent-injected within ${replyTimeoutMs}ms`,
          );
          expect(cleaned).toBe(true);
          expect(client.readyState).toBe(WebSocket.CLOSED);
          expect(portal.transport.port).toBeUndefined();
          expect(
            portal.servers.every(
              (server) => server.lastExit()?.observed === true,
            ),
          ).toBe(true);
          expect(pids.every((pid) => !isProcessAlive(pid))).toBe(true);
          expect(existsSync(database.directory)).toBe(false);
        } finally {
          socket?.close();
          await running?.catch(() => undefined);
          await stopQuietly(portal, { remove: () => database.remove() });
        }
      });
    },
    // The finally awaits `running` past the watchdog and reuses its stop.
    replyTestTimeoutMs,
  );

  test('an explicit reply deadline cancels the underlying wait without closing a shared socket', async () => {
    await withPeer('silent', async (url) => {
      const socket = await openClient(url, { timeoutMs: 1000 });
      try {
        const error = await rejectionOf(
          callOnSocket(
            socket,
            {
              id: 'missing',
              method: 'echo',
            },
            20,
          ),
        );
        expect(error.message).toBe('reply to missing within 20ms');
        expect(listenerCounts(socket)).toEqual([0, 0, 0]);
        expect(socket.readyState).toBe(WebSocket.OPEN);
      } finally {
        socket.close();
      }
    });
  });
});

describe('real-process test budgets', () => {
  test('a stopQuietly budget is its layer-stop deadline plus its exit wait', () => {
    // Drain and transport stop take 10s each, the executor close
    // max(10s, closeBudget + 1s); the exit confirmation adds 2s.
    expect(stopQuietlyBudgetMs()).toBe(46_250);
    expect(stopQuietlyBudgetMs({ shutdownTimeoutMs: 1000 })).toBe(34_250);
    // A close budget under 9s leaves the executor close at its 10s floor.
    expect(stopQuietlyBudgetMs({ shutdownTimeoutMs: 50 })).toBe(32_000);
    expect(stopQuietlyBudgetMs({ stopTimeoutMs: 20 })).toBe(2020);
    expect(stopQuietlyBudgetMs({ exitTimeoutMs: 100 })).toBe(44_350);
  });

  test('a real-process test timeout adds every wait, one cleanup and the margin', () => {
    expect(realProcessTestTimeout({ waitsMs: [], cleanupMs: 0 })).toBe(5000);
    expect(
      realProcessTestTimeout({ waitsMs: [1, 20, 300], cleanupMs: 4000 }),
    ).toBe(9321);
  });

  test('stopQuietly gives the layer stop the deadline its budget counts', async () => {
    const database = tempDatabase({ prefix: 'mud-stop-budget-' });
    const portal = createPortal({
      databasePath: database.path,
      behavior: 'echo',
      shutdownTimeoutMs: 1000,
    });
    portal.layer.stop = () => new Promise<void>(() => undefined);
    jest.useFakeTimers();
    try {
      const stopping = rejectionOf(stopQuietly(portal));
      jest.advanceTimersByTime(60_000);
      const error = await stopping;
      expect(error).toBeInstanceOf(AggregateError);
      if (!(error instanceof AggregateError)) {
        throw error;
      }
      expect(error.errors.map(String)).toEqual([
        'Error: layer stop within 32250ms',
      ]);
    } finally {
      jest.useRealTimers();
      database.remove();
    }
  });

  test('a repeated stopQuietly on the same layer stop reuses its outcome', async () => {
    const database = tempDatabase({ prefix: 'mud-stop-twice-' });
    const portal = createPortal({
      databasePath: database.path,
      behavior: 'echo',
    });
    const hung = new Promise<void>(() => undefined);
    portal.layer.stop = () => hung;
    try {
      await rejectionOf(stopQuietly(portal, { stopTimeoutMs: 20 }));
      const startedAt = performance.now();
      const repeated = await rejectionOf(
        stopQuietly(portal, { stopTimeoutMs: 1000 }),
      );
      expect(performance.now() - startedAt).toBeLessThan(500);
      expect(repeated).toBeInstanceOf(AggregateError);
      if (!(repeated instanceof AggregateError)) {
        throw repeated;
      }
      expect(repeated.errors.map(String)).toEqual([
        'Error: layer stop within 20ms',
      ]);

      // Restoring a stubbed stop yields a new promise, so a new attempt.
      portal.layer.stop = () => Promise.resolve();
      await stopQuietly(portal, { remove: () => database.remove() });
      expect(existsSync(database.directory)).toBe(false);
    } finally {
      database.remove();
    }
  });
});

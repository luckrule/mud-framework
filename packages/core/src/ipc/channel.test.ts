import { describe, expect, test } from 'bun:test';

import { createJsonLogger } from '../logging/json-logger.ts';
import { createEndpointChannel } from './channel-endpoint.ts';
import type { IpcChannel } from './channel.ts';
import {
  createInMemoryChannelPair,
  DEFAULT_CLOSE_REASON,
  IpcChannelClosedError,
} from './channel.ts';
import type { IpcMessage } from './protocol.ts';

const hello: IpcMessage = { type: 'hello' };
const activate: IpcMessage = { type: 'activate' };
const shutdown: IpcMessage = { type: 'shutdown', timeoutMs: 5000 };

function receive(channel: IpcChannel): unknown[] {
  const received: unknown[] = [];
  channel.onMessage((message) => {
    received.push(message);
  });
  return received;
}

interface LinkEnd {
  readonly channel: IpcChannel;
  readonly peerSend: (message: IpcMessage) => void;
  readonly peerClose: (reason: string) => void;
}

function inMemoryEnd(): LinkEnd {
  const [peer, channel] = createInMemoryChannelPair();
  return {
    channel,
    peerSend: (message) => {
      peer.send(message);
    },
    peerClose: (reason) => {
      peer.close(reason);
    },
  };
}

/** The core both real endpoints share, without their process I/O. */
function endpointEnd(): LinkEnd {
  const endpoint = createEndpointChannel({
    send: () => undefined,
    disconnect: () => undefined,
    suppressNotifyOnLocalClose: true,
    defaultCloseReason: DEFAULT_CLOSE_REASON,
  });
  const channel: IpcChannel = endpoint;
  return {
    channel,
    peerSend: (message) => {
      endpoint.receive(message);
    },
    peerClose: (reason) => {
      endpoint.markClosed(reason);
    },
  };
}

// Other tests stand the in-memory pair in for the real endpoints, so the
// behaviour they rely on has to hold for both.
describe.each([
  ['in-memory pair', inMemoryEnd],
  ['process endpoint', endpointEnd],
] as const)('IpcChannel behaviour (%s)', (_name, open) => {
  test('queues messages that arrive before the handler is registered', () => {
    const { channel, peerSend } = open();

    peerSend(hello);
    peerSend(shutdown);
    const received = receive(channel);

    expect(received).toEqual([hello, shutdown]);
  });

  test('invalidates the generation when a replayed handler throws and drops the rest', () => {
    const { channel, peerSend } = open();
    peerSend(hello);
    peerSend(shutdown);
    const attempted: unknown[] = [];

    channel.onMessage((message) => {
      attempted.push(message);
      throw new Error('handler is broken');
    });
    const received = receive(channel);

    expect(attempted).toEqual([hello]);
    expect(received).toEqual([]);
  });

  test('does not resume a faulted generation on a later registration', () => {
    const { channel, peerSend } = open();
    peerSend(hello);
    peerSend(activate);
    const received: unknown[] = [];
    let calls = 0;
    const handler = (message: unknown): void => {
      calls += 1;
      if (calls === 1) {
        throw new Error('handler is broken');
      }
      received.push(message);
    };

    channel.onMessage(handler);
    channel.onMessage(handler);

    expect(calls).toBe(1);
    expect(received).toEqual([]);
  });

  test('reports handler failure once as link loss and rejects subsequent sends', () => {
    const { channel, peerSend } = open();
    const closes: string[] = [];
    channel.onClose((reason) => closes.push(reason));
    channel.onMessage(() => {
      throw new Error('handler is broken');
    });

    expect(() => peerSend(hello)).not.toThrow();
    expect(closes).toEqual(['message handler failed']);
    expect(() => channel.send(activate)).toThrow(IpcChannelClosedError);
    channel.close('already failed');
    channel.onMessage(() => undefined);
    expect(closes).toHaveLength(1);
  });

  test('discards reentrant arrivals and a replacement handler after a throw', () => {
    const { channel, peerSend } = open();
    const received: unknown[] = [];
    channel.onMessage((message) => {
      received.push(message);
      peerSend(activate);
      channel.onMessage((next) => received.push(next));
      throw new Error('handler is broken');
    });

    peerSend(hello);
    channel.onMessage((message) => received.push(message));

    expect(received).toEqual([hello]);
  });

  test('a close from either side drops queued messages before handler registration', () => {
    const byClose = open();
    byClose.peerSend(hello);
    byClose.peerSend(activate);
    byClose.channel.close('done');

    const byPeerClose = open();
    byPeerClose.peerSend(hello);
    byPeerClose.peerSend(activate);
    byPeerClose.peerClose('gone');

    expect(receive(byClose.channel)).toEqual([]);
    expect(receive(byPeerClose.channel)).toEqual([]);
  });

  test('delivers a message that arrives during replay after the queued ones', () => {
    const { channel, peerSend } = open();
    peerSend(hello);
    peerSend(activate);
    const received: unknown[] = [];

    channel.onMessage((message) => {
      received.push(message);
      if (message === hello) {
        peerSend(shutdown);
      }
    });

    expect(received).toEqual([hello, activate, shutdown]);
  });

  test('hands each queued message to one handler when replay replaces it', () => {
    const { channel, peerSend } = open();
    peerSend(hello);
    peerSend(activate);
    const first: unknown[] = [];
    const second: unknown[] = [];

    channel.onMessage((message) => {
      first.push(message);
      channel.onMessage((next) => {
        second.push(next);
      });
    });

    expect(first).toEqual([hello]);
    expect(second).toEqual([activate]);
  });

  test('stops replaying once the handler closes the channel', () => {
    const { channel, peerSend } = open();
    peerSend(hello);
    peerSend(shutdown);
    const received: unknown[] = [];

    channel.onMessage((message) => {
      received.push(message);
      channel.close('closed during replay');
    });

    expect(received).toEqual([hello]);
  });

  test('replaces the previous handler when onMessage is called twice', () => {
    const { channel, peerSend } = open();
    const first: unknown[] = [];
    const second: unknown[] = [];
    channel.onMessage((message) => {
      first.push(message);
    });

    channel.onMessage((message) => {
      second.push(message);
    });
    peerSend(hello);

    expect(first).toEqual([]);
    expect(second).toEqual([hello]);
  });

  test('reports a peer close to the close handler', () => {
    const { channel, peerClose } = open();
    const reasons: string[] = [];
    channel.onClose((reason) => {
      reasons.push(reason);
    });

    peerClose('portal shutting down');

    expect(reasons).toEqual(['portal shutting down']);
  });

  test('does not notify the side that closed', () => {
    const { channel } = open();
    let closedLocally = false;
    channel.onClose(() => {
      closedLocally = true;
    });

    channel.close('going away');

    expect(closedLocally).toBe(false);
  });

  test('reports a close at most once', () => {
    const { channel, peerClose } = open();
    const reasons: string[] = [];
    channel.onClose((reason) => {
      reasons.push(reason);
    });

    peerClose('first');
    peerClose('second');
    channel.close('third');

    expect(reasons).toEqual(['first']);
  });

  test('reports the close to a handler registered after the close', () => {
    const { channel, peerClose } = open();

    peerClose('gone');
    const reasons: string[] = [];
    channel.onClose((reason) => {
      reasons.push(reason);
    });

    expect(reasons).toEqual(['gone']);
  });

  test('throws from send after the local side closed', () => {
    const { channel } = open();

    channel.close('done');

    expect(() => {
      channel.send(hello);
    }).toThrow(IpcChannelClosedError);
  });

  test('throws from send after the peer closed', () => {
    const { channel, peerClose } = open();

    peerClose('server died');

    expect(() => {
      channel.send(hello);
    }).toThrow(IpcChannelClosedError);
  });

  test('names the close reason in the send error', () => {
    const { channel, peerClose } = open();
    peerClose('server died');

    expect(() => {
      channel.send(hello);
    }).toThrow(/server died/);
  });

  test('lets the close handler close its own side without recursing', () => {
    const { channel, peerClose } = open();
    let notifications = 0;
    channel.onClose(() => {
      notifications += 1;
      channel.close('acknowledged');
    });

    peerClose('server died');

    expect(notifications).toBe(1);
    expect(() => {
      channel.send(hello);
    }).toThrow(IpcChannelClosedError);
  });
});

describe('createInMemoryChannelPair', () => {
  test.each([0, 1] as const)(
    'logs endpoint %s handler failure without throwing through send',
    (index) => {
      const lines: string[] = [];
      const [portal, server] = createInMemoryChannelPair({
        logger: createJsonLogger({ sink: (line) => lines.push(line) }),
      });
      const endpoints = [portal, server] as const;
      const failed = endpoints[index];
      const peer = endpoints[index === 0 ? 1 : 0];
      const closes: string[] = [];
      failed.onClose((reason) => closes.push(reason));
      failed.onMessage(() => {
        throw new Error('handler broke');
      });

      expect(() => peer.send(hello)).not.toThrow();
      expect(lines).toHaveLength(1);
      expect(JSON.parse(lines[0] ?? '{}')).toMatchObject({
        code: 'IPC_HANDLER_FAILED',
        level: 'error',
        side: index === 0 ? 'portal' : 'server',
        reason: 'handler broke',
      });
      expect(closes).toHaveLength(1);
      expect(() => peer.send(activate)).toThrow(IpcChannelClosedError);
    },
  );

  test('carries messages from A to B', () => {
    const [a, b] = createInMemoryChannelPair();
    const received = receive(b);

    a.send(hello);

    expect(received).toEqual([hello]);
  });

  test('carries messages from B to A', () => {
    const [a, b] = createInMemoryChannelPair();
    const received = receive(a);

    b.send(shutdown);

    expect(received).toEqual([shutdown]);
  });

  test('preserves order and does not echo to the sender', () => {
    const [a, b] = createInMemoryChannelPair();
    const receivedA = receive(a);
    const receivedB = receive(b);

    a.send(hello);
    a.send(shutdown);

    expect(receivedB).toEqual([hello, shutdown]);
    expect(receivedA).toEqual([]);
  });

  test('keeps message identity intact', () => {
    const [a, b] = createInMemoryChannelPair();
    const received = receive(b);
    const message: IpcMessage = {
      type: 'result',
      requestId: 'req-1',
      ok: false,
      error: { code: 'FRAMEWORK_TIMEOUT', message: 'timed out' },
    };

    a.send(message);

    expect(received[0]).toBe(message);
  });

  test('fires onClose only once even when both sides close', () => {
    const [a, b] = createInMemoryChannelPair();
    const reasonsB: string[] = [];
    const reasonsA: string[] = [];
    b.onClose((reason) => {
      reasonsB.push(reason);
    });
    a.onClose((reason) => {
      reasonsA.push(reason);
    });

    a.close('first');
    a.close('second');
    b.close('third');

    expect(reasonsB).toEqual(['first']);
    expect(reasonsA).toEqual([]);
  });

  test('supplies a reason when close is called without one', () => {
    const [a, b] = createInMemoryChannelPair();
    const reasons: string[] = [];
    b.onClose((reason) => {
      reasons.push(reason);
    });

    a.close();

    expect(reasons).toHaveLength(1);
    expect(reasons[0]).toBe('closed by local side');
  });

  test('drops messages sent after close instead of delivering them', () => {
    const [a, b] = createInMemoryChannelPair();
    const received = receive(b);
    a.close('done');

    expect(() => {
      a.send(hello);
    }).toThrow(IpcChannelClosedError);
    expect(received).toEqual([]);
  });
});

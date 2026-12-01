import { describe, expect, test } from 'bun:test';

import type { IpcMessage } from '../ipc/protocol.ts';
import { tick } from '../testing/common.ts';
import { requestMessage } from '../testing/server-process.ts';
import { startRunner } from './request-runner.support.ts';

/**
 * Bun's advanced IPC serialization is structured clone: `process.send` throws
 * a `DataCloneError` for a value it cannot clone and the link stays usable.
 */
function cloningSend(message: IpcMessage): boolean {
  try {
    structuredClone(message);
    return true;
  } catch {
    return false;
  }
}

describe('RequestRunner server events', () => {
  test('sends the events inside the success result, in emission order', async () => {
    const harness = startRunner();
    harness.register(
      'look',
      (ctx) => {
        ctx.emit('room.description', { text: 'a cave' });
        ctx.emitToSession('session-2', 'chat.message', 'hi');
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    harness.runner.accept(
      requestMessage({ requestId: 'req-9', method: 'look' }),
    );
    await tick();

    expect(harness.sent).toEqual([
      {
        type: 'result',
        requestId: 'req-9',
        ok: true,
        result: 'ok',
        events: [
          {
            targets: [{ kind: 'connection', connectionId: 'c1' }],
            event: 'room.description',
            payload: { text: 'a cave' },
          },
          {
            targets: [{ kind: 'session', sessionId: 'session-2' }],
            event: 'chat.message',
            payload: 'hi',
          },
        ],
      },
    ]);
  });

  test('carries one broadcast as one entry listing every target', async () => {
    const harness = startRunner();
    harness.register(
      'say',
      (ctx) => {
        ctx.emitToSessions(['s2', 's3', 's4'], 'room.say', { text: 'hi' });
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    harness.runner.accept(
      requestMessage({ requestId: 'req-5', method: 'say' }),
    );
    await tick();

    expect(harness.sent).toHaveLength(1);
    expect(harness.sent[0]).toMatchObject({
      events: [
        {
          targets: [
            { kind: 'session', sessionId: 's2' },
            { kind: 'session', sessionId: 's3' },
            { kind: 'session', sessionId: 's4' },
          ],
          event: 'room.say',
          payload: { text: 'hi' },
        },
      ],
    });
  });

  test('omits events from a result whose request emitted none', async () => {
    const harness = startRunner();
    harness.register('quiet', () => Promise.resolve('ok'), {
      access: 'public',
    });

    harness.runner.accept(requestMessage({ method: 'quiet' }));
    await tick();

    expect(harness.sent).toHaveLength(1);
    expect(harness.sent[0]).not.toHaveProperty('events');
  });

  test('sends no event for a failed request', async () => {
    const harness = startRunner();
    harness.register(
      'fail',
      (ctx) => {
        ctx.emit('never.sent', null);
        throw new Error('boom');
      },
      { access: 'public' },
    );

    harness.runner.accept(requestMessage({ method: 'fail' }));
    await tick();

    expect(harness.sent).toHaveLength(1);
    expect(harness.sent[0]).toMatchObject({ type: 'result', ok: false });
    expect(harness.sent[0]).not.toHaveProperty('events');
  });

  test('falls back to the bare result when an event cannot be serialized', async () => {
    const attempts: string[] = [];
    const harness = startRunner(1000, () => true, {
      send: (message, what) => {
        attempts.push(what);
        return cloningSend(message);
      },
    });
    harness.register(
      'look',
      (ctx) => {
        ctx.emit('fine', 1);
        ctx.emit('unserializable', () => 1);
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    harness.runner.accept(
      requestMessage({ requestId: 'req-3', method: 'look', sessionId: 's1' }),
    );
    await tick();

    // The committed request still gets its success; the events are what is
    // lost, all of them, because they crossed as one message.
    expect(attempts).toEqual(['result with events', 'result']);
    expect(harness.sent[1]).toEqual({
      type: 'result',
      requestId: 'req-3',
      requestSessionId: 's1',
      ok: true,
      result: 'ok',
    });
    const dropped = harness
      .logs()
      .filter((line) => line.code === 'EVENTS_DROPPED');
    expect(dropped).toHaveLength(1);
    expect(dropped[0]).toMatchObject({
      level: 'warn',
      requestId: 'req-3',
      sessionId: 's1',
      count: 2,
      reason: 'result-send-failed',
      msg: 'the result with its events could not be sent; sending the result without them',
    });
  });

  test('drops the events once when no result could be sent at all', async () => {
    const attempts: string[] = [];
    const harness = startRunner(1000, () => true, {
      send: (_message, what) => {
        attempts.push(what);
        return false;
      },
    });
    harness.register(
      'look',
      (ctx) => {
        ctx.emit('first', 1);
        return Promise.resolve('ok');
      },
      { access: 'public' },
    );

    harness.runner.accept(requestMessage({ method: 'look' }));
    await tick();

    expect(attempts).toEqual(['result with events', 'result']);
    expect(
      harness.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
    ).toHaveLength(1);
  });

  test('a result without events is sent once, with no fallback', async () => {
    const attempts: string[] = [];
    const harness = startRunner(1000, () => true, {
      send: (_message, what) => {
        attempts.push(what);
        return false;
      },
    });
    harness.register('quiet', () => Promise.resolve('ok'), {
      access: 'public',
    });

    harness.runner.accept(requestMessage({ method: 'quiet' }));
    await tick();

    expect(attempts).toEqual(['result']);
    expect(
      harness.logs().filter((line) => line.code === 'EVENTS_DROPPED'),
    ).toEqual([]);
  });
});

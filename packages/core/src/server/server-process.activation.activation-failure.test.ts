import { describe, expect, test } from 'bun:test';

import { withDeadline } from 'mud-framework-test-support';

import type { IpcChannel } from '../ipc/channel.ts';
import { rejectionOf, tick } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { fieldsOf, startupFailure } from '../testing/server-process.ts';
import {
  activate,
  activationHarness,
  hello,
  types,
} from './server-process.activation.support.ts';
import { ServerChannelClosedError } from './server-process.ts';
import { ServerStartupError } from './server-startup.ts';

/** Delivers `ready` and only then throws, so Portal acts on a failed barrier. */
function deliverReadyThenThrow(channel: IpcChannel): IpcChannel {
  return {
    ...channel,
    send: (message) => {
      channel.send(message);
      if (message.type === 'ready') {
        throw new Error('the link failed after delivering ready');
      }
    },
  };
}

/** A link whose close always throws, as an injected channel may; counts the calls. */
function refusingClose() {
  let calls = 0;
  return {
    wrap: (channel: IpcChannel): IpcChannel => ({
      ...channel,
      close: (reason) => {
        calls += 1;
        channel.close(reason);
        throw new Error('the portal link refused to close');
      },
    }),
    calls: () => calls,
  };
}

/**
 * Stops the start one microtask after it logs its failure. `run()` writes that
 * line before it rejects, so the stop lands before `startAndServe` resumes to
 * see the rejection, however many microtasks the rejection takes.
 */
function stopAsTheStartFails(
  stop: (portal: IpcChannel) => void,
  wrapChannel?: (channel: IpcChannel) => IpcChannel,
) {
  const backend = new MemoryStorageBackend();
  const h = activationHarness({
    createBackend: () => Promise.resolve(backend),
    extensions: [
      {
        name: 'refusing',
        register: () => {
          throw new Error('extension refused');
        },
      },
    ],
    wrapChannel,
    onLog: (line, portal) => {
      if (line.code === 'SERVER_STARTUP_FAILED') {
        queueMicrotask(() => {
          stop(portal);
        });
      }
    },
  });
  return { h, backend };
}

describe('runServerProcess two-phase activation', () => {
  test('fails without opening the backend when the link closes during prepare', async () => {
    const h = activationHarness();

    hello(h);
    h.portal.close('portal gone');

    const error = await rejectionOf(h.done);
    if (!(error instanceof ServerChannelClosedError)) {
      throw new Error(`expected ServerChannelClosedError, got ${error.name}`);
    }
    expect(error.reason).toBe('portal gone');
    expect(h.created()).toBe(0);
  });

  test('does not close a link Portal closed during prepare', async () => {
    const link = refusingClose();
    const h = activationHarness({ wrapChannel: link.wrap });

    hello(h);
    h.portal.close('portal gone');

    const error = await rejectionOf(h.done);
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    // Closing it again could only report a failure that did not happen.
    expect(link.calls()).toBe(0);
    expect(h.logs().filter((line) => line.code === 'IPC_CLOSE_FAILED')).toEqual(
      [],
    );
  });

  test('reports a startup failure after activate as ServerStartupError', async () => {
    const h = activationHarness({
      createBackend: () => Promise.reject(new Error('disk unavailable')),
    });

    hello(h);
    activate(h);

    const error = await startupFailure(h.done);
    expect(error).toBeInstanceOf(ServerStartupError);
    expect(error.message).toContain('disk unavailable');
    // The Portal saw the Server was prepared, but never ready.
    expect(types(h)).toEqual(['prepared']);
  });

  test('fails the startup when the ready barrier cannot be sent', async () => {
    // A send that throws while the link stays open: the old code logged
    // `IPC_SEND_FAILED`, marked the process active and parked forever, leaving
    // the backend open until Portal's start timeout killed it.
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      createBackend: () => Promise.resolve(backend),
      wrapChannel: (channel) => ({
        ...channel,
        send: (message) => {
          if (message.type === 'ready') {
            throw new Error('wire refused ready');
          }
          channel.send(message);
        },
      }),
    });

    hello(h);
    activate(h);

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not fail after the ready send threw',
    );
    expect(error).toBeInstanceOf(ServerStartupError);
    expect(error.reason).toContain('ready could not be sent');
    expect(error.reason).toContain('wire refused ready');
    // Never active: Portal saw the barrier it was waiting for fail, so no
    // request may be accepted and no second `ready` may appear.
    expect(types(h)).toEqual(['prepared']);
    expect(
      h.logs().filter((line) => line.msg === 'server process ready'),
    ).toEqual([]);
    // One failure line, not one per step: the same contract `ServerStartup`
    // failures follow.
    expect(
      h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toHaveLength(1);
    // The storage this start opened must not outlive it.
    expect(() => backend.transaction(() => Promise.resolve())).toThrow(
      /storage backend is closed/,
    );
    // The process is gone: the link was closed on the failure path.
    expect(() => h.portal.send({ type: 'hello' })).toThrow(/closed/);
  });

  test('fails the start when the ready send throws after Portal answered it with shutdown', async () => {
    // The shutdown runs while the `ready` send is still on the stack, so it
    // must not settle the activation that the send's failure rejects.
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      createBackend: () => Promise.resolve(backend),
      wrapChannel: deliverReadyThenThrow,
      respond: (message, portal) => {
        if (message.type === 'ready') {
          portal.send({ type: 'shutdown', timeoutMs: 1000 });
        }
      },
    });

    hello(h);
    activate(h);

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not settle after the ready send threw',
    );
    expect(error.reason).toContain('ready could not be sent');
    expect(types(h).slice(0, 2)).toEqual(['prepared', 'ready']);
    expect(
      h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toHaveLength(1);
    expect(() => backend.capabilities()).toThrow('storage backend is closed');
  });

  test('fails the start when the ready send throws after Portal closed the link', async () => {
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      createBackend: () => Promise.resolve(backend),
      wrapChannel: deliverReadyThenThrow,
      respond: (message, portal) => {
        if (message.type === 'ready') {
          portal.close('portal gone');
        }
      },
    });

    hello(h);
    activate(h);

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not settle after the ready send threw',
    );
    expect(error.reason).toContain('ready could not be sent');
    expect(() => backend.capabilities()).toThrow('storage backend is closed');
  });

  test('fails the startup when the prepared barrier cannot be sent', async () => {
    const h = activationHarness({
      wrapChannel: (channel) => ({
        ...channel,
        send: (message) => {
          if (message.type === 'prepared') {
            throw new Error('wire refused prepared');
          }
          channel.send(message);
        },
      }),
    });

    hello(h);

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not fail after the prepared send threw',
    );
    expect(error).toBeInstanceOf(ServerStartupError);
    expect(error.reason).toContain('prepared could not be sent');
    // Prepare never opened storage, so there is nothing to close and
    // nothing was created.
    expect(h.created()).toBe(0);
    expect(types(h)).toEqual([]);
  });

  test('closes storage and fails when the link dies while the start is running', async () => {
    const gate = Promise.withResolvers<void>();
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      createBackend: async () => {
        await gate.promise;
        return backend;
      },
    });

    hello(h);
    activate(h);
    await tick();
    h.portal.close('portal gone');
    gate.resolve();

    const error = await rejectionOf(h.done);
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(error.message).toContain('portal gone');
    // The storage opened during the start must not outlive it.
    expect(() => backend.transaction(() => Promise.resolve())).toThrow(
      /storage backend is closed/,
    );
  });

  test('keeps the startup failure when closing the link throws', async () => {
    const backend = new MemoryStorageBackend();
    const link = refusingClose();
    const h = activationHarness({
      createBackend: () => Promise.resolve(backend),
      extensions: [
        {
          name: 'refusing',
          register: () => {
            throw new Error('extension refused');
          },
        },
      ],
      wrapChannel: link.wrap,
    });

    hello(h);
    activate(h);

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not fail after the start failed',
    );
    expect(error.reason).toContain('extension refused');
    const closeFailures = h
      .logs()
      .filter((line) => line.code === 'IPC_CLOSE_FAILED');
    expect(closeFailures).toEqual([
      expect.objectContaining({ level: 'error', stage: 'startup' }),
    ]);
    expect(fieldsOf(closeFailures[0])).toEqual(['code', 'reason', 'stage']);
    expect(closeFailures[0]?.reason).toContain('refused to close');
    expect(link.calls()).toBe(1);
    expect(() => backend.capabilities()).toThrow('storage backend is closed');
    expect(() => hello(h)).toThrow(/closed/);
  });

  test('keeps the startup failure when a shutdown lands as the start fails', async () => {
    const failing = stopAsTheStartFails((portal) => {
      portal.send({ type: 'shutdown', timeoutMs: 1000 });
    });
    hello(failing.h);
    activate(failing.h);

    const error = await withDeadline(
      startupFailure(failing.h.done),
      1000,
      'runServerProcess did not settle after the start failed',
    );
    expect(error.reason).toContain('extension refused');
    expect(
      failing.h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toHaveLength(1);
    // The failed start's own cleanup closes; the shutdown adds no second flow.
    expect(types(failing.h)).toEqual(['prepared']);
    expect(() => failing.backend.capabilities()).toThrow(
      'storage backend is closed',
    );
  });

  test('keeps the startup failure when the link closes as the start fails', async () => {
    const failing = stopAsTheStartFails((portal) => {
      portal.close('portal gone');
    });
    hello(failing.h);
    activate(failing.h);

    const error = await withDeadline(
      startupFailure(failing.h.done),
      1000,
      'runServerProcess did not settle after the start failed',
    );
    expect(error.reason).toContain('extension refused');
    expect(() => failing.backend.capabilities()).toThrow(
      'storage backend is closed',
    );
  });

  test('does not close a link Portal closed as the start failed', async () => {
    const link = refusingClose();
    const failing = stopAsTheStartFails((portal) => {
      portal.close('portal gone');
    }, link.wrap);
    hello(failing.h);
    activate(failing.h);

    const error = await withDeadline(
      startupFailure(failing.h.done),
      1000,
      'runServerProcess did not settle after the start failed',
    );
    expect(error.reason).toContain('extension refused');
    // The start failed, but Portal closed the link: closing it again could
    // only report a failure that did not happen.
    expect(link.calls()).toBe(0);
    expect(
      failing.h.logs().filter((line) => line.code === 'IPC_CLOSE_FAILED'),
    ).toEqual([]);
  });

  test('keeps a configuration failure when a shutdown follows activate in the same turn', async () => {
    // The start fails inside the `activate` delivery and rejects; the shutdown
    // arrives before `startAndServe` resumes to see that.
    const h = activationHarness({ maxEventsPerRequest: 0 });
    hello(h);
    activate(h);
    h.portal.send({ type: 'shutdown', timeoutMs: 1000 });

    const error = await withDeadline(
      startupFailure(h.done),
      1000,
      'runServerProcess did not settle after the start failed',
    );
    expect(error.reason).toContain('maxEventsPerRequest');
    expect(h.created()).toBe(0);
  });
});

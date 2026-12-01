import { describe, expect, test } from 'bun:test';

import { withDeadline } from 'mud-framework-test-support';

import { rejectionOf, tick } from '../testing/common.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { fieldsOf } from '../testing/server-process.ts';
import {
  activate,
  activationHarness,
  hello,
  types,
} from './server-process.activation.support.ts';
import { ServerChannelClosedError } from './server-process.ts';

describe('parent liveness before ready', () => {
  test('rejects within a bounded time when the parent disappears while prepared', async () => {
    let parentPid = 1000;
    const h = activationHarness({
      parentCheckIntervalMs: 5,
      readParentPid: () => parentPid,
    });

    hello(h);
    expect(h.created()).toBe(0);

    parentPid = 2000;
    const error = await withDeadline(
      rejectionOf(h.done),
      1000,
      'runServerProcess did not return after the parent disappeared',
    );

    if (!(error instanceof ServerChannelClosedError)) {
      throw new Error(`expected ServerChannelClosedError, got ${error.name}`);
    }
    expect(error.message).toContain('parent process is gone');
    // Prepare holds no storage, so a parent that vanished cannot
    // leave a writer behind — and the process must not keep running either.
    expect(h.created()).toBe(0);
    const logged = h.logs().filter((line) => line.code === 'IPC_PARENT_GONE');
    expect(logged).toHaveLength(1);
  });

  test('still rejects when the parent disappears while prepared and closing the link throws', async () => {
    let parentPid = 1000;
    const h = activationHarness({
      parentCheckIntervalMs: 5,
      readParentPid: () => parentPid,
      wrapChannel: (channel) => ({
        ...channel,
        close: (reason) => {
          channel.close(reason);
          throw new Error('the portal link refused to close');
        },
      }),
    });

    hello(h);
    parentPid = 2000;
    const error = await withDeadline(
      rejectionOf(h.done),
      1000,
      'runServerProcess did not return after the parent disappeared',
    );

    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(error.message).toContain('parent process is gone');
    // Recorded, not thrown: the poll runs in a timer, where a throw escapes as
    // an uncaught exception. One line: the run's own cleanup does not close
    // the link a second time.
    const failures = h
      .logs()
      .filter((line) => line.code === 'IPC_CLOSE_FAILED');
    expect(failures).toEqual([
      expect.objectContaining({ level: 'error', stage: 'abort' }),
    ]);
    expect(fieldsOf(failures[0])).toEqual(['code', 'reason', 'stage']);
    expect(failures[0]?.reason).toContain('refused to close');
  });

  test('closes the backend it just opened when the parent disappears during the start', async () => {
    let parentPid = 1000;
    const gate = Promise.withResolvers<void>();
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      createBackend: async () => {
        await gate.promise;
        return backend;
      },
      parentCheckIntervalMs: 5,
      readParentPid: () => parentPid,
    });

    hello(h);
    activate(h);
    await tick();
    parentPid = 2000;
    // Let the poll fire while the backend is still opening.
    await withDeadline(
      (async () => {
        while (h.logs().every((line) => line.code !== 'IPC_PARENT_GONE')) {
          await tick();
        }
      })(),
      1000,
      'the parent-gone poll did not fire',
    );
    gate.resolve();

    const error = await withDeadline(
      rejectionOf(h.done),
      2000,
      'runServerProcess did not return after the parent disappeared',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    // No `ready`: there is no Portal left to announce it to.
    expect(types(h)).toEqual(['prepared']);
    expect(() => backend.transaction(() => Promise.resolve())).toThrow(
      /storage backend is closed/,
    );
  });

  test('takes the parent baseline before buffered handshake messages are replayed', async () => {
    // A `hello` that arrived before the Server registered its handler is
    // replayed during registration; a Portal answering `prepared` at once
    // activates the start inside that replay, and the parent changes while
    // the backend is still being created.
    let parentPid = 1000;
    const gate = Promise.withResolvers<void>();
    const backend = new MemoryStorageBackend();
    const h = activationHarness({
      buffered: [{ type: 'hello' }],
      respond: (message, portal) => {
        if (message.type === 'prepared') {
          portal.send({ type: 'activate' });
        }
      },
      createBackend: async () => {
        parentPid = 2000;
        await gate.promise;
        return backend;
      },
      parentCheckIntervalMs: 5,
      readParentPid: () => parentPid,
    });

    try {
      await withDeadline(
        (async () => {
          while (h.logs().every((line) => line.code !== 'IPC_PARENT_GONE')) {
            await tick();
          }
        })(),
        1000,
        'the parent change during the replayed activation was not detected',
      );
    } finally {
      gate.resolve();
    }

    const error = await withDeadline(
      rejectionOf(h.done),
      2000,
      'runServerProcess did not return after the parent disappeared',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(types(h)).toEqual(['prepared']);
    expect(() => backend.transaction(() => Promise.resolve())).toThrow(
      /storage backend is closed/,
    );
  });
});

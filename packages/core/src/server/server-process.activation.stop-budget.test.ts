import { describe, expect, jest, test } from 'bun:test';

import { withDeadline } from 'mud-framework-test-support';

import type { IpcChannel } from '../ipc/channel.ts';
import type { StorageBackend } from '../storage/types.ts';
import { rejectionOf } from '../testing/common.ts';
import { flushMicrotasks } from '../testing/ipc-executor.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { fieldsOf, startupFailure } from '../testing/server-process.ts';
import type { Extension, ExtensionRegistrar } from './extension.ts';
import {
  activate,
  activationHarness,
  hello,
  types,
} from './server-process.activation.support.ts';
import { ServerChannelClosedError } from './server-process.ts';

const BUDGET_MS = 20;
/** Far above every budget under test, so only a wait that never ends fails. */
const SETTLE_WITHIN_MS = 1000;

/**
 * Counts close calls; with `hangClose` no close ever settles, with
 * `closeError` every close rejects with it.
 */
function countedBackend(
  options: { hangClose?: boolean; closeError?: Error } = {},
) {
  const inner = new MemoryStorageBackend();
  let closes = 0;
  const backend: StorageBackend = {
    capabilities: () => inner.capabilities(),
    transaction: (fn) => inner.transaction(fn),
    async close(): Promise<void> {
      closes += 1;
      if (options.hangClose === true) {
        await Promise.withResolvers<void>().promise;
      }
      if (options.closeError !== undefined) {
        throw options.closeError;
      }
      await inner.close();
    },
  };
  return { backend, closes: () => closes };
}

/** An Extension whose `register` stays pending until `finish` is called. */
function stalledExtension() {
  const gate = Promise.withResolvers<void>();
  let registrar: ExtensionRegistrar | undefined;
  const extension: Extension = {
    name: 'stalled',
    register: (given) => {
      registrar = given;
      return gate.promise;
    },
  };
  return {
    extension,
    finish: () => gate.resolve(),
    /** The registrar the pending `register` was given. */
    registrar: (): ExtensionRegistrar => {
      if (registrar === undefined) {
        throw new Error('the stalled extension was never asked to register');
      }
      return registrar;
    },
  };
}

/** What a stalled `register` that resumes would do: add one more handler. */
function registerLate(registrar: ExtensionRegistrar): void {
  registrar.register('late', (_ctx, payload) => Promise.resolve(payload), {
    access: 'public',
  });
}

/**
 * Stops the start one microtask after the skipped-extension warning, which
 * `run()` writes after its final `released` check, in the synchronous segment
 * that returns. The two "as the start returns" tests catch a stop that leaves
 * `release` to its close flow only while that holds: `startAndServe` then
 * checks `released` in the microtask right after the stop, and the close flow
 * calls `release` one `await` later, in `drainAndClose`. One more `await`
 * between the warning and that check lets the close flow release first, and
 * both tests pass without the same-turn release. The "in its own turn" tests
 * do not depend on this timing.
 */
function stopAsTheStartReturns(stop: (portal: IpcChannel) => void) {
  return activationHarness({
    createBackend: () =>
      Promise.resolve(
        new MemoryStorageBackend({ capabilities: { transactions: 'none' } }),
      ),
    extensions: [
      {
        name: 'needs-full',
        requires: { transactions: 'full' },
        register: () => undefined,
      },
    ],
    onLog: (line, portal) => {
      if (line.msg === 'no extension registered: every extension was skipped') {
        queueMicrotask(() => {
          stop(portal);
        });
      }
    },
  });
}

describe('stop requests while the start is running', () => {
  test('a shutdown ends within its budget while a registration never returns', async () => {
    const storage = countedBackend();
    const stalled = stalledExtension();
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [stalled.extension],
    });
    hello(h);
    activate(h);
    await flushMicrotasks();
    expect(h.created()).toBe(1);

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });

    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );
    expect(types(h)).toEqual(['prepared', 'closed']);
    expect(storage.closes()).toBe(1);

    // A registration that returns after the stop must not reopen the barrier.
    stalled.finish();
    await flushMicrotasks();
    expect(types(h)).toEqual(['prepared', 'closed']);
    expect(storage.closes()).toBe(1);
    // Stopped, not failed: the abandoned start reports nothing of its own.
    expect(
      h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toEqual([]);
  });

  test('a closed link aborts within the abort budget while a registration never returns', async () => {
    const storage = countedBackend();
    const stalled = stalledExtension();
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [stalled.extension],
      abortTimeoutMs: BUDGET_MS,
    });
    hello(h);
    activate(h);
    await flushMicrotasks();

    h.portal.close('portal gone');

    const error = await withDeadline(
      rejectionOf(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not reject within the abort budget',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(error.message).toContain('portal gone');
    expect(storage.closes()).toBe(1);
    expect(types(h)).toEqual(['prepared']);
  });

  test('a lost parent aborts within the abort budget while a registration never returns', async () => {
    let parentPid = 1000;
    const storage = countedBackend();
    const stalled = stalledExtension();
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [stalled.extension],
      abortTimeoutMs: BUDGET_MS,
      parentCheckIntervalMs: 5,
      readParentPid: () => parentPid,
    });
    hello(h);
    activate(h);
    await flushMicrotasks();

    parentPid = 2000;

    const error = await withDeadline(
      rejectionOf(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not reject within the abort budget',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    expect(error.message).toContain('parent process is gone');
    expect(storage.closes()).toBe(1);
    expect(types(h)).toEqual(['prepared']);
    // An orphan's open link would keep its event loop alive.
    expect(() => hello(h)).toThrow(/closed/);
  });

  test('a shutdown ends within its budget when the backend close never settles', async () => {
    const storage = countedBackend({ hangClose: true });
    const stalled = stalledExtension();
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [stalled.extension],
    });
    hello(h);
    activate(h);
    await flushMicrotasks();

    jest.useFakeTimers();
    try {
      let settled = false;
      void h.done.then(
        () => (settled = true),
        () => (settled = true),
      );
      h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });
      await flushMicrotasks();

      jest.advanceTimersByTime(BUDGET_MS - 1);
      await flushMicrotasks();
      expect(settled).toBe(false);

      jest.advanceTimersByTime(1);
      await flushMicrotasks();
      expect(settled).toBe(true);
      await h.done;

      expect(types(h)).toEqual(['prepared', 'closed']);
      expect(storage.closes()).toBe(1);
      const timeouts = h
        .logs()
        .filter((line) => line.code === 'STORAGE_CLOSE_TIMEOUT');
      expect(timeouts).toHaveLength(1);
      expect(timeouts[0]).toMatchObject({
        level: 'error',
        timeoutMs: BUDGET_MS,
      });
      // A start accepted no request, so the line has none to name.
      expect(fieldsOf(timeouts[0])).toEqual(['code', 'timeoutMs']);
    } finally {
      jest.clearAllTimers();
      jest.useRealTimers();
    }
  });

  test('a failed start stops waiting for a backend close that never settles', async () => {
    const storage = countedBackend({ hangClose: true });
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [
        {
          name: 'refusing',
          register: () => {
            throw new Error('extension refused');
          },
        },
      ],
      abortTimeoutMs: BUDGET_MS,
    });
    hello(h);
    activate(h);

    const error = await withDeadline(
      startupFailure(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not fail within the abort budget',
    );
    expect(error.reason).toContain('extension refused');
    expect(storage.closes()).toBe(1);
    expect(
      h
        .logs()
        .filter((line) => line.code === 'STORAGE_CLOSE_TIMEOUT')
        .map((line) => fieldsOf(line)),
    ).toEqual([['code', 'timeoutMs']]);
    expect(types(h)).toEqual(['prepared']);
  });

  test('a shutdown during a failed start cleanup is not reported as a second shutdown', async () => {
    const storage = countedBackend({ hangClose: true });
    const h = activationHarness({
      createBackend: () => Promise.resolve(storage.backend),
      extensions: [
        {
          name: 'refusing',
          register: () => {
            throw new Error('extension refused');
          },
        },
      ],
      abortTimeoutMs: BUDGET_MS,
    });
    hello(h);
    activate(h);
    await flushMicrotasks();
    expect(storage.closes()).toBe(1);

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });

    await withDeadline(
      startupFailure(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not fail within the abort budget',
    );
    expect(
      h.logs().filter((line) => line.code === 'SHUTDOWN_IN_PROGRESS'),
    ).toEqual([
      expect.objectContaining({ reason: 'the server is already stopping' }),
    ]);
  });

  test('a creation still running when the budget ends is logged apart from a close that overran', async () => {
    const creating = Promise.withResolvers<StorageBackend>();
    const h = activationHarness({ createBackend: () => creating.promise });
    hello(h);
    activate(h);
    await flushMicrotasks();

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });

    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );
    const pending = h
      .logs()
      .filter((line) => line.code === 'STORAGE_CREATE_TIMEOUT');
    expect(pending).toEqual([
      expect.objectContaining({ level: 'error', timeoutMs: BUDGET_MS }),
    ]);
    expect(fieldsOf(pending[0])).toEqual(['code', 'timeoutMs']);
    // No close had begun, so none can have overrun.
    expect(
      h.logs().filter((line) => line.code === 'STORAGE_CLOSE_TIMEOUT'),
    ).toEqual([]);
    creating.resolve(new MemoryStorageBackend());
  });

  test('a creation that returns within the budget leaves the close as the call that overran', async () => {
    const creating = Promise.withResolvers<StorageBackend>();
    const storage = countedBackend({ hangClose: true });
    const h = activationHarness({ createBackend: () => creating.promise });
    hello(h);
    activate(h);
    await flushMicrotasks();

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });
    creating.resolve(storage.backend);

    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );
    expect(storage.closes()).toBe(1);
    expect(
      h
        .logs()
        .filter((line) => line.code === 'STORAGE_CLOSE_TIMEOUT')
        .map((line) => fieldsOf(line)),
    ).toEqual([['code', 'timeoutMs']]);
    expect(
      h.logs().filter((line) => line.code === 'STORAGE_CREATE_TIMEOUT'),
    ).toEqual([]);
  });

  test('a backend created after the stop ended is still closed', async () => {
    const creating = Promise.withResolvers<StorageBackend>();
    const storage = countedBackend();
    const registered: string[] = [];
    const h = activationHarness({
      createBackend: () => creating.promise,
      extensions: [
        {
          name: 'echo',
          register: () => {
            registered.push('echo');
          },
        },
      ],
    });
    hello(h);
    activate(h);
    await flushMicrotasks();

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });

    // The stop does not wait past its budget for a creation still running.
    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );
    expect(types(h)).toEqual(['prepared', 'closed']);
    expect(storage.closes()).toBe(0);

    creating.resolve(storage.backend);
    await flushMicrotasks();
    expect(storage.closes()).toBe(1);
    // The abandoned start takes no further step and reports no failure.
    expect(registered).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toEqual([]);
    expect(
      h.logs().filter((line) => line.code === 'STORAGE_LATE_CLOSE_FAILED'),
    ).toEqual([]);
    expect(types(h)).toEqual(['prepared', 'closed']);
  });

  test('a backend created after the stop ended is logged when its close fails', async () => {
    const creating = Promise.withResolvers<StorageBackend>();
    const storage = countedBackend({ closeError: new Error('disk detached') });
    const h = activationHarness({ createBackend: () => creating.promise });
    hello(h);
    activate(h);
    await flushMicrotasks();
    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });
    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );

    creating.resolve(storage.backend);
    await flushMicrotasks();

    expect(storage.closes()).toBe(1);
    const failures = h
      .logs()
      .filter((line) => line.code === 'STORAGE_LATE_CLOSE_FAILED');
    expect(failures).toEqual([
      expect.objectContaining({ level: 'error', reason: 'disk detached' }),
    ]);
    expect(fieldsOf(failures[0])).toEqual(['code', 'reason']);
    // The flow already ended with STORAGE_CREATE_TIMEOUT; its own close
    // failure code would make the flow report two outcomes.
    expect(
      h.logs().filter((line) => line.code === 'STORAGE_CLOSE_FAILED'),
    ).toEqual([]);
  });

  test('a close that fails within the budget is not reported as a late one', async () => {
    const creating = Promise.withResolvers<StorageBackend>();
    const storage = countedBackend({ closeError: new Error('disk detached') });
    const h = activationHarness({ createBackend: () => creating.promise });
    hello(h);
    activate(h);
    await flushMicrotasks();
    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });
    creating.resolve(storage.backend);

    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve within the shutdown budget',
    );
    await flushMicrotasks();

    expect(
      h.logs().filter((line) => line.code === 'STORAGE_CLOSE_FAILED'),
    ).toEqual([
      expect.objectContaining({ level: 'error', reason: 'disk detached' }),
    ]);
    expect(
      h.logs().filter((line) => line.code === 'STORAGE_LATE_CLOSE_FAILED'),
    ).toEqual([]);
  });

  test('a shutdown that lands as the start returns keeps ready from being sent', async () => {
    const h = stopAsTheStartReturns((portal) => {
      portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });
    });
    hello(h);
    activate(h);

    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve after the shutdown',
    );
    expect(types(h)).toEqual(['prepared', 'closed']);
  });

  test('a link that closes as the start returns keeps the start from crossing the barrier', async () => {
    const h = stopAsTheStartReturns((portal) => {
      portal.close('portal gone');
    });
    hello(h);
    activate(h);

    const error = await withDeadline(
      rejectionOf(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not reject after the link closed',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
    // A start that went on would try `ready` on the dead link and report it
    // as a failed start.
    expect(
      h.logs().filter((line) => line.code === 'SERVER_STARTUP_FAILED'),
    ).toEqual([]);
  });

  test('a shutdown releases the start in its own turn', async () => {
    const stalled = stalledExtension();
    const h = activationHarness({ extensions: [stalled.extension] });
    hello(h);
    activate(h);
    await flushMicrotasks();
    const registrar = stalled.registrar();

    h.portal.send({ type: 'shutdown', timeoutMs: BUDGET_MS });

    // Still the shutdown's turn: a start released only later would accept
    // this, and the handler would join a dispatcher that is being closed.
    expect(() => {
      registerLate(registrar);
    }).toThrow('dispatcher is closed');
    await withDeadline(
      h.done,
      SETTLE_WITHIN_MS,
      'runServerProcess did not resolve after the shutdown',
    );
  });

  test('a closed link releases the start in its own turn', async () => {
    const stalled = stalledExtension();
    const h = activationHarness({
      extensions: [stalled.extension],
      abortTimeoutMs: BUDGET_MS,
    });
    hello(h);
    activate(h);
    await flushMicrotasks();
    const registrar = stalled.registrar();

    h.portal.close('portal gone');

    expect(() => {
      registerLate(registrar);
    }).toThrow('dispatcher is closed');
    const error = await withDeadline(
      rejectionOf(h.done),
      SETTLE_WITHIN_MS,
      'runServerProcess did not reject after the link closed',
    );
    expect(error).toBeInstanceOf(ServerChannelClosedError);
  });
});

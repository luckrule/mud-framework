import { describe, expect, jest, test } from 'bun:test';

import { EXIT_WAIT_TIMEOUT_MS } from '../../shared/budget.ts';
import { rejectionOf } from '../../testing/common.ts';
import {
  flushMicrotasks,
  readyMessage,
  request,
  requestIds,
  serverAt,
  started,
  successMessage,
  flushUntil,
} from '../../testing/ipc-executor.ts';
import { isServerSwitchError, ServerSwitchError } from './switch-failure.ts';
import type { SwitchFailureDetails } from './switch-failure.ts';
import {
  labelledServer,
  messagesTo,
  SWITCH_LOST,
  switchable,
} from './version-switch.support.ts';

/** The structured failure of a rejection, failing the test if it carries none. */
async function failureDetails(
  switching: Promise<void>,
): Promise<SwitchFailureDetails> {
  const error = await rejectionOf(switching);
  if (!isServerSwitchError(error)) {
    throw new Error(`expected a ServerSwitchError, got: ${error.message}`);
  }
  return error.details;
}

async function advanceTimersByTime(ms: number): Promise<void> {
  await flushMicrotasks();
  jest.advanceTimersByTime(ms);
  await flushMicrotasks();
}

describe('switchTo failure details', () => {
  test('reports the failure before the old server was touched as still serving', async () => {
    jest.useFakeTimers();
    const h = switchable();
    try {
      const old = await started(h);
      const switching = h.executor.switchTo({
        spawn: () =>
          h.makeServer({
            silentOnHello: true,
            closeChannelOnExit: true,
          }),
      });
      await flushMicrotasks();
      await advanceTimersByTime(500);
      const details = await failureDetails(switching);

      expect(details.stage).toBe('preparing');
      expect(details.previousServing).toBe(true);
      expect(details.rolledBack).toBe(false);
      expect(details.promoted).toBe(false);
      expect(details.pendingExits).toBe(1);

      expect(old.killCount).toBe(0);
      const outcome = h.executor.execute(request({ requestId: 'after' }));
      old.send(successMessage('after', 'still-old'));
      expect(await outcome).toEqual({ ok: true, result: 'still-old' });
      await h.executor.close();
    } finally {
      jest.useRealTimers();
    }
  });

  test('counts an unactivated replacement with an unconfirmed exit when recovery becomes blocked', async () => {
    jest.useFakeTimers();
    const h = switchable();
    try {
      const old = await started(h);
      const switching = h.executor.switchTo({
        spawn: () =>
          labelledServer(h, 'new', {
            silentOnHello: true,
            killExits: false,
          }),
      });
      old.crash();
      const details = await failureDetails(switching);
      const replacement = serverAt(h, 1);

      expect(messagesTo(replacement)).toEqual(['hello']);
      expect(replacement.killCount).toBeGreaterThanOrEqual(1);
      expect(replacement.handle.lastExit()).toBeUndefined();
      jest.advanceTimersByTime(EXIT_WAIT_TIMEOUT_MS + 1);
      await flushMicrotasks();
      expect(h.executor.health()).toEqual({ state: 'blocked', ready: false });
      expect(h.servers).toHaveLength(2);
      expect(details).toMatchObject({
        stage: 'preparing',
        previousServing: false,
        rolledBack: true,
        pendingExits: 1,
      });
      expect(h.logs().find((line) => line.msg === SWITCH_LOST)).toMatchObject({
        pendingExits: 1,
      });

      replacement.crash();
      await flushMicrotasks();
      jest.advanceTimersByTime(1);
      await flushMicrotasks();
      expect(h.servers).toHaveLength(3);
      expect(details.pendingExits).toBe(1);
    } finally {
      try {
        for (const server of h.servers) {
          server.crash();
        }
        await h.executor.close();
      } finally {
        jest.clearAllTimers();
        jest.useRealTimers();
      }
    }
  });

  test('counts the whole slot after prepared timeout while another live server refuses a retry', async () => {
    jest.useFakeTimers();
    const h = switchable({ startTimeoutMs: 40 });
    try {
      const old = await started(h);
      const switching = h.executor.switchTo({
        spawn: () =>
          labelledServer(h, 'new', {
            silentOnHello: true,
            killExits: false,
          }),
      });
      const failed = failureDetails(switching);
      await flushMicrotasks();
      jest.advanceTimersByTime(41);
      const details = await failed;
      const replacement = serverAt(h, 1);

      expect(messagesTo(replacement)).toEqual(['hello']);
      expect(replacement.killCount).toBeGreaterThanOrEqual(1);
      expect(replacement.handle.lastExit()).toBeUndefined();
      expect(messagesTo(old)).toEqual(['hello', 'activate']);
      expect(h.executor.health()).toEqual({ state: 'ready', ready: true });
      const retry = await rejectionOf(
        h.executor.switchTo({ spawn: () => labelledServer(h, 'retry') }),
      );
      expect(retry.message).toMatch(/another live server/);
      expect(isServerSwitchError(retry)).toBe(false);
      expect(h.servers).toHaveLength(2);
      expect(details).toMatchObject({
        stage: 'preparing',
        previousServing: true,
        rolledBack: false,
        pendingExits: 2,
      });

      replacement.crash();
      await flushMicrotasks();
      await h.executor.switchTo({ spawn: () => labelledServer(h, 'retry') });
      expect(h.executor.health()).toEqual({ state: 'ready', ready: true });
      expect(h.servers).toHaveLength(3);
    } finally {
      try {
        for (const server of h.servers) {
          server.crash();
        }
        await h.executor.close();
      } finally {
        jest.clearAllTimers();
        jest.useRealTimers();
      }
    }
  });

  test('reports the failure after the old server retired as rolled back', async () => {
    jest.useFakeTimers();
    const h = switchable({ startTimeoutMs: 40, restartBackoffMs: 1 });
    try {
      await started(h);
      const switching = h.executor.switchTo({
        spawn: () =>
          h.makeServer({
            readyOnActivate: false,
            closeChannelOnExit: true,
          }),
      });
      await flushMicrotasks();
      await advanceTimersByTime(40);
      const details = await failureDetails(switching);

      expect(details.stage).toBe('activating');
      expect(details.previousServing).toBe(false);
      expect(details.rolledBack).toBe(true);
      expect(details.promoted).toBe(false);
      expect(details.pendingExits).toBe(0);

      await flushMicrotasks();
      await advanceTimersByTime(1);
      await flushUntil(() => h.servers.length === 3);
      const restarted = serverAt(h, 2);
      restarted.send(readyMessage());
      const outcome = h.executor.execute(request({ requestId: 'after' }));
      await flushMicrotasks();
      expect(requestIds(restarted)).toContain('after');
      restarted.send(successMessage('after', 'rolled-back'));
      expect(await outcome).toEqual({ ok: true, result: 'rolled-back' });
      await h.executor.close();
    } finally {
      jest.useRealTimers();
    }
  });

  test('reports the switch as neither serving nor rolled back when close() aborts it', async () => {
    // `close()` owns the cleanup, so a caller must not read the rejection as
    // "retry now": neither the old Server nor a rollback is available.
    const h = switchable({ startTimeoutMs: 5000, shutdownTimeoutMs: 30 });
    await started(h);

    const switching = h.executor.switchTo({
      spawn: () => labelledServer(h, 'new', { silentOnHello: true }),
    });
    const closing = h.executor.close();
    const details = await failureDetails(switching);
    await closing;

    expect(details.rolledBack).toBe(false);
    expect(details.previousServing).toBe(false);
    expect(details.closeAborted).toBe(true);
  });

  test('keeps the message text the failure had before the fields existed', async () => {
    jest.useFakeTimers();
    const h = switchable();
    try {
      await started(h);
      const switching = h.executor.switchTo({
        spawn: () => labelledServer(h, 'new', { silentOnHello: true }),
      });
      await flushMicrotasks();
      await advanceTimersByTime(500);
      const error = await rejectionOf(switching);

      expect(error).toBeInstanceOf(ServerSwitchError);
      expect(error).toBeInstanceOf(Error);
      expect(error.message).toMatch(/did not prepare/);
      await h.executor.close();
    } finally {
      jest.useRealTimers();
    }
  });

  test('documents pendingExits as a settlement snapshot of the whole executor slot', async () => {
    const source = await Bun.file(
      new URL('./switch-failure.ts', import.meta.url),
    ).text();
    const match =
      /\/\*\*((?:[^*]|\*(?!\/))*)\*\/\s*readonly pendingExits: number;/.exec(
        source,
      );
    const comment = match?.[1]
      ?.replaceAll(/\s*\*\s*/g, ' ')
      .replaceAll(/\s+/g, ' ')
      .trim();

    expect(comment).toContain(
      'All processes tracked by the executor slot whose exits are unconfirmed',
    );
    expect(comment).toContain(
      'including the serving Server and replacements that never received `activate`',
    );
    expect(comment).toContain('at settlement');
  });

  test('guards a structured failure by shape as well as class', () => {
    const error = new ServerSwitchError('failed', {
      stage: 'preparing',
      previousServing: true,
      rolledBack: false,
      promoted: false,
      closeAborted: false,
      pendingExits: 0,
    });
    const lookalike = Object.assign(new Error('failed'), {
      name: 'ServerSwitchError',
      details: error.details,
    });

    expect(isServerSwitchError(error)).toBe(true);
    expect(isServerSwitchError(lookalike)).toBe(true);
    expect(isServerSwitchError(new Error('failed'))).toBe(false);
    expect(isServerSwitchError('failed')).toBe(false);
  });
});

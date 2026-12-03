import { describe, expect, spyOn, test } from 'bun:test';
import { existsSync } from 'node:fs';

import {
  isProcessAlive,
  rejectionOf,
  tempDatabase,
  withDeadline,
} from 'mud-framework-test-support';

import { waitForProcessExits } from './support/process-exit.ts';

import {
  cleanupPortal,
  cleanupPortalBudgetMs,
  startPortal,
  startPortalBudgetMs,
  stopBudgetMs,
} from './support/game-slice-harness.ts';
import type { RunningPortal } from './support/game-slice-harness.ts';
import { realProcessTestTimeout } from './support/two-process-harness.ts';

const FIXTURE_EXIT_TIMEOUT_MS = 1000;
const STARTUP_EXIT_TIMEOUT_MS = 100;
const SURVIVOR_EXIT_TIMEOUT_MS = 20;
const REMOVAL_EXIT_TIMEOUT_MS = 1000;
const ORPHAN_EXIT_TIMEOUT_MS = 50;
const NOISY_READY_TIMEOUT_MS = 250;

describe('game slice Portal budgets', () => {
  test('each harness wait is the sum of its own deadlines', () => {
    // SIGTERM exit 20s, Server exits 5s, output pumps 2s.
    expect(stopBudgetMs()).toBe(27_000);
    expect(stopBudgetMs(50)).toBe(2100);
    // SIGKILL exit 5s, Server exits 5s, output pumps 2s.
    expect(cleanupPortalBudgetMs()).toBe(12_000);
    expect(cleanupPortalBudgetMs(20)).toBe(2040);
    // Listening line 20s, Server pid 5s, then the forced cleanup on failure.
    expect(startPortalBudgetMs()).toBe(37_000);
    expect(startPortalBudgetMs(100)).toBe(27_200);
  });
});

describe('game slice Portal lifecycle checks', () => {
  test('process exit waits for the kernel reaping event', async () => {
    const child = Bun.spawn({
      cmd: [process.execPath, '-e', 'setInterval(() => {}, 1000)'],
      stdin: 'ignore',
      stdout: 'ignore',
      stderr: 'ignore',
    });
    try {
      child.kill('SIGKILL');
      await waitForProcessExits(
        [child.pid],
        FIXTURE_EXIT_TIMEOUT_MS,
        'child exit',
      );
      expect(isProcessAlive(child.pid)).toBe(false);
    } finally {
      child.kill('SIGKILL');
      await withDeadline(
        child.exited,
        FIXTURE_EXIT_TIMEOUT_MS,
        'child exit cleanup',
      );
    }
  });

  test(
    'startup failure removes data only after cleanup confirms exit',
    async () => {
      const database = tempDatabase({ prefix: 'mud-game-slice-startup-' });
      try {
        const error = await rejectionOf(
          startPortal(database.directory, {
            command: [process.execPath, '-e', 'process.exit(7)'],
            exitTimeoutMs: STARTUP_EXIT_TIMEOUT_MS,
            remove: () => database.remove(),
          }),
        );
        expect(error.message).toContain(
          'portal stdout closed before the listening line',
        );
        expect(existsSync(database.directory)).toBe(false);
      } finally {
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [startPortalBudgetMs(STARTUP_EXIT_TIMEOUT_MS)],
      cleanupMs: 0,
    }),
  );

  test(
    'startup keeps one ready deadline while the child prints non-listening lines',
    async () => {
      const database = tempDatabase({
        prefix: 'mud-game-slice-noisy-startup-',
      });
      try {
        const startedAt = performance.now();
        const error = await rejectionOf(
          startPortal(database.directory, {
            command: [
              process.execPath,
              '-e',
              `
                console.log('starting but not ready');
                setInterval(() => console.log('still starting'), 20);
                setTimeout(() => process.exit(0), 1500);
              `,
            ],
            readyTimeoutMs: NOISY_READY_TIMEOUT_MS,
            exitTimeoutMs: FIXTURE_EXIT_TIMEOUT_MS,
            remove: () => database.remove(),
          }),
        );
        expect(performance.now() - startedAt).toBeLessThan(1000);
        expect(error.message).toMatch(/^portal listening line within \d+ms$/);
        expect(existsSync(database.directory)).toBe(false);
      } finally {
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        startPortalBudgetMs(FIXTURE_EXIT_TIMEOUT_MS, NOISY_READY_TIMEOUT_MS),
      ],
      cleanupMs: 0,
    }),
  );

  test('confirmed exits permit removal and do not swallow a removal error', async () => {
    const failure = new Error('remove failed');
    let removed = 0;
    const child = { exited: Promise.resolve(0), kill: () => undefined };
    await cleanupPortal(child, [], 'fixture-data', {
      stop: () => Promise.resolve(0),
      remove: () => {
        removed += 1;
      },
    });
    expect(removed).toBe(1);
    const error = await rejectionOf(
      cleanupPortal(child, [], 'fixture-data', {
        remove: () => {
          throw failure;
        },
      }),
    );
    expect(error).toBeInstanceOf(AggregateError);
    if (!(error instanceof AggregateError)) {
      throw error;
    }
    expect(error.errors).toEqual([failure]);
  });

  test('a non-zero Portal exit is reported and keeps the data', async () => {
    let removed = false;
    const error = await rejectionOf(
      cleanupPortal(
        {
          exited: Promise.resolve(1),
          kill: () => undefined,
        },
        [],
        'fixture-data',
        {
          stop: () => Promise.resolve(1),
          remove: () => {
            removed = true;
          },
        },
      ),
    );
    expect(removed).toBe(false);
    expect(error).toBeInstanceOf(AggregateError);
    if (!(error instanceof AggregateError)) {
      throw error;
    }
    expect(error.errors.map(String)).toEqual([
      'Error: Portal did not exit normally: 1',
    ]);
    expect(error.message).toBe('Portal cleanup failed; preserved fixture-data');
  });

  test('cleanup refuses removal when the forced Portal exit is unconfirmed', async () => {
    const database = tempDatabase({ prefix: 'mud-game-slice-unconfirmed-' });
    const failure = new Error('primary failure');
    let removed = false;
    try {
      const error = await rejectionOf(
        cleanupPortal(
          {
            exited: new Promise<number>(() => undefined),
            kill: () => undefined,
          },
          [],
          database.directory,
          {
            exitTimeoutMs: 20,
            failure,
            remove: () => {
              removed = true;
            },
          },
        ),
      );
      expect(removed).toBe(false);
      expect(error).toBeInstanceOf(AggregateError);
      if (!(error instanceof AggregateError)) {
        throw error;
      }
      expect(error.errors).toContain(failure);
      expect(error.errors.map(String).join('\n')).toContain(
        'Portal exit unconfirmed',
      );
      expect(error.message).toContain(`preserved ${database.directory}`);
    } finally {
      database.remove();
    }
  });

  test(
    'cleanup refuses removal while a Server remains alive after fallback',
    async () => {
      const database = tempDatabase({ prefix: 'mud-game-slice-survivor-' });
      const server = Bun.spawn({
        cmd: [process.execPath, '-e', 'setInterval(() => {}, 1000)'],
        stdin: 'ignore',
        stdout: 'ignore',
        stderr: 'ignore',
      });
      const kill = process.kill.bind(process);
      const killProbe = spyOn(process, 'kill').mockImplementation(
        (pid, signal) =>
          pid === server.pid && signal === 'SIGKILL' ? true : kill(pid, signal),
      );
      let removed = false;
      try {
        const error = await rejectionOf(
          cleanupPortal(
            {
              exited: Promise.resolve(0),
              kill: () => undefined,
            },
            [server.pid],
            database.directory,
            {
              exitTimeoutMs: SURVIVOR_EXIT_TIMEOUT_MS,
              remove: () => {
                removed = true;
              },
            },
          ),
        );
        expect(removed).toBe(false);
        expect(error).toBeInstanceOf(AggregateError);
        if (!(error instanceof AggregateError)) {
          throw error;
        }
        expect(error.errors.map(String).join('\n')).toContain(
          `Server exits unconfirmed: ${server.pid}`,
        );
        expect(error.message).toContain(`preserved ${database.directory}`);
        expect(isProcessAlive(server.pid)).toBe(true);
      } finally {
        killProbe.mockRestore();
        server.kill('SIGKILL');
        await withDeadline(
          server.exited,
          FIXTURE_EXIT_TIMEOUT_MS,
          'survivor fixture exit',
        );
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [cleanupPortalBudgetMs(SURVIVOR_EXIT_TIMEOUT_MS)],
      cleanupMs: FIXTURE_EXIT_TIMEOUT_MS,
    }),
  );

  test(
    'cleanup removes data with the remove given to startPortal once exits are confirmed',
    async () => {
      const database = tempDatabase({ prefix: 'mud-game-slice-remove-' });
      try {
        const portal = await startPortal(database.directory, {
          command: [
            process.execPath,
            '-e',
            `
          process.on('SIGTERM', () => process.exit(0));
          console.log(JSON.stringify({ msg: 'server ready', pid: process.pid }));
          console.log('portal: listening on ws://127.0.0.1:1/');
          setInterval(() => {}, 1000);
        `,
          ],
          exitTimeoutMs: REMOVAL_EXIT_TIMEOUT_MS,
          remove: () => database.remove(),
        });
        await portal.cleanup();
        expect(existsSync(database.directory)).toBe(false);
      } finally {
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        startPortalBudgetMs(REMOVAL_EXIT_TIMEOUT_MS),
        stopBudgetMs(REMOVAL_EXIT_TIMEOUT_MS),
        cleanupPortalBudgetMs(REMOVAL_EXIT_TIMEOUT_MS),
      ],
      cleanupMs: 0,
    }),
  );

  test(
    'a successful Portal exit cannot hide a surviving Server behind fallback cleanup',
    async () => {
      const database = tempDatabase({ prefix: 'mud-game-slice-orphan-' });
      const server = Bun.spawn({
        cmd: [process.execPath, '-e', 'setInterval(() => {}, 1000)'],
        stdin: 'ignore',
        stdout: 'ignore',
        stderr: 'ignore',
      });
      let portal: RunningPortal | undefined;
      try {
        portal = await startPortal(database.directory, {
          command: [
            process.execPath,
            '-e',
            `
          process.on('SIGTERM', () => process.exit(0));
          console.log(JSON.stringify({ msg: 'server ready', pid: Number(process.argv[1]) }));
          console.log('portal: listening on ws://127.0.0.1:1/');
          setInterval(() => {}, 1000);
        `,
            String(server.pid),
          ],
          exitTimeoutMs: ORPHAN_EXIT_TIMEOUT_MS,
          remove: () => database.remove(),
        });
        const error = await rejectionOf(portal.stop());
        expect(error.message).toContain('Server exits unconfirmed');
        expect(isProcessAlive(server.pid)).toBe(true);
        expect(existsSync(database.directory)).toBe(true);
        // As in the game slice body, the stop() rejection becomes the failure.
        const cleanupError = await rejectionOf(portal.cleanup(error));
        expect(cleanupError).toBeInstanceOf(AggregateError);
        if (!(cleanupError instanceof AggregateError)) {
          throw cleanupError;
        }
        expect(
          cleanupError.errors.filter((item) => item === error),
        ).toHaveLength(1);
        expect(cleanupError.message).toContain(
          `preserved ${database.directory}`,
        );
        await withDeadline(
          server.exited,
          FIXTURE_EXIT_TIMEOUT_MS,
          'fallback Server exit',
        );
        expect(isProcessAlive(server.pid)).toBe(false);
        expect(existsSync(database.directory)).toBe(true);
      } finally {
        server.kill('SIGKILL');
        await withDeadline(
          server.exited,
          FIXTURE_EXIT_TIMEOUT_MS,
          'orphan fixture Server exit',
        );
        if (portal !== undefined) {
          if (portal.process.exitCode === null) {
            portal.process.kill('SIGKILL');
          }
          await withDeadline(
            portal.process.exited,
            FIXTURE_EXIT_TIMEOUT_MS,
            'orphan fixture Portal exit',
          );
        }
        database.remove();
      }
    },
    realProcessTestTimeout({
      waitsMs: [
        startPortalBudgetMs(ORPHAN_EXIT_TIMEOUT_MS),
        stopBudgetMs(ORPHAN_EXIT_TIMEOUT_MS),
        // `cleanup(error)` reuses the rejected stop(), so only its forced half runs.
        cleanupPortalBudgetMs(ORPHAN_EXIT_TIMEOUT_MS),
        FIXTURE_EXIT_TIMEOUT_MS,
      ],
      cleanupMs: 2 * FIXTURE_EXIT_TIMEOUT_MS,
    }),
  );
});

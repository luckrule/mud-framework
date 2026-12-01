import { describe, expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';

import {
  isProcessAlive,
  rejectionOf,
  tempDatabase,
  withDeadline,
} from 'mud-framework-test-support';

import { isServerSwitchError } from '../../packages/core/src/index.ts';
import {
  DEFAULT_STOP_TIMEOUT_MS,
  EXECUTOR_CLOSE_SLACK_MS,
} from '../../packages/core/src/portal/connection-layer-options.ts';
import {
  EXIT_WAIT_TIMEOUT_MS,
  SWITCH_STDERR_GRACE_MS,
  closeBudget,
} from '../../packages/core/src/shared/budget.ts';
import {
  createPortal,
  spawnInline,
  stopQuietly,
} from './support/two-process-harness.ts';

/**
 * The stderr tail of a failed switch against a real pipe that outlives the
 * replacement. The unit tests model the drain with a fake; only a real pipe
 * shows whether the rejection waits for the line the drain completes. The
 * Portal's own bounds come first; the waits below are derived from them.
 */
const START_TIMEOUT_MS = 10_000;
const SHUTDOWN_TIMEOUT_MS = 1000;
/** The loss comes within the start bound, the exit report within the grace. */
const SWITCH_SETTLE_MS = START_TIMEOUT_MS + SWITCH_STDERR_GRACE_MS;
/** The start, the switch and `stopQuietly`'s stop and exit bounds, in turn. */
const TEST_TIMEOUT_MS =
  START_TIMEOUT_MS +
  SWITCH_SETTLE_MS +
  2 * DEFAULT_STOP_TIMEOUT_MS +
  Math.max(
    DEFAULT_STOP_TIMEOUT_MS,
    closeBudget(SHUTDOWN_TIMEOUT_MS) + EXECUTOR_CLOSE_SLACK_MS,
  ) +
  EXIT_WAIT_TIMEOUT_MS;

/**
 * Hands its stderr to a silent child, writes a last line without a newline and
 * exits before `prepared`. The child keeps the pipe open, so only the end of
 * the drain grace can complete that line. The child's pid goes to the file
 * named by `process.argv[1]`, and the child exits by itself once the test's
 * budget is spent.
 */
const BOOT_FAIL_WITH_HOLDER = [
  "const { writeFileSync, writeSync } = require('node:fs');",
  'const holder = Bun.spawn(',
  `  [process.execPath, '-e', 'setTimeout(() => {}, ${String(TEST_TIMEOUT_MS)})'],`,
  "  { stdio: ['ignore', 'ignore', 'inherit'] },",
  ');',
  'writeFileSync(process.argv[1], String(holder.pid));',
  "writeSync(2, 'boot failed: probe');",
  'process.exit(1);',
].join('\n');

function holderPid(path: string): number | undefined {
  return existsSync(path) ? Number(readFileSync(path, 'utf8')) : undefined;
}

describe('version switch stderr tail with real processes', () => {
  test(
    'reports the unterminated last line of a replacement whose stderr a descendant still holds',
    async () => {
      const database = tempDatabase({ prefix: 'mud-switch-stderr-' });
      const portal = createPortal({
        databasePath: database.path,
        behavior: 'echo',
        startTimeoutMs: START_TIMEOUT_MS,
        shutdownTimeoutMs: SHUTDOWN_TIMEOUT_MS,
      });
      const holderPidPath = `${database.path}.stderr-holder`;
      let failure: unknown;
      try {
        await portal.layer.start();

        const error = await withDeadline(
          rejectionOf(
            portal.executor.switchTo({
              spawn: spawnInline(BOOT_FAIL_WITH_HOLDER, {
                stderrTailLines: 5,
                args: [holderPidPath],
              }),
            }),
          ),
          SWITCH_SETTLE_MS,
          'switchTo rejection',
        );
        if (!isServerSwitchError(error)) {
          throw new Error(
            `expected a ServerSwitchError, got: ${error.message}`,
          );
        }
        const holder = holderPid(holderPidPath);
        if (holder === undefined) {
          throw new Error('the replacement never started its stderr holder');
        }
        // Only a pipe still held makes the drain run out its grace.
        expect(isProcessAlive(holder)).toBe(true);
        expect(error.details.stderrTail).toContain('boot failed: probe');
      } catch (error) {
        failure = error;
        throw error;
      } finally {
        const holder = holderPid(holderPidPath);
        await stopQuietly(portal, {
          extraPids: holder === undefined ? [] : [holder],
          failure,
          remove: () => database.remove(),
        });
      }
    },
    TEST_TIMEOUT_MS,
  );
});

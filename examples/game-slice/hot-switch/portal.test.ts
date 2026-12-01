import { expect, test } from 'bun:test';
import { join } from 'node:path';

import { withDeadline } from 'mud-framework-test-support';

import { realProcessTestTimeout } from '../../../tests/integration/support/two-process-harness.ts';

const PORTAL_OUTPUT_PROBE_TIMEOUT_MS = 5000;

test.each(['read error', 'pending read'] as const)(
  'Portal exit with a %s is not an inherited stdout EOF',
  async (outcome) => {
    const code = `
      const { spawnPortal } = await import(process.argv[1]);
      let source;
      const stdout = new ReadableStream({
        start(controller) { source = controller; },
      });
      const original = Bun.spawn;
      Bun.spawn = () => ({ stdout, exited: Promise.resolve(0) });
      try {
        const handle = spawnPortal('unused');
        void handle.ready.catch(() => undefined);
        if (process.argv[2] === 'read error') {
          source.error(new Error('injected output read failure'));
          await handle.pump;
        }
        const exited = await handle.waitExited(20);
        if (process.argv[2] === 'pending read') source.close();
        const after = await handle.waitExited(100);
        console.log(JSON.stringify({ exited, after }));
      } finally {
        Bun.spawn = original;
      }
    `;
    const child = Bun.spawn({
      cmd: [
        process.execPath,
        '-e',
        code,
        join(import.meta.dir, 'portal.ts'),
        outcome,
      ],
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const stdout = new Response(child.stdout).text();
    const stderr = new Response(child.stderr).text();
    try {
      const [exitCode, text, diagnostic] = await withDeadline(
        Promise.all([child.exited, stdout, stderr]),
        PORTAL_OUTPUT_PROBE_TIMEOUT_MS,
        'Portal output barrier probe',
      );
      expect(exitCode, diagnostic).toBe(0);
      const result: unknown = JSON.parse(text);
      expect(result).toEqual({
        exited: false,
        after: outcome === 'pending read',
      });
    } finally {
      if (child.exitCode === null) {
        child.kill('SIGKILL');
      }
      await withDeadline(
        child.exited,
        PORTAL_OUTPUT_PROBE_TIMEOUT_MS,
        'Portal output probe exit',
      );
    }
  },
  realProcessTestTimeout({
    waitsMs: [PORTAL_OUTPUT_PROBE_TIMEOUT_MS],
    cleanupMs: PORTAL_OUTPUT_PROBE_TIMEOUT_MS,
  }),
);

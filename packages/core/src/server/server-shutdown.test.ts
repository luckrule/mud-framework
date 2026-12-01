import { describe, expect, test } from 'bun:test';

import { withDeadline } from 'mud-framework-test-support';

import { createJsonLogger } from '../logging/json-logger.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { fieldsOf, parseLine } from '../testing/server-process.ts';
import type { ChannelCloseStage } from './server-shutdown.ts';
import { ServerShutdown } from './server-shutdown.ts';
import { ServerStartup } from './server-startup.ts';

describe('ServerShutdown', () => {
  test('a shutdown flow that throws has closed the link by the time its completion is observed', async () => {
    const lines: string[] = [];
    const logger = createJsonLogger({ sink: (line) => lines.push(line) });
    // Only the first call closes, as with the process's own `closeChannel`.
    let closedAs: ChannelCloseStage | undefined;
    const completed = Promise.withResolvers<void>();
    // Read in the completion's first reaction, where `run()` resumes. After
    // `withDeadline`'s extra turns, a close deferred past that point would
    // already look done.
    const closedWhenCompleted = completed.promise.then(() => closedAs);
    const shutdown = new ServerShutdown({
      logger,
      readAbortBudgetMs: () => 1000,
      // The process's own `sendQuietly` never throws; a dependency that does is
      // the only way into the fallback, which guards against what the flow
      // does not expect.
      sendQuietly: () => {
        throw new Error('the closed message could not be handled');
      },
      closeChannel: (_reason, stage) => {
        closedAs ??= stage;
      },
      markShuttingDown: () => undefined,
      complete: () => {
        completed.resolve();
      },
      rejectCompletion: (reason) => {
        completed.reject(new Error(`the completion was rejected: ${reason}`));
      },
    });
    // A start that never ran opened nothing, so its release settles at once.
    const startup = new ServerStartup({
      options: {
        createBackend: () => new MemoryStorageBackend(),
        extensions: [],
        timeoutMs: 1000,
      },
      logger,
      onFailure: () => undefined,
    });

    shutdown.begin({ startup }, { type: 'shutdown', timeoutMs: 1000 });

    const closed = await withDeadline(
      closedWhenCompleted,
      1000,
      'the failed shutdown did not complete',
    );
    expect(closed).toBe('shutdown');
    const failures = lines
      .map(parseLine)
      .filter((line) => line.code === 'SHUTDOWN_FAILED');
    expect(failures).toEqual([expect.objectContaining({ level: 'error' })]);
    expect(fieldsOf(failures[0])).toEqual(['code', 'reason']);
    expect(failures[0]?.reason).toContain('could not be handled');
  });
});

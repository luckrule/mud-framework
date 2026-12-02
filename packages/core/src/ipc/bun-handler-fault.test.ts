import { describe, expect, test } from 'bun:test';

import { parseJsonLine, withDeadline } from 'mud-framework-test-support';

const EXIT_TIMEOUT_MS = 2000;
const CHILD_CHANNEL_URL = new URL('./bun-child.ts', import.meta.url).href;
const CHILD_LOGGER_URL = new URL('../logging/json-logger.ts', import.meta.url)
  .href;
const SERVER_CHILD = `
const { createProcessChannel } = await import(${JSON.stringify(CHILD_CHANNEL_URL)});
const { createJsonLogger } = await import(${JSON.stringify(CHILD_LOGGER_URL)});
const logger = createJsonLogger({ level: 'debug', sink: (line) => console.log(line) });
let channel;
channel = createProcessChannel({
  logger,
  onHandlerError() {
    logger.info({ stage: 'cleanup-started' }, 'handler fault cleanup started');
    setTimeout(() => {
      logger.info({ stage: 'cleanup-finished' }, 'handler fault cleanup finished');
      process.exitCode = 1;
      channel.close('handler failed');
    }, 10);
  },
});
const handler = () => { throw new Error('server handler broke'); };
if (process.argv[1] === 'replay') {
  process.once('message', () => channel.onMessage(handler));
} else {
  channel.onMessage(handler);
}
`;

describe('real process handler faults', () => {
  test.each(['arrival', 'replay'])(
    'the Server endpoint handles a fault during %s, cleans up, and exits with failure',
    async (delivery) => {
      const disconnected = Promise.withResolvers<void>();
      const child = Bun.spawn({
        cmd: [process.execPath, '-e', SERVER_CHILD, delivery],
        ipc: () => undefined,
        onDisconnect: () => {
          disconnected.resolve();
        },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const stdout = new Response(child.stdout).text();
      const stderr = new Response(child.stderr).text();

      try {
        child.send({ type: 'hello' });
        child.send({ type: 'activate' });
        const [exitCode, , out, err] = await withDeadline(
          Promise.all([child.exited, disconnected.promise, stdout, stderr]),
          EXIT_TIMEOUT_MS,
          'Server child did not exit, disconnect and finish its handler fault logs',
        );
        const lines = out
          .split('\n')
          .filter((line) => line.length > 0)
          .map((line) => parseJsonLine(line, 'Server child log'));

        expect(exitCode).toBe(1);
        expect(err).toBe('');
        expect(
          lines.find((line) => line.code === 'IPC_HANDLER_FAILED'),
        ).toMatchObject({
          level: 'error',
          code: 'IPC_HANDLER_FAILED',
          side: 'server',
          reason: 'server handler broke',
        });
        expect(lines.map((line) => line.msg)).toEqual([
          'ipc message handler failed; server generation stopping',
          'handler fault cleanup started',
          'handler fault cleanup finished',
        ]);
      } finally {
        if (child.exitCode === null) {
          child.kill();
        }
        await child.exited;
      }
    },
  );
});

import { mock } from 'bun:test';
import * as fs from 'node:fs';

const gate = process.env.HOT_SWITCH_STARTUP_GATE;
if (gate === undefined) {
  throw new Error('HOT_SWITCH_STARTUP_GATE is required');
}

const mkdir = fs.mkdirSync;
await mock.module('node:fs', () => ({
  ...fs,
  mkdirSync: (...args: Parameters<typeof mkdir>) => {
    if (args[0] === process.env.GAME_SLICE_DATA_DIR) {
      const pendingGate = `${gate}.${process.pid}.tmp`;
      fs.writeFileSync(pendingGate, String(process.pid), { flag: 'wx' });
      fs.renameSync(pendingGate, gate);
      // Hold the actual writer before mkdir without letting disconnect or the
      // parent watch advance first; the test releases it after Portal exits.
      process.kill(process.pid, 'SIGSTOP');
    }
    return mkdir(...args);
  },
}));

await import('../../../examples/game-slice/src/server.ts');

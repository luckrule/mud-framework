import { mock } from 'bun:test';
import * as fs from 'node:fs';
import { basename, dirname } from 'node:path';

const gate = process.env.HOT_SWITCH_STARTUP_GATE;
const release = process.env.HOT_SWITCH_STARTUP_GATE_RELEASE;
if (gate === undefined || release === undefined) {
  throw new Error('startup gate and release paths are required');
}

if (process.argv[2] === 'wait-for-release') {
  await new Promise<void>((resolve, reject) => {
    if (fs.existsSync(release)) {
      resolve();
      return;
    }
    const watcher = fs.watch(dirname(release), (_event, name) => {
      if (
        (name === null || name === basename(release)) &&
        fs.existsSync(release)
      ) {
        watcher.close();
        resolve();
      }
    });
    watcher.on('error', (error: Error) => {
      watcher.close();
      reject(error);
    });
    if (fs.existsSync(release)) {
      watcher.close();
      resolve();
    }
  });
} else {
  const serverStdoutRelease = process.env.HOT_SWITCH_SERVER_STDOUT_RELEASE;
  if (serverStdoutRelease !== undefined) {
    let written = false;
    const watcher = fs.watch(dirname(serverStdoutRelease), (_event, name) => {
      if (
        !written &&
        (name === null || name === basename(serverStdoutRelease)) &&
        fs.existsSync(serverStdoutRelease)
      ) {
        written = true;
        watcher.close();
        process.stdout.write('server: late startup stdout\n');
      }
    });
    watcher.on('error', (error: Error) => {
      watcher.close();
      process.stderr.write(`server stdout release failed: ${error.message}\n`);
    });
    if (fs.existsSync(serverStdoutRelease)) {
      written = true;
      watcher.close();
      process.stdout.write('server: late startup stdout\n');
    }
  }

  const mkdir = fs.mkdirSync;
  await mock.module('node:fs', () => ({
    ...fs,
    mkdirSync: (...args: Parameters<typeof mkdir>) => {
      if (args[0] === process.env.GAME_SLICE_DATA_DIR) {
        const pendingGate = `${gate}.${process.pid}.tmp`;
        fs.writeFileSync(pendingGate, String(process.pid), { flag: 'wx' });
        fs.renameSync(pendingGate, gate);
        // Block before the real mkdir so disconnect and parent-watch callbacks
        // cannot run ahead; a separate process waits on release-file events.
        const waiting = Bun.spawnSync({
          cmd: [
            process.execPath,
            '--no-env-file',
            import.meta.path,
            'wait-for-release',
          ],
          stdin: 'ignore',
          stdout: 'ignore',
          stderr: 'inherit',
        });
        if (waiting.exitCode !== 0) {
          throw new Error(`startup gate wait failed: ${waiting.exitCode}`);
        }
      }
      return mkdir(...args);
    },
  }));

  await import('../../../examples/game-slice/src/server.ts');
}

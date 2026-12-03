import { dlopen, ptr } from 'bun:ffi';

import { isProcessAlive, withDeadline } from 'mud-framework-test-support';

const POLLHUP = 0x10;

function observeReaping(pids: readonly number[]): void {
  const native = dlopen('libc.so.6', {
    pidfd_open: { args: ['i32', 'u32'], returns: 'i32' },
    poll: { args: ['ptr', 'u64', 'i32'], returns: 'i32' },
    close: { args: ['i32'], returns: 'i32' },
  });
  const descriptors = new Int32Array(pids.length * 2);
  let pending = 0;
  try {
    for (const [index, pid] of pids.entries()) {
      const fd = native.symbols.pidfd_open(pid, 0);
      descriptors[index * 2] = fd;
      if (fd < 0) {
        if (isProcessAlive(pid)) {
          throw new Error(`could not observe process ${pid} with pidfd_open`);
        }
        continue;
      }
      // pollfd is an int fd followed by short events/revents. POLLIN only
      // proves exit; POLLHUP proves reaping, which is what ESRCH requires.
      descriptors[index * 2 + 1] = POLLHUP;
      pending += 1;
    }
    while (pending > 0) {
      if (native.symbols.poll(ptr(descriptors), pids.length, -1) < 1) {
        throw new Error('pidfd reaping notification failed');
      }
      for (let index = 0; index < pids.length; index += 1) {
        const events = descriptors[index * 2 + 1];
        const fd = descriptors[index * 2];
        if (fd === undefined || fd < 0 || events === undefined) {
          continue;
        }
        const returned = events >>> 16;
        if ((returned & POLLHUP) !== 0) {
          native.symbols.close(fd);
          descriptors[index * 2] = -1;
          pending -= 1;
        } else if (returned !== 0) {
          throw new Error(`unexpected pidfd events: ${returned}`);
        }
      }
    }
  } finally {
    native.close();
  }
}

/** Runs the blocking kernel event wait outside the test runner's event loop. */
export async function waitForProcessExits(
  pids: readonly number[],
  timeoutMs: number,
  description: string,
): Promise<void> {
  if (pids.some((pid) => !Number.isSafeInteger(pid) || pid <= 0)) {
    throw new Error('process exit observation requires positive integer PIDs');
  }
  const alive = pids.filter(isProcessAlive);
  if (alive.length === 0) {
    return;
  }
  if (process.platform !== 'linux') {
    throw new Error(`no PID reaping event source on ${process.platform}`);
  }
  const observer = Bun.spawn({
    cmd: [
      process.execPath,
      '--no-env-file',
      import.meta.path,
      ...alive.map(String),
    ],
    stdin: 'ignore',
    stdout: 'ignore',
    stderr: 'pipe',
  });
  const diagnostic = new Response(observer.stderr).text();
  try {
    const code = await withDeadline(observer.exited, timeoutMs, description);
    if (code !== 0) {
      throw new Error(`process exit observer failed: ${await diagnostic}`);
    }
    const survivors = alive.filter(isProcessAlive);
    if (survivors.length > 0) {
      throw new Error(`process exits unconfirmed: ${survivors.join(', ')}`);
    }
  } finally {
    observer.kill('SIGKILL');
    await observer.exited;
    await diagnostic;
  }
}

if (import.meta.main) {
  observeReaping(process.argv.slice(2).map(Number));
}

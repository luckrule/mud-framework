import type { IpcChannel } from '../ipc/channel.ts';
import { createInMemoryChannelPair } from '../ipc/channel.ts';
import type { IpcMessage } from '../ipc/protocol.ts';
import { parseIpcMessage } from '../ipc/protocol.ts';
import type { ServerExitStatus, SpawnedServer } from '../ipc/spawn-port.ts';
import { createJsonLogger } from '../logging/json-logger.ts';
import type { StorageBackend } from '../storage/types.ts';
import { MemoryStorageBackend } from '../testing/memory-backend.ts';
import { parseLine, received } from '../testing/server-process.ts';
import type { Extension, StartupContext } from './extension.ts';
import { runServerProcessWithTestOptions } from './server-process.ts';

export interface ActivationHarnessOptions {
  extensions?: readonly Extension[];
  /** Gates backend creation so a test can hold the Server in `starting`. */
  createBackend?: (context: StartupContext) => Promise<StorageBackend>;
  /** Forwarded as is; an invalid value fails the start before any backend. */
  maxEventsPerRequest?: number;
  /** Overrides the abort budget so a test need not wait the real 5s. */
  abortTimeoutMs?: number;
  /** Enables the parent-liveness poll; off by default (no real parent here). */
  parentCheckIntervalMs?: number;
  /** Lets a test pretend the process was reparented. */
  readParentPid?: () => number;
  /** Wraps the Server endpoint to break one part of the link. */
  wrapChannel?: (channel: IpcChannel) => IpcChannel;
  /** Sent before the Server subscribes, so its subscription replays them. */
  buffered?: readonly IpcMessage[];
  /**
   * Portal's answer to each message it receives, run inside the Server's send
   * the way a Portal that answers at once behaves.
   */
  respond?: (message: IpcMessage, portal: IpcChannel) => void;
  /** Sees each log line as it is written, for a test that must act right there. */
  onLog?: (line: Record<string, unknown>, portal: IpcChannel) => void;
}

export function activationHarness(options: ActivationHarnessOptions = {}) {
  const [portal, channel] = createInMemoryChannelPair();
  const messages: unknown[] = [];
  portal.onMessage((raw) => {
    messages.push(raw);
    const parsed = parseIpcMessage(raw);
    if (parsed.ok) {
      options.respond?.(parsed.message, portal);
    }
  });
  for (const message of options.buffered ?? []) {
    portal.send(message);
  }
  const lines: string[] = [];
  const logger = createJsonLogger({
    sink: (line) => {
      lines.push(line);
      options.onLog?.(parseLine(line), portal);
    },
  });
  let created = 0;
  const done = runServerProcessWithTestOptions({
    createBackend: async (context) => {
      created += 1;
      return options.createBackend?.(context) ?? new MemoryStorageBackend();
    },
    extensions: options.extensions ?? [],
    timeoutMs: 1000,
    maxEventsPerRequest: options.maxEventsPerRequest,
    logger,
    channel: options.wrapChannel?.(channel) ?? channel,
    abortTimeoutMs: options.abortTimeoutMs,
    parentCheckIntervalMs: options.parentCheckIntervalMs ?? 0,
    readParentPid: options.readParentPid,
  });
  return {
    portal,
    messages,
    logs: () => lines.map(parseLine),
    done,
    created: () => created,
    async stop(): Promise<void> {
      portal.close('test finished');
      await done.catch(() => undefined);
    },
  };
}

export function hello(h: ReturnType<typeof activationHarness>): void {
  h.portal.send({ type: 'hello' });
}

export function activate(h: ReturnType<typeof activationHarness>): void {
  h.portal.send({ type: 'activate' });
}

export function types(h: ReturnType<typeof activationHarness>): string[] {
  return received(h.messages).map((message) => message.type);
}

/**
 * A Server handle for `channel` that reports its exit when the Server sends
 * `closed`. The Portal side of an in-memory pair delivers synchronously, which
 * is what makes "deliver the instant `ready` arrives" reproducible here.
 */
export function linkedServer(channel: IpcChannel): SpawnedServer {
  const exit = Promise.withResolvers<ServerExitStatus>();
  let info: ServerExitStatus | undefined;
  const record = (value: ServerExitStatus): void => {
    if (info !== undefined) {
      return;
    }
    info = value;
    exit.resolve(value);
  };
  return {
    channel: {
      send: (message) => channel.send(message),
      onMessage: (handler) =>
        channel.onMessage((raw) => {
          const parsed = parseIpcMessage(raw);
          if (parsed.ok && parsed.message.type === 'closed') {
            record({ code: 0, signal: null, observed: true });
          }
          handler(raw);
        }),
      onClose: (handler) => channel.onClose(handler),
      close: (reason) => channel.close(reason),
    },
    exited: exit.promise,
    lastExit: () => info,
    kill: () => record({ code: null, signal: 'SIGKILL', observed: true }),
  };
}

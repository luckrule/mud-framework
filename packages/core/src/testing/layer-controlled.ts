import type { BufferedServerEvent } from '../shared/events.ts';
import type {
  ExecutorOutcome,
  ExecutorRequest,
  RequestExecutor,
  SessionChange,
} from '../shared/executor.ts';

export interface ControlledExecutor {
  executor: RequestExecutor;
  /** Methods whose execution started, in order. */
  started: string[];
  /** Methods whose execution returned, in order. */
  finished: string[];
  /** Every `ExecutorRequest` the layer handed over, in call order. */
  requests: ExecutorRequest[];
  /** Request ids the layer asked to cancel, in call order. */
  cancelled: string[];
  /** Settles every `hang` call that is waiting. */
  release: () => void;
  /**
   * Keeps every later `cancel` pending until the returned function runs, so a
   * test can act while a disconnect is still cancelling.
   */
  holdCancels: () => () => void;
}

/**
 * An executor that reports a Session change for the methods the options name
 * (`sessionOf` binds, `changeOf` can return either change or none), hangs on
 * `hang` until released, and succeeds immediately otherwise, carrying the
 * events `eventsOf` returns for the request. `cancel` is
 * recorded but never ends a request: the reconnect tests need a request that
 * outlives its connection, so the layer's own bounded waits are what get
 * measured rather than the executor's, and a test that must rule out a cancel
 * asserts on `cancelled` instead.
 */
export function controlledExecutor(
  options: {
    sessionOf?: (method: string) => string | undefined;
    changeOf?: (method: string) => SessionChange | undefined;
    eventsOf?: (
      request: ExecutorRequest,
    ) => readonly BufferedServerEvent[] | undefined;
  } = {},
): ControlledExecutor {
  const started: string[] = [];
  const finished: string[] = [];
  const requests: ExecutorRequest[] = [];
  const cancelled: string[] = [];
  const hang = Promise.withResolvers<void>();
  let cancelGate: Promise<void> | undefined;
  return {
    started,
    finished,
    requests,
    cancelled,
    release: () => {
      hang.resolve();
    },
    holdCancels: () => {
      const gate = Promise.withResolvers<void>();
      cancelGate = gate.promise;
      return () => {
        cancelGate = undefined;
        gate.resolve();
      };
    },
    executor: {
      start: () => Promise.resolve(),
      execute: async (request) => {
        started.push(request.method);
        requests.push(request);
        if (request.method === 'hang') {
          await hang.promise;
        }
        finished.push(request.method);
        const sessionId = options.sessionOf?.(request.method);
        const sessionChange =
          options.changeOf !== undefined
            ? options.changeOf(request.method)
            : sessionId === undefined
              ? undefined
              : { type: 'bind' as const, sessionId };
        const events = options.eventsOf?.(request);
        const outcome: ExecutorOutcome = { ok: true, result: request.method };
        if (sessionChange !== undefined) {
          outcome.sessionChange = sessionChange;
        }
        if (events !== undefined) {
          outcome.events = events;
        }
        return outcome;
      },
      cancel: (requestId) => {
        cancelled.push(requestId);
        return cancelGate ?? Promise.resolve();
      },
      close: () => Promise.resolve(),
      health: () => ({ state: 'ready', ready: true }),
    },
  };
}

import { readyMessage } from '../ipc/outbound.ts';
import type { IpcMessage } from '../ipc/protocol.ts';
import type { Logger } from '../logging/types.ts';
import { RequestRunner } from './request-runner.ts';
import type { ServerProcessOptions } from './server-process-options.ts';
import type { ServerShutdown } from './server-shutdown.ts';
import type { Runtime } from './server-startup.ts';
import { ServerStartup } from './server-startup.ts';

export interface ActivationDeps {
  readonly options: ServerProcessOptions;
  readonly logger: Logger;
  readonly shutdown: ServerShutdown;
  readonly activation: PromiseWithResolvers<void>;
  /** Enters `starting`; from here a stop request closes through `startup`. */
  readonly beginStarting: (startup: ServerStartup) => void;
  /** Enters `active`; the readiness barrier is sent immediately after. */
  readonly activate: () => void;
  readonly enterShuttingDown: () => void;
  readonly isActive: () => boolean;
  /** Records the running pieces so the liveness paths can reach them. */
  readonly attach: (runtime: Runtime, runner: RequestRunner) => void;
  readonly sendBarrier: (message: IpcMessage, what: string) => void;
  /** Whether the message was written; a false result also drops request events. */
  readonly sendQuietly: (message: IpcMessage, what: string) => boolean;
}

/**
 * Runs once `activate` arrives: opens the runtime through `ServerStartup`,
 * attaches the runner, marks the process active and only then sends
 * `ready`. The existing IPC handlers route through the current runner and phase.
 *
 * A stop request during the start does not wait for it: it releases the start
 * and owns the outcome, so a released start returns here without settling
 * anything. A start that fails first keeps its failure: it enters
 * `shutting-down` in the turn it reports it, so a later stop takes nothing over.
 */
export async function startAndServe(deps: ActivationDeps): Promise<void> {
  const { options, logger, shutdown } = deps;
  const startup = new ServerStartup({
    options,
    logger,
    onFailure: () => {
      deps.enterShuttingDown();
    },
  });
  deps.beginStarting(startup);
  let runtime: Runtime;
  try {
    ({ runtime } = await startup.run());
  } catch (error) {
    if (startup.released) {
      return;
    }
    // No `closed` follows a failed start, so its close gets the fixed abort
    // budget: Portal waits for this exit before it starts another writer.
    await shutdown.drainAndClose({ startup }, shutdown.abortBudgetMs);
    deps.activation.reject(error);
    return;
  }
  if (startup.released) {
    // Released after the last step: that release closes this runtime too.
    return;
  }
  const runner = new RequestRunner({
    runtime,
    logger,
    send: (message, what) => deps.sendQuietly(message, what),
    // The phase stays in the facade: `shutdown` owns it, and the runner only
    // asks.
    accepting: () => deps.isActive(),
  });
  deps.attach(runtime, runner);
  // In this order and no other: the runner is attached, the
  // phase says requests may run, and only then is the barrier crossed. A
  // Portal is entitled to deliver the instant it sees `ready`, so anything
  // sent before this point would arrive with nowhere to go and be dropped.
  deps.activate();
  try {
    deps.sendBarrier(readyMessage(process.pid, runtime.capabilities), 'ready');
  } catch (error) {
    // The barrier was never crossed, so this process is not a Server anyone
    // can use: leaving the backend open would keep a writer alive beside the
    // replacement, and leaving the phase `active` would promise work
    // this process cannot deliver. Rejecting the activation is what makes
    // `run()` end as a startup failure instead of parking forever.
    //
    // The drain is here for the channel that delivers `ready` and only then
    // throws: a request flushed by that delivery may already be running, and
    // the backend must not close under it.
    deps.enterShuttingDown();
    await shutdown.drainAndClose({ runtime, runner }, shutdown.abortBudgetMs);
    deps.activation.reject(error);
    return;
  }
  logger.info(
    { pid: process.pid, capabilities: runtime.capabilities },
    'server process ready',
  );
  deps.activation.resolve();
}

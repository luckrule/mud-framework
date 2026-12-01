import type { Logger } from '../logging/types.ts';
import type { RequestExecutor } from '../shared/executor.ts';
import { messageOf } from '../shared/validation.ts';
import { checkBackendCapabilities } from '../storage/capabilities.ts';
import { degradations } from '../storage/degradations.ts';
import { unmetRequirements } from '../storage/requirements.ts';
import type { StorageBackend, StorageCapabilities } from '../storage/types.ts';
import { DispatcherExecutor } from './dispatcher-executor.ts';
import { resolveMaxEventsPerRequest } from './dispatcher-scope.ts';
import { Dispatcher } from './dispatcher.ts';
import type { Extension, ExtensionRegistrar } from './extension.ts';
import type { ServerProcessOptions } from './server-process-options.ts';

/**
 * The process could not reach the readiness barrier: backend creation, the
 * capability self-check, an Extension's unmet requirements or its `register`
 * failed. `ready` was not sent, so Portal must not have started delivering
 * requests.
 */
export class ServerStartupError extends Error {
  readonly code = 'SERVER_STARTUP_FAILED';
  readonly reason: string;

  constructor(reason: string) {
    super(`server process failed to start: ${reason}`);
    this.name = 'ServerStartupError';
    this.reason = reason;
  }
}

/** The stop that ended a start before `ready`. */
export type StartupAbortTrigger = 'shutdown' | 'channel-closed' | 'parent-gone';

/**
 * The reason a startup hook's `signal` aborts with. One code for every stop,
 * like the other process errors; `trigger` tells the stops apart, so a hook
 * branches on it rather than on the message.
 */
export class ServerStartupAbortedError extends Error {
  readonly code = 'SERVER_STARTUP_ABORTED';
  readonly trigger: StartupAbortTrigger;
  readonly reason: string;

  constructor(trigger: StartupAbortTrigger, reason: string) {
    super(`server startup aborted by ${trigger}: ${reason}`);
    this.name = 'ServerStartupAbortedError';
    this.trigger = trigger;
    this.reason = reason;
  }
}

/** The running pieces a started Server hands to the process that owns it. */
export interface Runtime {
  readonly dispatcher: Dispatcher;
  readonly executor: RequestExecutor;
  readonly capabilities: StorageCapabilities;
}

/** What a completed startup hands back to the process that owns the lifecycle. */
export interface StartupResult {
  readonly runtime: Runtime;
  /** Extensions that were skipped for unmet capabilities. */
  readonly skippedExtensions: number;
}

export interface StartupDeps {
  readonly options: ServerProcessOptions;
  readonly logger: Logger;
  /**
   * Called in the turn a step fails, before the failure is logged. The caller
   * sees the rejection only a microtask later, and a stop in between must
   * already find the start failed instead of taking it over.
   */
  readonly onFailure: () => void;
}

/**
 * Brings a Server up to the readiness barrier: backend, capability self-check,
 * degradation warnings, dispatcher and extensions.
 *
 * It deliberately does not send `ready` and does not attach inbound handlers.
 * Both belong to the caller, in one order: install the full handler, set the
 * process active, and only then announce `ready`. A `ready` sent from here would
 * cross the barrier while requests still have nowhere to go, and a Portal that
 * delivers immediately after `ready` would lose
 * them.
 *
 * Opening and closing are split so the caller can bound the close: `run` only
 * opens, `release` stops the start at its next step and aborts the signal its
 * hooks got, and `close` closes what it opened. Business code that never
 * returns therefore cannot hold a stop: a pending `register` is no longer
 * awaited, since the framework gives it no storage to hold open, and a backend
 * still being created is closed once it arrives.
 */
export class ServerStartup {
  private readonly deps: StartupDeps;
  /** Its signal is the one `createBackend` and every `register` get. */
  private readonly stop = new AbortController();
  /** Set before `createBackend` runs, so a close at any point finds it. */
  private creating: Promise<StorageBackend> | undefined;
  private backendPending = false;
  private dispatcher: Dispatcher | undefined;
  private closing: Promise<void> | undefined;

  constructor(deps: StartupDeps) {
    this.deps = deps;
  }

  /** Whether `release` was called; a released start takes no further step. */
  get released(): boolean {
    return this.stop.signal.aborted;
  }

  /** Whether `createBackend` was called and has not returned yet. */
  get creatingBackend(): boolean {
    return this.backendPending;
  }

  /**
   * Opens the runtime; call once. Rejects with `ServerStartupError` when a step
   * fails, logged once and with the close of whatever was opened already
   * begun. Once released it rejects without reporting a failure, because the
   * caller that released it owns the outcome.
   */
  async run(): Promise<StartupResult> {
    const { options, logger } = this.deps;
    let maxEventsPerRequest: number;
    try {
      // The cap is validated before any storage is opened, so an
      // invalid configuration refuses startup without creating a backend. The
      // Dispatcher validates again as its own precondition.
      maxEventsPerRequest = resolveMaxEventsPerRequest(
        options.maxEventsPerRequest,
      );
    } catch (error) {
      throw this.failure(error);
    }
    const created = Promise.withResolvers<StorageBackend>();
    this.creating = created.promise;
    this.backendPending = true;
    void createBackend(options, this.stop.signal)
      .finally(() => {
        this.backendPending = false;
      })
      .then(created.resolve, created.reject);
    let backend: StorageBackend;
    try {
      backend = await created.promise;
    } catch (error) {
      throw this.failure(error);
    }
    if (this.released) {
      throw releasedError();
    }
    let runtime: Runtime;
    let skippedExtensions: number;
    try {
      // The backend self-checks its declaration before any
      // handler can see it. A declaration the framework cannot reason about is
      // refused here, not degraded into undefined later.
      const checked = checkBackendCapabilities(backend.capabilities());
      if (!checked.ok) {
        throw new ServerStartupError(
          `storage capability self-check failed: ${checked.reason}`,
        );
      }
      // A backend weaker than the strongest level is a degradation,
      // reported once per dimension here so it stays at startup volume. The
      // `ready` info line below carries the full declaration; these lines carry
      // what each shortfall costs the business. Both are needed: one for the
      // whole picture, one per consequence.
      for (const degradation of degradations(checked.capabilities)) {
        logger.warn(
          {
            capability: degradation.capability,
            declared: degradation.declared,
            consequence: degradation.consequence,
          },
          'storage capability degraded',
        );
      }
      const dispatcher = new Dispatcher({
        backend,
        timeoutMs: options.timeoutMs,
        maxEventsPerRequest,
        authorize: options.authorize,
        logger,
      });
      this.dispatcher = dispatcher;
      runtime = {
        dispatcher,
        executor: new DispatcherExecutor({ dispatcher }),
        capabilities: checked.capabilities,
      };
      // Every Extension is checked against the backend and
      // registered before Portal can deliver anything.
      skippedExtensions = await registerExtensions(
        options.extensions,
        dispatcher,
        checked.capabilities,
        logger,
        this.stop.signal,
      );
    } catch (error) {
      void this.close();
      throw this.failure(error);
    }
    if (this.released) {
      throw releasedError();
    }
    if (
      skippedExtensions > 0 &&
      skippedExtensions === options.extensions.length
    ) {
      // Still ready: a Server with no handlers answers every request with
      // UNKNOWN_METHOD, which is diagnosable, whereas refusing to start would
      // take down a process the Portal is waiting on. The line is the signal.
      logger.warn(
        { total: options.extensions.length, skipped: skippedExtensions },
        'no extension registered: every extension was skipped',
      );
    }
    // The readiness barrier is the caller's: it is crossed only
    // once a request handler exists and the process is active, which cannot be
    // known here. The caller logs and sends `ready` together, so this line would
    // otherwise claim readiness before the wire did.
    return { runtime, skippedExtensions };
  }

  /**
   * Stops the start in this turn: the hooks' signal aborts with `trigger` as
   * its reason before anything else runs, and the start takes no further step.
   * Then closes what it opened; see `close`.
   */
  release(trigger: StartupAbortTrigger, reason: string): Promise<void> {
    this.stop.abort(new ServerStartupAbortedError(trigger, reason));
    return this.close();
  }

  private failure(error: unknown): Error {
    if (this.released) {
      return releasedError();
    }
    this.deps.onFailure();
    return reportStartupFailure(error, this.deps.logger);
  }

  /**
   * Closes what the start opened, at most once. The promise settles with that
   * close, which for a backend still being created waits for the creation; the
   * caller bounds the wait, and settling does not mean storage was released. A
   * failed start closes through here without `release`: none of its hooks is
   * still running, so there is nothing to abort.
   * Call only after `release` or a failure in `run`.
   */
  close(): Promise<void> {
    if (this.closing === undefined) {
      this.closing = this.closeOpened();
      // A failed start begins the close before any caller waits on it, so its
      // rejection must not surface as unhandled in the meantime.
      void this.closing.catch(() => undefined);
    }
    return this.closing;
  }

  private async closeOpened(): Promise<void> {
    if (this.dispatcher !== undefined) {
      await this.dispatcher.close();
      return;
    }
    // A failed creation opened nothing to close.
    const backend = await this.creating?.catch(() => undefined);
    await backend?.close();
  }
}

function releasedError(): Error {
  return new Error('server startup was released before ready');
}

/**
 * Checks each Extension against the backend declaration and registers the
 * ones it satisfies. Returns how many were skipped.
 *
 * A skipped Extension never has its `register` called, so none of its
 * handlers exist; one Extension being skipped does not affect the others. A
 * `required` Extension that fails is different: the process cannot run
 * without it, so startup is refused before `ready`.
 *
 * Stops at the first `register` still pending when `released` aborts.
 */
async function registerExtensions(
  extensions: readonly Extension[],
  dispatcher: Dispatcher,
  capabilities: StorageCapabilities,
  logger: Logger,
  released: AbortSignal,
): Promise<number> {
  let skipped = 0;
  for (const extension of extensions) {
    const unmet = unmetRequirements(capabilities, extension.requires ?? {});
    if (unmet.length === 0) {
      // The Extension never sees the dispatcher, so it cannot forget (or
      // override) the name its handlers are logged under.
      const registrar: ExtensionRegistrar = {
        register: (method, handler, options) => {
          dispatcher.register(method, handler, {
            ...options,
            extension: extension.name,
          });
        },
      };
      // oxlint-disable-next-line eslint/no-await-in-loop -- registration order is the contract: a later Extension may rely on an earlier one's handlers
      await untilReleased(
        extension.register(registrar, { signal: released }),
        released,
      );
      if (released.aborted) {
        return skipped;
      }
      logger.info({ extension: extension.name }, 'extension registered');
      continue;
    }
    if (extension.required === true) {
      logger.error(
        { extension: extension.name, unmet },
        'required extension cannot start',
      );
      throw new ServerStartupError(
        `required extension "${extension.name}" cannot start: ${unmet.join('; ')}`,
      );
    }
    skipped += 1;
    logger.warn(
      { extension: extension.name, unmet },
      'extension skipped: storage capabilities unmet',
    );
  }
  return skipped;
}

/**
 * Waits for `step` unless `released` aborts first. The race also consumes a
 * rejection that lands after the release, which nobody reads any more.
 */
function untilReleased(
  step: void | Promise<void>,
  released: AbortSignal,
): Promise<void> {
  const abandoned = Promise.withResolvers<void>();
  if (released.aborted) {
    abandoned.resolve();
  } else {
    released.addEventListener(
      'abort',
      () => {
        abandoned.resolve();
      },
      { once: true },
    );
  }
  return Promise.race([step, abandoned.promise]);
}

async function createBackend(
  options: ServerProcessOptions,
  signal: AbortSignal,
): Promise<StorageBackend> {
  try {
    return await options.createBackend({ signal });
  } catch (error) {
    throw new ServerStartupError(
      `storage backend could not be created: ${messageOf(error)}`,
    );
  }
}

/** Wraps a startup failure once and emits the single failure line. */
function reportStartupFailure(
  error: unknown,
  logger: Logger,
): ServerStartupError {
  let failure: ServerStartupError;
  try {
    failure =
      error instanceof ServerStartupError
        ? error
        : new ServerStartupError(messageOf(error));
  } catch {
    failure = new ServerStartupError(messageOf(error));
  }
  try {
    logger.error(
      { code: failure.code, reason: failure.reason },
      'server process failed to start',
    );
  } catch {
    // Diagnostic getters must not replace the startup failure.
  }
  return failure;
}

import type { StorageRequirements } from '../storage/requirements.ts';
import type { Handler, HandlerOptions } from './dispatcher.ts';

/**
 * What an Extension may declare for one handler. The owning Extension is
 * tagged automatically, so `extension` is removed: a consumer must not be able
 * to overwrite the name its request logs are attributed to.
 */
export type HandlerRegistrationOptions = Omit<HandlerOptions, 'extension'>;

/**
 * What an Extension registers through: the owning Extension is tagged
 * automatically so request logs can name it.
 */
export interface ExtensionRegistrar {
  register(
    method: string,
    handler: Handler,
    options?: HandlerRegistrationOptions,
  ): void;
}

/**
 * What the startup hooks receive: `createBackend` and each Extension's
 * `register` get the same `signal`.
 */
export interface StartupContext {
  /**
   * Aborts in the turn a `shutdown`, a closed link or a lost parent stops the
   * start before `ready`, with a `ServerStartupAbortedError` as its reason.
   * Cooperative: the stop's budget still bounds a hook that ignores it. It
   * never aborts after the start is over, so a runtime stop or a failed start
   * leaves it untouched: the runtime close belongs to the drain and
   * `backend.close()`, and a failed start has no hook still running.
   */
  readonly signal: AbortSignal;
}

/**
 * A packaged unit of business capability: it registers handlers and
 * declares the storage capabilities it cannot work without.
 */
export interface Extension {
  /** Names the extension in logs; the only stable handle on it. */
  readonly name: string;
  /** Minimum storage capabilities. Omitted means it runs on any backend. */
  readonly requires?: StorageRequirements;
  /**
   * Marks the extension as required for this process to start.
   * A required extension whose requirements are unmet refuses the whole
   * startup instead of being skipped.
   */
  readonly required?: boolean;
  register(
    registrar: ExtensionRegistrar,
    context: StartupContext,
  ): void | Promise<void>;
}

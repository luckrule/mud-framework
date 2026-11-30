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
  register(registrar: ExtensionRegistrar): void | Promise<void>;
}

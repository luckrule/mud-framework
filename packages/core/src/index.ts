/**
 * Framework core public surface. The in-memory backend and the fake transport
 * are deliberately not exported here: the framework package must not ship
 * backend or transport implementations;
 * tests import them by path instead.
 *
 * The connection layer and codec are exported: they are framework behaviour
 * (ordering, error mapping, wire envelope), not a transport or backend
 * implementation.
 *
 * The Portal <-> Server IPC contract is exported for the same reason: it is
 * framework behaviour both processes must agree on, and `exports`
 * allows no deep paths. That covers the channel implementations too:
 * `spawnBunServer` and `createProcessChannel` are the Portal and Server ends of
 * that link, not a client-side Transport implementation, so exporting them does
 * not make a transport swap change the core. Its in-memory channel
 * pair stays private for the same reason as the fake transport: it is a test
 * double, not a framework implementation.
 *
 * `safeLogger` is exported so every component that accepts an injected logger
 * (in this package or another) wraps it the same way, keeping a logging fault
 * out of framework control flow.
 *
 * `ServerSwitchError` is exported because `IpcExecutor.switchTo` rejects with it:
 * a caller needs the failure stage and whether the old Server is still serving
 * to decide whether a retry is safe, and matching on the message text cannot
 * answer that.
 *
 * `unmetRequirements` is exported so a caller can pre-check an Extension's
 * storage requirements against backend capabilities without starting a Server
 * using the same comparison the Server applies at startup. That
 * comparison must exist in one place only; a second copy would drift.
 */
export type {
  StorageBackend,
  StorageCapabilities,
  StorageTransaction,
} from './storage/types.ts';
export type { StorageRequirements } from './storage/requirements.ts';
export { unmetRequirements } from './storage/requirements.ts';
export type {
  Extension,
  ExtensionRegistrar,
  HandlerRegistrationOptions,
  StartupContext,
} from './server/extension.ts';
export type {
  Transport,
  TransportCloseReason,
  TransportConnection,
  TransportHandlers,
} from './transport/types.ts';
export type {
  AccessContext,
  DispatcherOptions,
  Handler,
  HandlerAccess,
  HandlerOptions,
  RequestContext,
} from './server/dispatcher.ts';
export type {
  LogFields,
  LogLevel,
  Logger,
  LoggerOptions,
} from './logging/types.ts';
export { createJsonLogger } from './logging/json-logger.ts';
export { safeLogger } from './logging/safe-logger.ts';
export type {
  Codec,
  Envelope,
  EventEnvelope,
  ResponseEnvelope,
  ServerFrame,
} from './shared/codec.ts';
export { JsonCodec } from './shared/codec.ts';
export type {
  BufferedServerEvent,
  ServerEventTarget,
} from './shared/events.ts';
export type {
  ExecutorHealth,
  ExecutorHealthState,
  ExecutorOutcome,
  ExecutorRequest,
  RequestExecutor,
  SessionChange,
} from './shared/executor.ts';
export {
  AUTH_REQUIRED,
  AuthenticationRequiredError,
  BusinessError,
  FORBIDDEN,
  FRAMEWORK_QUEUE_FULL,
  FRAMEWORK_REPLAY_EXHAUSTED,
  FRAMEWORK_SHUTDOWN,
  FRAMEWORK_TIMEOUT,
  ForbiddenError,
  FrameworkTimeoutError,
  INTERNAL_ERROR,
  INVALID_ENVELOPE,
  RequestCancelledError,
  TRANSPORT_CLOSED,
  TRANSPORT_SEND_FAILED,
  UNKNOWN_METHOD,
  UnknownHandlerError,
  WIRE_CODES,
  describeFailure,
  failureLogLevel,
  isFrameworkCode,
} from './shared/wire-codes.ts';
export type { ConnectionLayerOptions } from './portal/connection-layer-options.ts';
export type {
  ConnectionHealth,
  ConnectionHealthState,
} from './portal/health.ts';
export type { EventBacklogSnapshot } from './portal/event-backlog.ts';
export { ConnectionLayer } from './portal/connection-layer.ts';
export type { IpcExecutorOptions } from './portal/executor/ipc-executor-options.ts';
export { IpcExecutor } from './portal/executor/ipc-executor.ts';
export type {
  SwitchFailureDetails,
  SwitchFailureStage,
} from './portal/executor/switch-failure.ts';
export {
  ServerSwitchError,
  isServerSwitchError,
} from './portal/executor/switch-failure.ts';
export type {
  ServerExitStatus,
  SpawnedServer,
  StderrMirrorStatus,
} from './ipc/spawn-port.ts';
export type { ServerProcessOptions } from './server/server-process.ts';
export {
  runServerProcess,
  ServerChannelClosedError,
} from './server/server-process.ts';
export type { StartupAbortTrigger } from './server/server-startup.ts';
export {
  ServerStartupAbortedError,
  ServerStartupError,
} from './server/server-startup.ts';
export type { IpcChannel } from './ipc/channel.ts';
export { IpcChannelClosedError } from './ipc/channel.ts';
export type { IpcMessage, IpcParseResult } from './ipc/protocol.ts';
export { parseIpcMessage } from './ipc/protocol.ts';
export type { BunServerSpawnOptions } from './ipc/bun-spawn.ts';
export { spawnBunServer } from './ipc/bun-spawn.ts';
export { createProcessChannel } from './ipc/bun-child.ts';

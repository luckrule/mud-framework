/**
 * Rejects on error, close or abort, and every settlement releases the wait's
 * listeners. It has no timeout: a caller that gives up must abort `signal`.
 */
export function nextMessage(
  socket: WebSocket,
  options: { signal?: AbortSignal } = {},
): Promise<string | Uint8Array> {
  return new Promise((resolve, reject) => {
    function cleanup(): void {
      socket.removeEventListener('message', onMessage);
      socket.removeEventListener('error', onError);
      socket.removeEventListener('close', onClose);
      options.signal?.removeEventListener('abort', onAbort);
    }

    function onMessage(event: MessageEvent): void {
      cleanup();
      const data: unknown = event.data;
      if (typeof data === 'string' || data instanceof Uint8Array) {
        resolve(data);
        return;
      }
      reject(new Error(`unexpected message type: ${typeof data}`));
    }

    function onError(): void {
      cleanup();
      reject(new Error('socket errored before a reply arrived'));
    }

    function onClose(): void {
      cleanup();
      reject(new Error('socket closed before a reply arrived'));
    }

    function onAbort(): void {
      cleanup();
      const reason: unknown = options.signal?.reason;
      reject(
        reason instanceof Error
          ? reason
          : new Error('reply wait aborted', { cause: reason }),
      );
    }

    socket.addEventListener('message', onMessage);
    socket.addEventListener('error', onError);
    socket.addEventListener('close', onClose);
    options.signal?.addEventListener('abort', onAbort, { once: true });
    if (options.signal?.aborted === true) {
      onAbort();
    } else if (socket.readyState >= WebSocket.CLOSING) {
      onClose();
    }
  });
}

const OPEN_TIMEOUT_MS = 5000;

export interface OpenClientOptions {
  readonly timeoutMs?: number;
}

export function openClient(
  url: string,
  { timeoutMs = OPEN_TIMEOUT_MS }: OpenClientOptions = {},
): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(url);
    const timer = setTimeout(() => {
      fail(new Error(`connection to ${url} timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    function cleanup(): void {
      clearTimeout(timer);
      socket.removeEventListener('open', onOpen);
      socket.removeEventListener('error', onError);
      socket.removeEventListener('close', onClose);
    }

    function fail(error: Error): void {
      cleanup();
      socket.close();
      reject(error);
    }

    function onOpen(): void {
      cleanup();
      resolve(socket);
    }

    function onError(): void {
      fail(new Error(`failed to connect to ${url}`));
    }

    function onClose(): void {
      fail(new Error(`connection to ${url} closed before open`));
    }

    socket.addEventListener('open', onOpen);
    socket.addEventListener('error', onError);
    socket.addEventListener('close', onClose);
  });
}

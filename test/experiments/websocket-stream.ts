import { createBrowserClient, isMqttError, MqttError } from 'mqtt/browser';
import { createTransportClient, type ByteInbound, type ByteTransport, type ClientFactory, type OpenContext } from 'mqtt/portable';
import { summarizeLatencies } from './latencies.js';

// The page side of test/bench/websocket-stream.ts. It has a transport over WebSocketStream and runs the same work over
// that transport and over the browser client.

type Chunk = Uint8Array<ArrayBuffer>;

/** The part of the WebSocketStream standard that the transport uses. TypeScript does not declare it. */
interface WebSocketStream {
  readonly opened: Promise<{
    readonly protocol: string;
    readonly readable: ReadableStream<unknown>;
    readonly writable: WritableStream<Chunk>;
  }>;
  readonly closed: Promise<unknown>;
  readonly close: () => void;
}
declare const WebSocketStream: new (
  url: string,
  options: Readonly<{ protocols: readonly string[]; signal: AbortSignal }>,
) => WebSocketStream;

export type Kind = 'WebSocket' | 'WebSocketStream';

export function streamTransport(url: string): ByteTransport {
  return {
    name: 'WebSocketStream',
    supportsSharedSubscriptions: false,
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The rule accepts only a deep read-only type for the AbortSignal, and the package does not export one.
    async open(inbound: Readonly<ByteInbound>, { signal, timeoutMs, maxPacketBytes = 1_048_576 }: Readonly<OpenContext>) {
      const timeout = AbortSignal.timeout(timeoutMs);
      const socket = new WebSocketStream(url, { protocols: ['mqtt'], signal: AbortSignal.any([signal, timeout]) });
      let settleClose = (): void => {};
      const closed = new Promise<void>((resolve) => {
        settleClose = resolve;
      });
      socket.closed.then(settleClose, settleClose);
      const { protocol, readable, writable } = await socket.opened.catch((error: unknown) => {
        signal.throwIfAborted();
        if (timeout.aborted) throw new MqttError('ERR_MQTT_TIMEOUT', 'MQTT WebSocketStream handshake timed out');
        throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream handshake failed', { cause: error });
      });
      if (protocol !== 'mqtt') {
        socket.close();
        throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream subprotocol was not negotiated');
      }
      const reader = readable.getReader();
      const writer = writable.getWriter();
      let bufferedBytes = 0;
      let isClosing = false;
      const receive = async (): Promise<void> => {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          if (!(value instanceof ArrayBuffer || value instanceof Uint8Array)) {
            inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream requires binary messages'));
            return;
          }
          // The browser client has the same default limit for one message.
          if (value.byteLength > 2 * maxPacketBytes) {
            inbound.fail(new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'WebSocketStream receive message limit exceeded'));
            return;
          }
          inbound.bytes(value instanceof ArrayBuffer ? new Uint8Array(value) : value);
        }
        inbound.end(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream closed'));
      };
      receive().catch((error: unknown) => {
        inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream failed', { cause: error }));
      });
      return {
        // The stream has no counterpart of WebSocket.bufferedAmount, so the transport counts the writes in progress.
        get bufferedBytes() {
          return bufferedBytes;
        },
        // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. A WritableStream takes a writable view and may keep it, so a read-only `chunk` would need a copy.
        async write(chunk: Chunk) {
          if (isClosing) throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocketStream closed');
          bufferedBytes += chunk.byteLength;
          try {
            await writer.write(chunk);
          } finally {
            bufferedBytes -= chunk.byteLength;
          }
        },
        async close(force: boolean) {
          isClosing = true;
          // The peer can leave the close handshake without an answer. writer.close() would wait for that answer.
          socket.close();
          if (force) {
            settleClose();
            return;
          }
          let deadline: ReturnType<typeof setTimeout> | undefined;
          await Promise.race([
            closed,
            new Promise<void>((resolve) => {
              deadline = setTimeout(resolve, timeoutMs);
            }),
          ]);
          clearTimeout(deadline);
        },
      };
    },
  };
}

type Observers = Readonly<{
  receive?: (payload: Readonly<{ byteLength: number }>) => void;
  abortAfterMs?: number;
  timeoutMs?: number;
  ended?: (how: string) => void;
}>;

const outcomeOf = (error: unknown): string => (isMqttError(error) ? error.code : error instanceof Error ? error.name : 'unknown');

function clientOf(kind: Kind, url: string, { receive, abortAfterMs, timeoutMs = 1000, ended }: Observers): ClientFactory {
  const onPayload = ({ payload }: Readonly<{ payload: Readonly<{ byteLength: number }> }>): void => receive?.(payload);
  const options = {
    clientId: 'stream-comparison-' + kind,
    timeoutMs,
    onMessage: onPayload,
    onQosOneMessage: onPayload,
    onSessionEnd: (event: Readonly<{ kind: string; error?: unknown }>): void =>
      ended?.(event.kind === 'error' ? outcomeOf(event.error) : event.kind),
    ...(abortAfterMs === undefined ? {} : { signal: AbortSignal.timeout(abortAfterMs) }),
  };
  return kind === 'WebSocket' ? createBrowserClient({ ...options, url }) : createTransportClient(streamTransport(url), options);
}

async function connectOutcome(kind: Kind, url: string, observers: Observers = {}): Promise<string> {
  try {
    const session = await clientOf(kind, url, observers).connect();
    await session.disconnect();
    return 'connected';
  } catch (error) {
    return outcomeOf(error);
  }
}

/** Whether a graceful disconnect settles although the server reads nothing. */
async function pausedOutcome(kind: Kind, url: string): Promise<string> {
  const timeoutMs = 200;
  const session = await clientOf(kind, url, { timeoutMs }).connect();
  const start = performance.now();
  const late = new Promise<string>((resolve) => {
    setTimeout(resolve, 5 * timeoutMs, 'still pending');
  });
  const settled = session.disconnect().then(() => (performance.now() - start < 2 * timeoutMs ? 'in time' : 'late'), outcomeOf);
  return Promise.race([settled, late]);
}

async function endOutcome(kind: Kind, url: string): Promise<string> {
  return new Promise((resolve, reject) => {
    clientOf(kind, url, { ended: resolve }).connect().catch(reject);
  });
}

/** What each scripted server behavior ends in. */
export async function protocolCases(kind: Kind, server: string): Promise<Record<string, string>> {
  return {
    'CONNACK in five messages': await connectOutcome(kind, server + '/split'),
    'no mqtt subprotocol': await connectOutcome(kind, server + '/plain'),
    'refused upgrade': await connectOutcome(kind, server + '/refuse'),
    'handshake without an answer': await connectOutcome(kind, server + '/silent', { timeoutMs: 200 }),
    'abort during the handshake': await connectOutcome(kind, server + '/silent', { abortAfterMs: 100 }),
    'text message': await endOutcome(kind, server + '/text'),
    'connection dropped': await endOutcome(kind, server + '/drop'),
    'close by the server': await endOutcome(kind, server + '/close'),
    'message above the limit': await endOutcome(kind, server + '/large'),
    'disconnect from a paused server': await pausedOutcome(kind, server + '/pause'),
  };
}

/** Echoes through a broker: one at a time for the latency, then 32 at a time for the rate. */
export async function measureEcho(kind: Kind, url: string, qos: 0 | 1, count: number) {
  let arrived = (): void => {};
  const session = await clientOf(kind, url, {
    receive: () => {
      arrived();
    },
  }).connect();
  // One topic for both, so the packets have the same length.
  const topic = 'bench/stream/echo';
  await session.subscribe(topic, { qos });
  const payload = new Uint8Array(64);
  const burst = async (size: number): Promise<void> => {
    let left = size;
    const echoed = new Promise<void>((resolve) => {
      arrived = () => {
        if (--left === 0) resolve();
      };
    });
    await Promise.all([echoed, ...Array.from({ length: size }, async () => session.publish(topic, payload, { qos }))]);
  };
  for (let index = 0; index < 1000; index++) await burst(1);
  const samples: number[] = [];
  for (let index = 0; index < count / 4; index++) {
    const start = performance.now();
    await burst(1);
    samples.push(performance.now() - start);
  }
  for (let index = 0; index < 100; index++) await burst(32);
  const start = performance.now();
  for (let index = 0; index < count; index += 32) await burst(32);
  const perSecond = (Math.ceil(count / 32) * 32 * 1000) / (performance.now() - start);
  await session.disconnect();
  return { kind, qos, perSecond: Math.round(perSecond), echoMs: summarizeLatencies(samples) };
}

/**
 * Open a connection and take no message from it. A `WebSocket` has no listener then, and a stream has no reader. With
 * `isBusy` the page also blocks its thread, as a page with much work does.
 */
export async function stall(kind: Kind, url: string, milliseconds: number, isBusy: boolean): Promise<void> {
  const pause = async (): Promise<void> => {
    if (isBusy) for (const end = performance.now() + milliseconds; performance.now() < end;);
    else
      await new Promise<void>((resolve) => {
        setTimeout(resolve, milliseconds);
      });
  };
  if (kind === 'WebSocket') {
    const socket = new WebSocket(url, 'mqtt');
    await new Promise((resolve) => {
      socket.onopen = resolve;
    });
    await pause();
    socket.close();
    return;
  }
  const socket = new WebSocketStream(url, { protocols: ['mqtt'], signal: AbortSignal.timeout(milliseconds) });
  await socket.opened;
  await pause();
  socket.closed.catch(() => {});
  socket.close();
}

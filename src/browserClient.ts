import type { DeliveryOptions } from './deliveryBinding.js';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { DiagnosticObserver } from './diagnostics.js';
import type { NativeWriteLimits } from './nativeWriteBudget.js';
import { portablePlatform, publicationFrames } from './portablePlatform.js';
import type { PublicationLimits } from './publicationAdmission.js';
import type { ClientFactory, ClientSession, MessageHandler, ReceivedMessage, SessionEndObserver } from './session.js';
import type { SubscriptionLimits } from './subscriptionExchanges.js';
import { createByteClient, type ByteClientOptions, type SessionOptions } from './transportCore.js';
import { openMqttWebSocket } from './websocket.js';
import { resolveWebSocketMessageLimit } from './websocketLimits.js';
import { joinWrites } from './joinedWrites.js';
import { MqttError } from './mqttError.js';
import type { WillOptions } from './will.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

/** A received PUBLISH in the browser, at any QoS, with a Uint8Array payload. */
export type BrowserMessage = ReceivedMessage;

/** The session of a browser client. Its subscription handlers receive a `Uint8Array`. */
export type BrowserSession = ClientSession;

/** The broker, the login, the limits and the handlers of a client that `createBrowserClient` creates. */
export interface BrowserClientOptions
  extends PublicationLimits, SubscriptionLimits, NativeWriteLimits, SessionOptions, DeliveryOptions {
  /** A `ws:` or `wss:` URL of the broker. */
  url: string | URL;
  /** The Client Identifier. With an empty string the broker assigns one. */
  clientId: string;
  /** The CONNECT User Name. */
  username?: string;
  /** The CONNECT password, at most 65,535 bytes. A string is sent as its UTF-8 bytes. MQTT 5 allows it without a username. */
  password?: string | Uint8Array;
  /** Ends the connection, or the attempt to open it, when it aborts. */
  signal?: AbortSignal;
  /**
   * The CONNECT Keep Alive in seconds, an integer from 0 to 65,535. 0 disables automatic PINGREQ unless the broker
   * sends a positive Server Keep Alive in CONNACK. Defaults to 60.
   */
  keepAlive?: number;
  /**
   * How many QoS 1 and QoS 2 publications the broker may send before the client acknowledged them, an integer from 1 to
   * 65,535. The client sends it as the CONNECT Receive Maximum. By default handlers run one at a time in arrival order.
   * Waiting and running messages stay in memory. They can take `receiveMaximum` times `maxPacketBytes`, which is
   * 16 MiB with the defaults of both. Defaults to 16.
   */
  receiveMaximum?: number;
  /**
   * How long a connection attempt may take in milliseconds, an integer from 1 to 2,147,483,647. It covers opening the
   * transport, with DNS, TLS and the WebSocket handshake, and the wait for CONNACK. Defaults to 30,000.
   */
  connectTimeoutMs?: number;
  /**
   * How long one operation of an open session may take in milliseconds, an integer from 1 to 2,147,483,647. The limit
   * covers a write and the wait for the broker's answer. It does not cover a message handler. Defaults to 3,000.
   */
  timeoutMs?: number;
  /**
   * How long a handler may take for one QoS 1 or QoS 2 message in milliseconds, an integer from 1 to 2,147,483,647. A
   * handler that takes longer ends the session with `ERR_MQTT_TIMEOUT`, and the broker can deliver the message again.
   * Without a value a handler has no limit. The wait for a handler slot does not count.
   */
  handlerTimeoutMs?: number;
  /**
   * The largest incoming MQTT packet in bytes, an integer from 2 to 268,435,460. A larger packet ends the connection.
   * When you set it, the client also sends it as the CONNECT Maximum Packet Size. The broker then discards a larger
   * publication for this client and reports nothing. Defaults to 1 MiB, which the client does not send.
   */
  maxPacketBytes?: number;
  /** The largest incoming WebSocket message in bytes. Defaults to twice `maxPacketBytes`. */
  maxWebSocketMessageBytes?: number;
  /** Maximum automatic outbound Topic Aliases per connection, from 0 to 65,535. Defaults to 0 (disabled). */
  outboundTopicAliasMaximum?: number;
  /** Maximum inbound Topic Alias per connection, from 0 to 65,535. Defaults to 0 (disabled). */
  inboundTopicAliasMaximum?: number;
  /**
   * A message that the broker publishes after the connection ended without a normal DISCONNECT. The broker does not publish
   * it when a new connection resumes the session before `delayInterval` has passed.
   */
  will?: WillOptions;
  /** Receives packet and connection events for logs. */
  onDiagnostic?: DiagnosticObserver;
  /** Called once when the session ended. */
  onSessionEnd?: SessionEndObserver;
  /**
   * Receives each message that no subscription handler takes, at every QoS. A QoS 1 or QoS 2 subscription needs it
   * unless it has its own handler. The client acknowledges these messages after the handlers fulfill.
   * By default the client calls the handler for one such message at a time. It does not wait for the handler at QoS 0.
   * A handler that throws or rejects ends the session at every QoS.
   *
   * Without any handler for a message, the client refuses it at QoS 1 with reason code 0x83 in PUBACK, accepts and drops
   * it at QoS 2, and drops it at QoS 0. `onDiagnostic` reports all three. The session goes on, and the broker does not
   * send the message again.
   */
  onMessage?: MessageHandler;
}

const browserOptions: Readonly<Record<Exclude<keyof BrowserClientOptions, keyof ByteClientOptions>, 0>> = {
  url: 0,
  maxWebSocketMessageBytes: 0,
};

/**
 * Create a client for one connection over the WebSocket of the browser. It connects when you call `connect()`. Use
 * `createReconnectingClient` to connect again after a failure.
 *
 * @example
 * ```ts
 * const session = await createBrowserClient({ url: 'wss://broker.example/mqtt', clientId: crypto.randomUUID() }).connect();
 * ```
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The only type the rule accepts here is `ReadonlyDeep<BrowserClientOptions>`, and `ReadonlyDeep` is not exported. A consumer who reads the declaration of `createBrowserClient`, or types a variable for its options, would meet a type they cannot import and would have to copy its definition.
export function createBrowserClient(options: BrowserClientOptions): ClientFactory {
  return createByteClient(
    {
      name: 'WebSocket',
      supportsSharedSubscriptions: false,
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openBrowserSocket(options, inbound, context);
      },
    },
    options,
    { ...portablePlatform, publicationFrames },
    browserOptions,
  );
}

/** The frames of one burst usually lie next to each other in memory. One view then covers them without a copy. */
function joinFrames(chunks: readonly ReadonlyBytes[], size: number): Uint8Array<ArrayBuffer> {
  const [first] = chunks;
  if (first === undefined) return new Uint8Array();
  const { buffer, byteOffset } = first;
  if (buffer instanceof ArrayBuffer) {
    let end = byteOffset;
    for (const chunk of chunks) {
      if (chunk.byteOffset !== end || chunk.buffer !== buffer) break;
      end += chunk.length;
    }
    if (end - byteOffset === size) return new Uint8Array(buffer, byteOffset, size);
  }
  const joined = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    joined.set(chunk, offset);
    offset += chunk.length;
  }
  return joined;
}

/** Open a native WebSocket with the `mqtt` subprotocol and adapt it to the byte transport contract. */
async function openBrowserSocket(
  options: ReadonlyDeep<BrowserClientOptions>,
  inbound: ByteInbound,
  context: ReadonlyDeep<OpenContext>,
): Promise<ByteWriter> {
  const { timeoutMs } = context;
  const maxWebSocketMessageBytes = resolveWebSocketMessageLimit(context.maxPacketBytes, options.maxWebSocketMessageBytes);
  const socket = await openMqttWebSocket(options.url, context.signal);
  let closeSeen = () => {};
  const closed = new Promise<void>((resolve) => {
    closeSeen = resolve;
  });
  let buffered: number | undefined;
  const writes = joinWrites(
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types, typescript/require-await -- Removing it would cost performance. `WebSocket.send` takes a writable view over an `ArrayBuffer` and rejects `ReadonlyBytes` (TS2345), so a read-only `bytes` would need a copy for every packet, and `WriterBytesAreWritable` in test/types/mutable-contracts.ts pins the writable type. The method is async without an await so that a closed socket rejects through the returned promise. Returning a promise from it costs about 49 bytes and 40 ns more for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
    async (bytes: Uint8Array<ArrayBuffer>) => {
      buffered = undefined;
      // send() on a closing socket drops the data without an error.
      if (socket.readyState !== WebSocket.OPEN) throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed');
      socket.send(bytes);
    },
    joinFrames,
    // Let the broker start on eight chunks while the page publishes the rest of a burst that expects replies.
    8,
    true,
  );
  const message = (event: Readonly<{ data: unknown }>) => {
    if (!(event.data instanceof ArrayBuffer)) {
      inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket requires binary messages'));
      return;
    }
    if (event.data.byteLength > maxWebSocketMessageBytes) {
      inbound.fail(new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'WebSocket receive message limit exceeded'));
      return;
    }
    writes.onInbound();
    inbound.bytes(new Uint8Array(event.data));
  };
  const errored = () => {
    inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket failed'));
  };
  // Stop listening once the socket closes or the core closes it, so a late event reaches nothing.
  const detach = () => {
    socket.removeEventListener('message', message);
    socket.removeEventListener('error', errored);
  };
  socket.addEventListener('message', message);
  socket.addEventListener('error', errored);
  const nativeClosed = () => {
    socket.removeEventListener('close', nativeClosed);
    detach();
    try {
      inbound.end(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed'));
    } finally {
      closeSeen();
    }
  };
  socket.addEventListener('close', nativeClosed);

  return {
    get bufferedBytes() {
      const waiting = writes.waitingBytes();
      if (waiting === 0) return (buffered = socket.bufferedAmount);
      return (buffered ??= socket.bufferedAmount) + waiting;
    },
    write: writes.write,
    async close(force) {
      writes.flush();
      detach();
      if (socket.readyState < WebSocket.CLOSING) socket.close();
      if (socket.readyState === WebSocket.CLOSED) return;
      if (force) {
        socket.removeEventListener('close', nativeClosed);
        // A graceful close may still be waiting for the close event, which this listener no longer delivers.
        closeSeen();
        return;
      }
      // A browser cannot cut a WebSocket off. If the peer does not finish the close in time, stop waiting.
      let deadline: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          closed,
          new Promise<void>((resolve) => {
            deadline = setTimeout(resolve, timeoutMs);
          }),
        ]);
      } finally {
        clearTimeout(deadline);
        socket.removeEventListener('close', nativeClosed);
      }
    },
  };
}

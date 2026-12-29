import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { DiagnosticObserver } from './diagnostics.js';
import type { NativeWriteLimits } from './nativeWriteBudget.js';
import { portablePlatform } from './portablePlatform.js';
import type { PublicationLimits } from './publicationAdmission.js';
import type { ClientFactory, ClientSession, MessageHandler, ReceivedMessage, SessionEndObserver } from './session.js';
import type { SubscriptionLimits } from './subscriptionExchanges.js';
import { createByteClient, type SessionOptions } from './transportCore.js';
import { openMqttWebSocket } from './websocket.js';
import { resolveWebSocketMessageLimit } from './websocketLimits.js';
import { joinWrites } from './websocketWrites.js';
import { MqttError } from './mqttError.js';
import type { WillOptions } from './will.js';
import type { ReadonlyDeep } from './util/bytes.js';

/** A received PUBLISH in the browser, at any QoS, with a Uint8Array payload. */
export type BrowserMessage = ReceivedMessage;

export type BrowserSession = ClientSession;

export interface BrowserClientOptions extends PublicationLimits, SubscriptionLimits, NativeWriteLimits, SessionOptions {
  url: string | URL;
  clientId: string;
  username?: string;
  /** The CONNECT password, at most 65,535 bytes. A string is sent as its UTF-8 bytes. MQTT 5 allows it without a username. */
  password?: string | Uint8Array;
  signal?: AbortSignal;
  /**
   * The CONNECT Keep Alive in seconds, an integer from 0 to 65,535. 0 disables automatic PINGREQ unless the broker
   * sends a positive Server Keep Alive in CONNACK. Defaults to 60.
   */
  keepAlive?: number;
  /**
   * How many QoS 1 and QoS 2 publications the broker may send before the client acknowledged them, an integer from 1 to
   * 65,535. The client sends it as the CONNECT Receive Maximum. Handlers run one at a time in arrival order, and the
   * publications behind the running one wait in memory. They can take `receiveMaximum` times `maxPacketBytes`, which is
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
   * Without a value a handler has no limit. Messages at QoS 1 and QoS 2 wait for the handler before them.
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
  will?: WillOptions;
  onDiagnostic?: DiagnosticObserver;
  onSessionEnd?: SessionEndObserver;
  /**
   * Receives each message that no subscription handler takes, at every QoS. A subscription at QoS 1 or QoS 2 needs it. At
   * those levels the client acknowledges the message after the handler returned or its promise fulfilled, and it calls the
   * handler for one message at a time. It does not wait for the handler at QoS 0. A handler that throws or rejects ends
   * the session at every QoS.
   *
   * Without the handler, the client refuses a QoS 1 message with reason code 0x83 in PUBACK, and it accepts and drops a
   * QoS 2 message. `onDiagnostic` reports both, the session goes on, and the broker does not send the message again. A
   * QoS 0 message is dropped too.
   */
  onMessage?: MessageHandler;
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The only type the rule accepts here is `ReadonlyDeep<BrowserClientOptions>`, and `ReadonlyDeep` is not exported. A consumer who reads the declaration of `createBrowserClient`, or types a variable for its options, would meet a type they cannot import and would have to copy its definition.
export function createBrowserClient(options: BrowserClientOptions): ClientFactory {
  return createByteClient(
    {
      name: 'WebSocket',
      supportsSharedSubscriptions: false,
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The opener hands `inbound` to `openBrowserSocket`, which calls `end` and `fail` on it to end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openBrowserSocket(options, inbound, context);
      },
    },
    options,
    portablePlatform,
  );
}

/** Open a native WebSocket with the `mqtt` subprotocol and adapt it to the byte transport contract. */
async function openBrowserSocket(
  options: ReadonlyDeep<BrowserClientOptions>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function calls `end` and `fail` on `inbound`, which end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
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
  const message = (event: Readonly<{ data: unknown }>) => {
    if (!(event.data instanceof ArrayBuffer)) {
      inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket requires binary messages'));
      return;
    }
    if (event.data.byteLength > maxWebSocketMessageBytes) {
      inbound.fail(new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'WebSocket receive message limit exceeded'));
      return;
    }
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

  const writes = joinWrites(
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types, typescript/require-await -- Removing it would cost performance. `WebSocket.send` takes a writable view over an `ArrayBuffer` and rejects `ReadonlyBytes` (TS2345), so a read-only `bytes` would need a copy for every packet, and `WriterBytesAreWritable` in test/types/mutable-contracts.ts pins the writable type. The method is async without an await so that a closed socket rejects through the returned promise. Returning a promise from it costs about 49 bytes and 40 ns more for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
    async (bytes: Uint8Array<ArrayBuffer>) => {
      // send() on a closing socket drops the data without an error.
      if (socket.readyState !== WebSocket.OPEN) throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed');
      socket.send(bytes);
    },
    (chunks, size) => {
      const joined = new Uint8Array(size);
      let offset = 0;
      for (const chunk of chunks) {
        joined.set(chunk, offset);
        offset += chunk.length;
      }
      return joined;
    },
  );

  return {
    get bufferedBytes() {
      return socket.bufferedAmount + writes.waitingBytes();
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

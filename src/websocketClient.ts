import type { Agent } from 'node:http';
import type { ConnectionOptions } from 'node:tls';
import WebSocket from 'ws';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform } from './nodePlatform.js';
import { createByteClient, type ByteClientOptions } from './transportCore.js';
import { resolveWebSocketMessageLimit } from './websocketLimits.js';
import { MqttError } from './mqttError.js';
import type { ClientOptions, RawData } from 'ws';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

/** The TLS options of a `wss:` connection. ALPN is missing, because the WebSocket handshake speaks HTTP/1.1. */
type WebSocketTlsOptions = Pick<
  ConnectionOptions,
  | 'ca'
  | 'cert'
  | 'key'
  | 'pfx'
  | 'passphrase'
  | 'crl'
  | 'minVersion'
  | 'maxVersion'
  | 'ciphers'
  | 'sigalgs'
  | 'ecdhCurve'
  | 'secureContext'
>;

export interface WebSocketClientOptions extends ByteClientOptions<Buffer>, WebSocketTlsOptions {
  url: string | URL;
  agent?: Agent;
  headers?: Record<string, string>;
  maxWebSocketMessageBytes?: number;
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `WebSocketClientOptions` holds the caller's `agent` and its `ca`, `cert` and `key` buffers. `ReadonlyDeep<WebSocketClientOptions>` turns the agent into a read-only structure and the buffers into `ReadonlyBytes`, which the `ws` constructor in `openSocket` rejects (TS2322), so the adapter would have to copy each of them before it connects.
export function createWebSocketClient(options: Readonly<WebSocketClientOptions>): ClientFactory<Buffer> {
  return createByteClient(
    {
      name: 'WebSocket',
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The opener hands `inbound` to `openSocket`, which calls `end` and `fail` on it to end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openSocket(options, inbound, context);
      },
    },
    options,
    nodePlatform,
  );
}

type Options = Readonly<WebSocketClientOptions>;

/** Client frames are masked and compression is disabled, so a frame adds 6, 8 or 14 bytes. */
function frameOverhead(length: number): number {
  if (length < 126) return 6;
  return length < 65_536 ? 8 : 14;
}

/** Open a `ws` WebSocket with the `mqtt` subprotocol and adapt it to the byte transport contract. */
async function openSocket(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `WebSocketClientOptions` holds the caller's `agent` and its `ca`, `cert` and `key` buffers. `ReadonlyDeep<WebSocketClientOptions>` turns the agent into a read-only structure and the buffers into `ReadonlyBytes`, which the `ws` constructor in `openSocket` rejects (TS2322), so the adapter would have to copy each of them before it connects.
  options: Options,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function calls `end` and `fail` on `inbound`, which end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
  inbound: ByteInbound,
  context: ReadonlyDeep<OpenContext>,
): Promise<ByteWriter> {
  const { agent, ca, cert, key, pfx, passphrase, crl, headers } = options;
  const { minVersion, maxVersion, ciphers, sigalgs, ecdhCurve, secureContext } = options;
  const { timeoutMs } = context;
  const maxWebSocketMessageBytes = resolveWebSocketMessageLimit(context.maxPacketBytes, options.maxWebSocketMessageBytes);
  const { url } = options;
  context.signal.throwIfAborted();
  // The types of ws do not list `secureContext`, but it passes every option on to `tls.connect`.
  const settings: ClientOptions & Pick<ConnectionOptions, 'secureContext'> = {
    agent,
    ca,
    cert,
    key,
    pfx,
    passphrase,
    crl,
    minVersion,
    maxVersion,
    ciphers,
    sigalgs,
    ecdhCurve,
    secureContext,
    rejectUnauthorized: true,
    headers,
    handshakeTimeout: timeoutMs,
    perMessageDeflate: false,
    maxPayload: maxWebSocketMessageBytes,
  };
  const socket = new WebSocket(url, 'mqtt', settings);
  socket.binaryType = 'nodebuffer';
  const closed = new Promise<void>((resolve) => {
    socket.once('close', () => {
      try {
        inbound.end(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed'));
      } finally {
        resolve();
      }
    });
  });
  socket.on('error', (error: Readonly<Error>) => {
    // ws/lib/receiver.js raises the error with this code for a message over maxPayload.
    const tooLong = 'code' in error && error.code === 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH';
    inbound.fail(
      tooLong ? new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'WebSocket receive message limit exceeded', { cause: error }) : error,
    );
  });
  socket.on('message', (data: ReadonlyDeep<RawData>, binary) => {
    if (!binary || !Buffer.isBuffer(data)) {
      inbound.fail(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket requires binary messages'));
      return;
    }
    inbound.bytes(data);
  });

  let drained: (() => void) | undefined;
  const writer: ByteWriter = {
    onDrain(wake) {
      drained = wake;
      // Automatic WebSocket replies can leave the queue without a callback on one of our sends.
      const check = setInterval(wake, 100);
      return () => {
        clearInterval(check);
        drained = undefined;
      };
    },
    get bufferedBytes() {
      return socket.bufferedAmount;
    },
    frameOverhead,
    async write(bytes: ReadonlyBytes) {
      if (socket.readyState !== WebSocket.OPEN) throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed');
      return new Promise((resolve, reject) => {
        socket.send(bytes, (error?: Readonly<Error> | null) => {
          if (error) reject(error);
          else {
            resolve();
            drained?.();
          }
        });
      });
    },
    async close(force) {
      if (socket.readyState === WebSocket.CLOSED) return;
      if (force) socket.terminate();
      else socket.close();
      // A peer that does not answer the closing handshake is cut off after the operation timeout.
      const deadline = setTimeout(() => {
        socket.terminate();
      }, timeoutMs);
      try {
        await closed;
      } finally {
        clearTimeout(deadline);
      }
    },
  };

  const cancel = () => {
    socket.terminate();
  };
  context.signal.addEventListener('abort', cancel, { once: true });
  try {
    await new Promise<void>((resolve, reject) => {
      const opened = () => {
        socket.off('close', failed);
        resolve();
      };
      const failed = () => {
        socket.off('open', opened);
        reject(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed before opening'));
      };
      socket.once('open', opened);
      socket.once('close', failed);
    });
  } finally {
    context.signal.removeEventListener('abort', cancel);
  }
  // ws refuses a handshake response without the requested subprotocol, so an open socket speaks mqtt.
  return writer;
}

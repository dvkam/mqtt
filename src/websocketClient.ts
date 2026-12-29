import type { Agent } from 'node:http';
import { TLSSocket } from 'node:tls';
import type { TcpTlsOptions } from './tcpClient.js';
import WebSocket from 'ws';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform } from './nodePlatform.js';
import { createByteClient, type ByteClientOptions } from './transportCore.js';
import { resolveWebSocketMessageLimit } from './websocketLimits.js';
import { joinWrites } from './websocketWrites.js';
import { MqttError } from './mqttError.js';
import type { ClientOptions, RawData } from 'ws';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

const tlsKeys = [
  'ca',
  'cert',
  'key',
  'pfx',
  'passphrase',
  'crl',
  'minVersion',
  'maxVersion',
  'ciphers',
  'sigalgs',
  'ecdhCurve',
  'secureContext',
  'servername',
  'ALPNProtocols',
] as const satisfies readonly (keyof TcpTlsOptions)[];

// Also reject options passed through a variable, where TypeScript skips excess property checks.
type NoTopLevelTls = { [K in keyof TcpTlsOptions]?: never };

export interface WebSocketClientOptions extends ByteClientOptions<Buffer>, NoTopLevelTls {
  /** TLS settings for a `wss:` URL. */
  tls?: TcpTlsOptions;
  /** A `ws:` or `wss:` URL. */
  url: string | URL;
  /** The Node HTTP agent of the handshake, for example for a proxy. */
  agent?: Agent;
  /** Extra HTTP headers of the handshake. */
  headers?: Record<string, string>;
  /** The largest incoming WebSocket message in bytes. Defaults to twice `maxPacketBytes`. */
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
  for (const key of tlsKeys) {
    if (key in options) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Move WebSocket option ' + key + ' into tls');
  }
  const { agent, headers, tls, url } = options;
  if (tls !== undefined) {
    const { protocol } = new URL(url);
    if (protocol !== 'wss:' && protocol !== 'https:')
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'WebSocket tls requires a secure URL');
  }
  const { timeoutMs } = context;
  const maxWebSocketMessageBytes = resolveWebSocketMessageLimit(context.maxPacketBytes, options.maxWebSocketMessageBytes);
  context.signal.throwIfAborted();
  // ws forwards extra options to Node, so pass only the TLS settings we support.
  const settings: ClientOptions & TcpTlsOptions = {
    agent,
    ca: tls?.ca,
    cert: tls?.cert,
    key: tls?.key,
    pfx: tls?.pfx,
    passphrase: tls?.passphrase,
    crl: tls?.crl,
    minVersion: tls?.minVersion,
    maxVersion: tls?.maxVersion,
    ciphers: tls?.ciphers,
    sigalgs: tls?.sigalgs,
    ecdhCurve: tls?.ecdhCurve,
    secureContext: tls?.secureContext,
    servername: tls?.servername,
    ALPNProtocols: tls?.ALPNProtocols,
    rejectUnauthorized: true,
    headers,
    perMessageDeflate: false,
    maxPayload: maxWebSocketMessageBytes,
  };
  if (settings.ALPNProtocols !== undefined) {
    // ws normally queues the HTTP/1.1 upgrade before the server selects a protocol.
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The ws finishRequest callback must end or destroy the request (test/tls-options.test.ts checks both outcomes). A read-only parameter would hide those writes, and without the callback callers would need a custom agent to check ALPN before the upgrade.
    settings.finishRequest = (request) => {
      request.once('socket', (stream: unknown) => {
        const upgrade = () => {
          if (stream instanceof TLSSocket && stream.alpnProtocol === 'http/1.1') request.end();
          else request.destroy(new MqttError('ERR_MQTT_TRANSPORT', 'WebSocket ALPN requires HTTP/1.1'));
        };
        if (stream instanceof TLSSocket && stream.alpnProtocol === null) stream.once('secureConnect', upgrade);
        else upgrade();
      });
    };
  }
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
  const writes = joinWrites<ReadonlyBytes>(
    async (bytes) => {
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
    (chunks, size) => Buffer.concat(chunks, size),
  );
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
      const waiting = writes.waitingBytes();
      return socket.bufferedAmount + (waiting === 0 ? 0 : waiting + frameOverhead(waiting));
    },
    frameOverhead,
    write: writes.write,
    async close(force) {
      if (socket.readyState === WebSocket.CLOSED) return;
      writes.flush();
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
  // The caller's agent can abort the attempt before the listener exists.
  if (context.signal.aborted) cancel();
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

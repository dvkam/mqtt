import type { Agent } from 'node:http';
import { TLSSocket } from 'node:tls';
import type { TcpTlsOptions } from './tcpClient.js';
import WebSocket from 'ws';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform } from './nodePlatform.js';
import { createByteClient, type ByteClientOptions } from './transportCore.js';
import { resolveWebSocketMessageLimit } from './websocketLimits.js';
import { joinWrites } from './joinedWrites.js';
import { MqttError } from './mqttError.js';
import type { ClientOptions, PerMessageDeflateOptions, RawData } from 'ws';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

const defaultCompressionThreshold = 64;
const defaultCompressionWindowBits = 12;
const compressSend = { compress: true };
const plainSend = { compress: false };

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

/** RFC 7692 permessage-deflate settings for the Node WebSocket client. */
export interface WebSocketCompressionOptions {
  /** Minimum WebSocket message size in bytes to compress, a non-negative integer. Defaults to 64. */
  threshold?: number;
  /** Disable client sliding-window reuse across messages. Defaults to false. */
  clientNoContextTakeover?: boolean;
  /** Require the server to disable sliding-window reuse across messages. Defaults to false. */
  serverNoContextTakeover?: boolean;
  /** Maximum client LZ77 window size as a power of two, an integer from 8 to 15. Defaults to 12. */
  clientMaxWindowBits?: number;
  /** Maximum server LZ77 window size as a power of two, an integer from 8 to 15. Defaults to 12. */
  serverMaxWindowBits?: number;
  /** Maximum concurrent zlib operations shared by `ws`, a positive integer. Defaults to 10. */
  concurrencyLimit?: number;
}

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
  /** Enable RFC 7692 permessage-deflate compression for WebSocket messages. Defaults to false. */
  perMessageDeflate?: boolean | WebSocketCompressionOptions;
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `WebSocketClientOptions` holds the caller's `agent` and its `ca`, `cert` and `key` buffers. `ReadonlyDeep<WebSocketClientOptions>` turns the agent into a read-only structure and the buffers into `ReadonlyBytes`, which the `ws` constructor in `openSocket` rejects (TS2322), so the adapter would have to copy each of them before it connects.
export function createWebSocketClient(options: Readonly<WebSocketClientOptions>): ClientFactory<Buffer> {
  return createByteClient(
    {
      name: 'WebSocket',
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openSocket(options, inbound, context);
      },
    },
    options,
    nodePlatform,
  );
}

type Options = Readonly<WebSocketClientOptions>;

const compressionKeys: ReadonlySet<string> = new Set<keyof WebSocketCompressionOptions>([
  'threshold',
  'clientNoContextTakeover',
  'serverNoContextTakeover',
  'clientMaxWindowBits',
  'serverMaxWindowBits',
  'concurrencyLimit',
]);

interface ResolvedCompression {
  readonly threshold: number;
  readonly wsOptions: PerMessageDeflateOptions;
}

function checkOptionalBoolean(value: unknown, name: string): boolean | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'boolean')
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', `WebSocket perMessageDeflate.${name} must be a boolean`);
  return value;
}

function checkWindowBits(value: unknown, name: string): number {
  if (value === undefined) return defaultCompressionWindowBits;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 8 || value > 15)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', `WebSocket perMessageDeflate.${name} must be an integer from 8 to 15`);
  return value;
}

function resolveWebSocketCompression(value: unknown): ResolvedCompression | undefined {
  if (value === undefined || value === false) return undefined;
  if (value === true) {
    return {
      threshold: defaultCompressionThreshold,
      wsOptions: {
        threshold: defaultCompressionThreshold,
        clientMaxWindowBits: defaultCompressionWindowBits,
        serverMaxWindowBits: defaultCompressionWindowBits,
      },
    };
  }
  if (
    typeof value !== 'object' ||
    value === null ||
    Array.isArray(value) ||
    ArrayBuffer.isView(value) ||
    value instanceof Date ||
    value instanceof RegExp
  ) {
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'WebSocket perMessageDeflate must be a boolean or an options object');
  }
  for (const key of Object.keys(value)) {
    if (!compressionKeys.has(key))
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported WebSocket perMessageDeflate option ' + key);
  }
  const thresholdValue: unknown = 'threshold' in value ? value.threshold : undefined;
  const threshold = thresholdValue === undefined ? defaultCompressionThreshold : thresholdValue;
  if (typeof threshold !== 'number' || !Number.isSafeInteger(threshold) || threshold < 0) {
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'WebSocket perMessageDeflate.threshold must be a non-negative safe integer');
  }
  const clientNoContextTakeover = checkOptionalBoolean(
    'clientNoContextTakeover' in value ? value.clientNoContextTakeover : undefined,
    'clientNoContextTakeover',
  );
  const serverNoContextTakeover = checkOptionalBoolean(
    'serverNoContextTakeover' in value ? value.serverNoContextTakeover : undefined,
    'serverNoContextTakeover',
  );
  const clientMaxWindowBits = checkWindowBits(
    'clientMaxWindowBits' in value ? value.clientMaxWindowBits : undefined,
    'clientMaxWindowBits',
  );
  const serverMaxWindowBits = checkWindowBits(
    'serverMaxWindowBits' in value ? value.serverMaxWindowBits : undefined,
    'serverMaxWindowBits',
  );
  const concurrencyValue: unknown = 'concurrencyLimit' in value ? value.concurrencyLimit : undefined;
  if (
    concurrencyValue !== undefined &&
    (typeof concurrencyValue !== 'number' || !Number.isSafeInteger(concurrencyValue) || concurrencyValue < 1)
  ) {
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      'WebSocket perMessageDeflate.concurrencyLimit must be a positive safe integer',
    );
  }
  const wsOptions: PerMessageDeflateOptions = {
    threshold,
    clientMaxWindowBits,
    serverMaxWindowBits,
  };
  if (clientNoContextTakeover === true) wsOptions.clientNoContextTakeover = true;
  if (serverNoContextTakeover === true) wsOptions.serverNoContextTakeover = true;
  if (concurrencyValue !== undefined) wsOptions.concurrencyLimit = concurrencyValue;
  return { threshold, wsOptions };
}

/** Client frames are masked, so a frame header adds 6, 8 or 14 bytes. */
function frameOverhead(length: number): number {
  if (length < 126) return 6;
  return length < 65_536 ? 8 : 14;
}

/** Open a `ws` WebSocket with the `mqtt` subprotocol and adapt it to the byte transport contract. */
async function openSocket(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `WebSocketClientOptions` holds the caller's `agent` and its `ca`, `cert` and `key` buffers. `ReadonlyDeep<WebSocketClientOptions>` turns the agent into a read-only structure and the buffers into `ReadonlyBytes`, which the `ws` constructor in `openSocket` rejects (TS2322), so the adapter would have to copy each of them before it connects.
  options: Options,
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
  const compression = resolveWebSocketCompression(options.perMessageDeflate);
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
    perMessageDeflate: compression === undefined ? false : compression.wsOptions,
    maxPayload: maxWebSocketMessageBytes,
  };
  if (settings.ALPNProtocols !== undefined) {
    // ws normally queues the HTTP/1.1 upgrade before the server selects a protocol.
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

  let compressThreshold: number | undefined;
  let drained: (() => void) | undefined;
  const writes = joinWrites<ReadonlyBytes>(
    async (bytes) => {
      if (socket.readyState !== WebSocket.OPEN) throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket closed');
      return new Promise((resolve, reject) => {
        const onSent = (error?: Readonly<Error> | null) => {
          if (error) reject(error);
          else {
            resolve();
            drained?.();
          }
        };
        if (compressThreshold === undefined) socket.send(bytes, onSent);
        else socket.send(bytes, bytes.length >= compressThreshold ? compressSend : plainSend, onSent);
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
  if (compression !== undefined && socket.extensions.includes('permessage-deflate')) {
    compressThreshold = compression.threshold;
  }
  // ws refuses a handshake response without the requested subprotocol, so an open socket speaks mqtt.
  return writer;
}

import { createConnection, isIP } from 'node:net';
import tls, { type ConnectionOptions } from 'node:tls';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform } from './nodePlatform.js';
import { createByteClient, flushNativeWrites, type ByteClientOptions, type ByteWriterWithFlush } from './transportCore.js';
import { MqttError } from './mqttError.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

export type TcpTlsOptions = Pick<
  ConnectionOptions,
  'ALPNProtocols' | 'ca' | 'cert' | 'key' | 'maxVersion' | 'minVersion' | 'servername'
>;

export interface TcpClientOptions extends ByteClientOptions<Buffer> {
  host: string;
  port?: number;
  tls?: TcpTlsOptions;
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpClientOptions.tls` holds the caller's `ca`, `cert` and `key` as `Buffer` values. `ReadonlyDeep<TcpClientOptions>` turns them into `ReadonlyBytes`, which `tls.connect` in `openTcpSocket` rejects (TS2769), so the adapter would have to copy each TLS buffer before the handshake.
export function createTcpClient(options: Readonly<TcpClientOptions>): ClientFactory {
  return createByteClient(
    {
      name: 'TCP',
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The opener hands `inbound` to `openTcpSocket`, which calls `end` and `fail` on it to end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openTcpSocket(options, inbound, context);
      },
    },
    options,
    nodePlatform,
  );
}

/** Open a TCP or TLS socket and adapt it to the byte transport contract. */
async function openTcpSocket(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpClientOptions.tls` holds the caller's `ca`, `cert` and `key` as `Buffer` values. `ReadonlyDeep<TcpClientOptions>` turns them into `ReadonlyBytes`, which `tls.connect` in `openTcpSocket` rejects (TS2769), so the adapter would have to copy each TLS buffer before the handshake.
  options: Readonly<TcpClientOptions>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function calls `end` and `fail` on `inbound`, which end the session's input. The rule accepts only a read-only type, and that would be false for this parameter.
  inbound: ByteInbound,
  context: ReadonlyDeep<OpenContext>,
): Promise<ByteWriter> {
  const tlsOptions = options.tls;
  const connectionLabel = tlsOptions === undefined ? 'TCP' : 'TLS';
  const connectionEvent = tlsOptions === undefined ? 'connect' : 'secureConnect';
  const tlsSocket = tlsOptions === undefined ? undefined : tls.connect(nativeTlsOptions(options.host, options.port, tlsOptions));
  const socket = tlsSocket ?? createConnection({ host: options.host, port: options.port ?? 1883 });
  // Node has validated the list by now. The copy keeps the offer as it was sent, whatever the caller changes later.
  const alpnOffer = alpnWireFormat(tlsOptions?.ALPNProtocols);
  socket.setNoDelay(true);
  socket.on('error', (error: Readonly<Error>) => {
    inbound.fail(error);
  });
  const closed = new Promise<void>((resolve) => {
    socket.once('close', () => {
      try {
        inbound.end(new MqttError('ERR_MQTT_TRANSPORT', connectionLabel + ' socket closed'));
      } finally {
        resolve();
      }
    });
  });
  socket.once('end', () => {
    inbound.end(new MqttError('ERR_MQTT_TRANSPORT', connectionLabel + ' socket closed'));
  });
  socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
    inbound.bytes(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  });

  let writeBatch: 'idle' | 'first' | 'corked' = 'idle';
  const flushPending = () => {
    if (writeBatch !== 'corked') return;
    writeBatch = 'first';
    socket.uncork();
  };
  const writer: ByteWriterWithFlush = {
    ...(tlsOptions === undefined ? { [flushNativeWrites]: flushPending } : {}),
    get bufferedBytes() {
      return socket.writableLength;
    },
    async write(bytes: ReadonlyBytes) {
      // Node's TLS writer already coalesces these writes before they reach the socket.
      if (tlsOptions === undefined && writeBatch === 'idle') {
        writeBatch = 'first';
        // Keep the first packet on the immediate write path. Buffer only a synchronous burst's tail.
        queueMicrotask(() => {
          flushPending();
          writeBatch = 'idle';
        });
      } else if (writeBatch === 'first') {
        writeBatch = 'corked';
        socket.cork();
      }
      return new Promise((resolve, reject) => {
        socket.write(bytes, (error?: Readonly<Error> | null) => {
          if (error) reject(error);
          else resolve();
        });
      });
    },
    async close(force) {
      if (!socket.destroyed) {
        if (force) socket.destroy();
        else socket.destroySoon();
      }
      await closed;
    },
  };

  const cancel = () => {
    const reason: unknown = context.signal.reason;
    socket.destroy(reason instanceof Error ? reason : undefined);
  };
  context.signal.addEventListener('abort', cancel, { once: true });
  const timer = setTimeout(() => {
    socket.destroy(new MqttError('ERR_MQTT_TIMEOUT', connectionLabel + ' connection timed out'));
  }, context.timeoutMs);
  return new Promise<ByteWriter>((resolve, reject) => {
    const settle = () => {
      clearTimeout(timer);
      context.signal.removeEventListener('abort', cancel);
    };
    const connected = () => {
      if (tlsSocket !== undefined && alpnOffer.length > 0 && !offersProtocol(alpnOffer, tlsSocket.alpnProtocol)) {
        // The close event that follows settles the attempt, and the error stays its cause.
        socket.destroy(new MqttError('ERR_MQTT_TRANSPORT', 'TLS server negotiated no offered ALPN protocol'));
        return;
      }
      socket.off('close', failed);
      settle();
      resolve(writer);
    };
    const failed = () => {
      socket.off(connectionEvent, connected);
      settle();
      reject(new MqttError('ERR_MQTT_TRANSPORT', connectionLabel + ' socket closed before connecting'));
    };
    socket.once(connectionEvent, connected);
    socket.once('close', failed);
  });
}

/**
 * The native options of a TLS attempt. Only the fields that `TcpTlsOptions` names are forwarded, so a JavaScript caller
 * cannot turn off certificate or hostname verification through an extra field. A new field is set only when the caller
 * supplied it, which leaves Node's defaults in place otherwise.
 */
function nativeTlsOptions(
  host: string,
  port: number | undefined,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpTlsOptions` holds the caller's `ca`, `cert`, `key` and `ALPNProtocols` as native `Buffer` and `ArrayBufferView` values. `ReadonlyDeep<TcpTlsOptions>` turns them into read-only views, which the `Buffer` fields of `ConnectionOptions` reject (TS2322), so the adapter would have to copy each TLS buffer before the handshake.
  tlsOptions: Readonly<TcpTlsOptions>,
): ConnectionOptions {
  const connection: ConnectionOptions = {
    ca: tlsOptions.ca,
    cert: tlsOptions.cert,
    key: tlsOptions.key,
    rejectUnauthorized: true,
    host,
    port: port ?? 8883,
    servername: tlsOptions.servername ?? (isIP(host) === 0 ? host : undefined),
  };
  if (tlsOptions.ALPNProtocols !== undefined) connection.ALPNProtocols = tlsOptions.ALPNProtocols;
  if (tlsOptions.minVersion !== undefined) connection.minVersion = tlsOptions.minVersion;
  if (tlsOptions.maxVersion !== undefined) connection.maxVersion = tlsOptions.maxVersion;
  return connection;
}

/**
 * The ALPN protocols that the client offers, in the wire format of RFC 7301: each name follows its one-byte length. A
 * list of strings is encoded as UTF-8, as Node encodes it. An empty result means that the client offers no protocol.
 */
function alpnWireFormat(protocols: ReadonlyDeep<TcpTlsOptions['ALPNProtocols']>): Uint8Array {
  if (protocols === undefined) return new Uint8Array();
  if (ArrayBuffer.isView(protocols)) return new Uint8Array(protocols.buffer, protocols.byteOffset, protocols.byteLength).slice();
  return Buffer.concat(
    protocols.map((protocol) => {
      const name = Buffer.from(protocol);
      return Buffer.concat([Buffer.of(name.length), name]);
    }),
  );
}

/** Whether the negotiated ALPN protocol is one of the offered names. Node reports the name as Latin-1 text. */
function offersProtocol(offer: ReadonlyBytes, negotiated: string | false | null): boolean {
  if (typeof negotiated !== 'string') return false;
  const name = Buffer.from(negotiated, 'latin1');
  for (let start = 0; start < offer.length;) {
    const length = offer[start] ?? 0;
    const end = start + 1 + length;
    if (length === name.length && name.equals(offer.subarray(start + 1, end))) return true;
    start = end;
  }
  return false;
}

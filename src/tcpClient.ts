import { createConnection, isIP } from 'node:net';
import tls, { type ConnectionOptions } from 'node:tls';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform } from './nodePlatform.js';
import { createByteClient, flushNativeWrites, type ByteClientOptions, type ByteWriterWithFlush } from './transportCore.js';
import { MqttError } from './mqttError.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

export interface TcpTlsOptions extends Pick<ConnectionOptions, 'ca' | 'cert' | 'key' | 'servername' | 'minVersion' | 'maxVersion'> {
  /**
   * The ALPN protocols to offer, as protocol names, as protocol name bytes or as one `Uint8Array` in ALPN wire format.
   * When the list is not empty, the connection fails before MQTT CONNECT unless the server selects one of them.
   */
  ALPNProtocols?: ConnectionOptions['ALPNProtocols'] | readonly string[] | readonly Uint8Array[];
}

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
  const alpn = tlsOptions === undefined ? undefined : alpnOffer(tlsOptions.ALPNProtocols);
  const connectionLabel = tlsOptions === undefined ? 'TCP' : 'TLS';
  const connectionEvent = tlsOptions === undefined ? 'connect' : 'secureConnect';
  const tlsSocket =
    tlsOptions === undefined
      ? undefined
      : tls.connect({
          ca: tlsOptions.ca,
          cert: tlsOptions.cert,
          key: tlsOptions.key,
          ...(alpn === undefined ? {} : { ALPNProtocols: alpn.protocols }),
          ...(tlsOptions.minVersion === undefined ? {} : { minVersion: tlsOptions.minVersion }),
          ...(tlsOptions.maxVersion === undefined ? {} : { maxVersion: tlsOptions.maxVersion }),
          rejectUnauthorized: true,
          host: options.host,
          port: options.port ?? 8883,
          servername: tlsOptions.servername ?? (isIP(options.host) === 0 ? options.host : undefined),
        });
  const socket = tlsSocket ?? createConnection({ host: options.host, port: options.port ?? 1883 });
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
      const selected = tlsSocket?.alpnProtocol;
      if (alpn !== undefined && (typeof selected !== 'string' || !alpn.names.has(selected))) {
        socket.destroy(new MqttError('ERR_MQTT_TRANSPORT', 'TLS server did not select an offered ALPN protocol'));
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

interface AlpnOffer {
  protocols: string[] | Uint8Array;
  /** The offered names in the Latin-1 form in which Node reports the selected protocol. */
  names: ReadonlySet<string>;
}

/** The caller's ALPN protocols, or undefined when there are none to offer. */
function alpnOffer(protocols: unknown): AlpnOffer | undefined {
  if (protocols === undefined) return undefined;
  if (protocols instanceof Uint8Array) return protocols.byteLength === 0 ? undefined : { protocols, names: wireNames(protocols) };
  if (Array.isArray(protocols)) {
    if (protocols.length === 0) return undefined;
    if (protocols.every((protocol: unknown) => typeof protocol === 'string')) {
      return { protocols, names: new Set(protocols.map((protocol) => Buffer.from(protocol).toString('latin1'))) };
    }
    // Node accepts only names as array entries, so byte entries are joined into the wire format here.
    if (protocols.every(isAlpnNameBytes)) {
      const parts: Uint8Array[] = [];
      for (const protocol of protocols) parts.push(Buffer.of(protocol.byteLength), protocol);
      const wire = Buffer.concat(parts);
      return { protocols: wire, names: wireNames(wire) };
    }
  }
  throw new MqttError(
    'ERR_MQTT_INVALID_ARGUMENT',
    'TLS ALPNProtocols must be a Uint8Array in ALPN wire format or an array of protocol names or of 1 to 255 bytes each',
  );
}

function isAlpnNameBytes(protocol: unknown): protocol is Uint8Array {
  return protocol instanceof Uint8Array && protocol.byteLength > 0 && protocol.byteLength < 256;
}

function wireNames(protocols: ReadonlyBytes): ReadonlySet<string> {
  const wire = Buffer.from(protocols.buffer, protocols.byteOffset, protocols.byteLength);
  const names = new Set<string>();
  for (let start = 0; start < wire.length;) {
    const end = start + 1 + (wire[start] ?? 0);
    names.add(wire.toString('latin1', start + 1, end));
    start = end;
  }
  return names;
}

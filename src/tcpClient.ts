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
  'ca' | 'cert' | 'key' | 'servername' | 'ALPNProtocols' | 'minVersion' | 'maxVersion'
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
  const alpn = tlsOptions === undefined ? undefined : captureAlpnProtocols(tlsOptions.ALPNProtocols);
  const tlsSocket =
    tlsOptions === undefined
      ? undefined
      : tls.connect({
          ca: tlsOptions.ca,
          cert: tlsOptions.cert,
          key: tlsOptions.key,
          ALPNProtocols: alpn?.wire,
          minVersion: tlsOptions.minVersion,
          maxVersion: tlsOptions.maxVersion,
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
      const negotiated: unknown = tlsSocket?.alpnProtocol;
      if (alpn !== undefined && !(typeof negotiated === 'string' && alpn.names.has(negotiated))) {
        // The close that follows rejects the opening with this error, before any MQTT byte is written.
        socket.destroy(new MqttError('ERR_MQTT_TRANSPORT', 'TLS handshake negotiated none of the offered ALPN protocols'));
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

interface AlpnProtocols {
  /** The offered protocols in the `[length][name]...` format that `tls.connect` sends. */
  readonly wire: Buffer;
  /** Each offered protocol name, decoded one byte per character as Node reports `alpnProtocol`. */
  readonly names: ReadonlySet<string>;
}

/**
 * Copies the caller's ALPN protocols, so the handshake offers exactly the protocols that the check after it accepts.
 * Node ignores some invalid values without an error, so a JavaScript caller's value is checked here. An empty list
 * offers no protocol and returns undefined.
 */
function captureAlpnProtocols(value: unknown): AlpnProtocols | undefined {
  if (value === undefined) return undefined;
  const offered: Buffer[] = [];
  if (Array.isArray(value)) {
    const items: readonly unknown[] = value;
    for (const item of items) {
      const name =
        typeof item === 'string'
          ? Buffer.from(item)
          : ArrayBuffer.isView(item)
            ? Buffer.from(new Uint8Array(item.buffer, item.byteOffset, item.byteLength))
            : undefined;
      if (name === undefined || name.length === 0 || name.length > 255) throw invalidAlpn();
      offered.push(Buffer.of(name.length), name);
    }
  } else if (ArrayBuffer.isView(value)) {
    const wire = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    for (let offset = 0; offset < wire.length;) {
      const length = wire[offset] ?? 0;
      if (length === 0 || offset + 1 + length > wire.length) throw invalidAlpn();
      offered.push(Buffer.from(wire.subarray(offset, offset + 1 + length)));
      offset += 1 + length;
    }
  } else {
    throw invalidAlpn();
  }
  if (offered.length === 0) return undefined;
  const wire = Buffer.concat(offered);
  const names = new Set<string>();
  for (let offset = 0; offset < wire.length; offset += 1 + (wire[offset] ?? 0)) {
    names.add(wire.toString('latin1', offset + 1, offset + 1 + (wire[offset] ?? 0)));
  }
  return { wire, names };
}

function invalidAlpn(): MqttError {
  return new MqttError(
    'ERR_MQTT_INVALID_ARGUMENT',
    'TLS ALPNProtocols must be a list of protocol names of 1 to 255 bytes, or a buffer of length-prefixed names',
  );
}

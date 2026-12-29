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
  | 'ca'
  | 'cert'
  | 'key'
  | 'pfx'
  | 'passphrase'
  | 'crl'
  | 'servername'
  | 'ALPNProtocols'
  | 'minVersion'
  | 'maxVersion'
  | 'ciphers'
  | 'sigalgs'
  | 'ecdhCurve'
  | 'secureContext'
>;

export interface TcpClientOptions extends ByteClientOptions<Buffer> {
  /** The broker's host name or address. */
  host: string;
  /** Defaults to 1883 or 8883 with `tls`. */
  port?: number;
  /** Connects over TLS, also with an empty object. */
  tls?: TcpTlsOptions;
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpClientOptions.tls` holds the caller's `ca`, `cert` and `key` as `Buffer` values. `ReadonlyDeep<TcpClientOptions>` turns them into `ReadonlyBytes`, which `tls.connect` in `openTcpSocket` rejects (TS2769), so the adapter would have to copy each TLS buffer before the handshake.
export function createTcpClient(options: Readonly<TcpClientOptions>): ClientFactory<Buffer> {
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
  // The caller can reuse and change the options while the handshake runs, so this list is read once.
  const alpnProtocols = tlsOptions?.ALPNProtocols;
  const connectionLabel = tlsOptions === undefined ? 'TCP' : 'TLS';
  const connectionEvent = tlsOptions === undefined ? 'connect' : 'secureConnect';
  const socket =
    tlsOptions === undefined
      ? createConnection({ host: options.host, port: options.port ?? 1883 })
      : tls.connect({
          ca: tlsOptions.ca,
          cert: tlsOptions.cert,
          key: tlsOptions.key,
          pfx: tlsOptions.pfx,
          passphrase: tlsOptions.passphrase,
          crl: tlsOptions.crl,
          ALPNProtocols: alpnProtocols,
          minVersion: tlsOptions.minVersion,
          maxVersion: tlsOptions.maxVersion,
          ciphers: tlsOptions.ciphers,
          sigalgs: tlsOptions.sigalgs,
          ecdhCurve: tlsOptions.ecdhCurve,
          secureContext: tlsOptions.secureContext,
          rejectUnauthorized: true,
          host: options.host,
          port: options.port ?? 8883,
          servername: tlsOptions.servername ?? (isIP(options.host) === 0 ? options.host : undefined),
        });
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
  let drained: (() => void) | undefined;
  const writer: ByteWriterWithFlush = {
    ...(tlsOptions === undefined ? { [flushNativeWrites]: flushPending } : {}),
    onDrain(wake) {
      drained = wake;
      socket.on('drain', wake);
      return () => {
        socket.off('drain', wake);
        drained = undefined;
      };
    },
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
          else {
            resolve();
            drained?.();
          }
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
  // Reading the caller's options can abort the attempt before the listener exists.
  if (context.signal.aborted) cancel();
  return new Promise<ByteWriter>((resolve, reject) => {
    const settle = () => {
      context.signal.removeEventListener('abort', cancel);
    };
    const connected = () => {
      // Node reports false when the server ignored the ALPN offer. Such a server may speak another protocol on this port.
      if (alpnProtocols !== undefined && 'alpnProtocol' in socket && socket.alpnProtocol === false) {
        const refusal = new MqttError('ERR_MQTT_TRANSPORT', 'TLS server selected none of the ALPN protocols');
        // `destroy` reports its error in a later turn, and a cancellation before that would replace it.
        inbound.fail(refusal);
        socket.destroy(refusal);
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

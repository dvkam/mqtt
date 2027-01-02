import { createConnection, isIP } from 'node:net';
import tls, { type ConnectionOptions } from 'node:tls';
import type { ByteInbound, ByteWriter, OpenContext } from './byteTransport.js';
import type { ClientFactory } from './session.js';
import { nodePlatform, publicationFrames } from './nodePlatform.js';
import { createByteClient, flushNativeWrites, type ByteClientOptions, type ByteWriterWithFlush } from './transportCore.js';
import { checkTlsNames } from './tlsNames.js';
import { joinWrites } from './joinedWrites.js';
import { MqttError } from './mqttError.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

/** An idle connection keeps this much. It holds a burst of small messages. */
const smallReadBytes = 4096;
/** The most that Node reads at a time. */
const largeReadBytes = 65_536;

/**
 * The TLS settings that the client passes to Node. `rejectUnauthorized` is not one of them, because the client always
 * checks the certificate of the broker.
 */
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

/** The address of the broker and its TLS settings, with the options that every client has. */
export interface TcpClientOptions extends ByteClientOptions<Buffer> {
  /** The broker's host name or address. */
  host: string;
  /** Defaults to 1883 or 8883 with `tls`. */
  port?: number;
  /** Connects over TLS, also with an empty object. */
  tls?: TcpTlsOptions;
}

const tcpNames: Readonly<Record<Exclude<keyof TcpClientOptions, keyof ByteClientOptions>, 0>> = {
  host: 0,
  port: 0,
  tls: 0,
};

/**
 * Create a client for one connection over TCP, or over TLS with the `tls` option. It connects when you call `connect()`.
 * Use `createReconnectingClient` to connect again after a failure.
 *
 * @example
 * ```ts
 * const session = await createTcpClient({ host: 'localhost', clientId: 'sensor-7' }).connect();
 * await session.publish('sensors/7', '21.5', { qos: 1 });
 * await session.disconnect();
 * ```
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpClientOptions.tls` holds the caller's `ca`, `cert` and `key` as `Buffer` values. `ReadonlyDeep<TcpClientOptions>` turns them into `ReadonlyBytes`, which `tls.connect` in `openTcpSocket` rejects (TS2769), so the adapter would have to copy each TLS buffer before the handshake.
export function createTcpClient(options: Readonly<TcpClientOptions>): ClientFactory<Buffer> {
  return createByteClient(
    {
      name: 'TCP',
      async open(inbound: ByteInbound, context: ReadonlyDeep<OpenContext>) {
        return openTcpSocket(options, inbound, context);
      },
    },
    options,
    { ...nodePlatform, publicationFrames },
    tcpNames,
  );
}

/** The frames of one burst usually lie next to each other in memory. One view then covers them without a copy. */
function joinFrames(frames: readonly ReadonlyBytes[], size: number): ReadonlyBytes {
  const [first] = frames;
  if (first === undefined) return new Uint8Array();
  const { buffer, byteOffset } = first;
  let end = byteOffset;
  for (const frame of frames) {
    if (frame.byteOffset !== end || frame.buffer !== buffer) return Buffer.concat(frames, size);
    end += frame.length;
  }
  return new Uint8Array(buffer, byteOffset, size);
}

/** Open a TCP or TLS socket and adapt it to the byte transport contract. */
async function openTcpSocket(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `TcpClientOptions.tls` holds the caller's `ca`, `cert` and `key` as `Buffer` values. `ReadonlyDeep<TcpClientOptions>` turns them into `ReadonlyBytes`, which `tls.connect` in `openTcpSocket` rejects (TS2769), so the adapter would have to copy each TLS buffer before the handshake.
  options: Readonly<TcpClientOptions>,
  inbound: ByteInbound,
  context: ReadonlyDeep<OpenContext>,
): Promise<ByteWriter> {
  const tlsOptions = options.tls;
  checkTlsNames(tlsOptions);
  // The caller can reuse and change the options while the handshake runs, so this list is read once.
  const alpnProtocols = tlsOptions?.ALPNProtocols;
  const connectionLabel = tlsOptions === undefined ? 'TCP' : 'TLS';
  const connectionEvent = tlsOptions === undefined ? 'connect' : 'secureConnect';
  // Node would allocate a buffer and call a stream listener for each read. The core copies what it keeps, so the next read
  // can use the same buffer. A read that fills the small one suggests that more bytes wait.
  let readBuffer = new Uint8Array(smallReadBytes);
  const reading = {
    onread: {
      buffer: () => readBuffer,
      callback(length: number, buffer: ReadonlyBytes) {
        if (length === smallReadBytes && readBuffer.length === smallReadBytes) readBuffer = new Uint8Array(largeReadBytes);
        inbound.bytes(buffer.subarray(0, length));
        return true;
      },
    },
  };
  const socket =
    tlsOptions === undefined
      ? createConnection({ ...reading, host: options.host, port: options.port ?? 1883 })
      : tls.connect({
          ...reading,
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

  let drained: (() => void) | undefined;
  const writes = joinWrites<ReadonlyBytes>(
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and two more microtasks for every write. docs/measurements.md#one-read-buffer-and-one-promise-for-each-write records the cost.
    (bytes) =>
      new Promise((resolve, reject) => {
        socket.write(bytes, (error?: Readonly<Error> | null) => {
          if (error) reject(error);
          else {
            resolve();
            drained?.();
          }
        });
      }),
    joinFrames,
  );
  const writer: ByteWriterWithFlush = {
    [flushNativeWrites]: writes.flush,
    onDrain(wake) {
      drained = wake;
      socket.on('drain', wake);
      return () => {
        socket.off('drain', wake);
        drained = undefined;
      };
    },
    get bufferedBytes() {
      return socket.writableLength + writes.waitingBytes();
    },
    write: writes.write,
    async close(force) {
      if (!socket.destroyed) {
        // A PUBACK can be among the packets that wait for the end of the turn, and the broker would repeat its message.
        writes.flush();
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

// Compiles the useDuplex adapter from docs/recipes/using-custom-transports.md against the built declarations and checks the
// public transport contract. The recipe shows the same code without the lint suppressions.
import type { Duplex } from 'node:stream';
import {
  createTransportClient,
  type ByteInbound,
  type ByteTransport,
  type ByteWriter,
  type ClientFactory,
  type OpenContext,
  type ReadonlyBytes,
} from '../../dist/index.js';
import {
  createTransportClient as createPortableTransportClient,
  type ReadonlyBytes as PortableReadonlyBytes,
} from '../../dist/portableClient.js';
import type { PacketDecoder, ReadonlyBytes as CodecReadonlyBytes } from '../../dist/codec.js';

type RequireTrue<Value extends true> = Value;
type Same<Left, Right> =
  (<Value>(_value: Value) => Value extends Left ? 1 : 2) extends <Value>(_value: Value) => Value extends Right ? 1 : 2
    ? true
    : false;

declare function openMyTunnel(): Promise<Duplex>;

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This code calls `destroy`, `end` and `write` on `stream`, which is how it answers or ends the connection it scripts. The rule accepts only a read-only type, and that would be false for this parameter.
function useDuplex(stream: Duplex): ByteTransport {
  return {
    name: 'Duplex',
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture calls `end` and `fail` on `inbound`, which ends the session's input, as the transport it scripts would. The rule accepts only a read-only type, and that would be false for this parameter.
    async open(inbound: ByteInbound, { timeoutMs }: Readonly<Pick<OpenContext, 'timeoutMs'>>) {
      stream.on('data', inbound.bytes).on('end', inbound.end).on('error', inbound.fail);
      const closed = new Promise<void>((resolve) => {
        stream.once('close', () => {
          inbound.end();
          resolve();
        });
      });
      return Promise.resolve({
        get bufferedBytes() {
          return stream.writableLength;
        },
        async write(bytes: ReadonlyBytes) {
          return new Promise<void>((resolve, reject) => {
            stream.write(bytes, (error: Readonly<Error | null | undefined>) => {
              if (error) reject(error);
              else resolve();
            });
          });
        },
        async close(force) {
          const timer = setTimeout(() => {
            stream.destroy();
          }, timeoutMs);
          try {
            if (force) stream.destroy();
            else stream.end();
            await closed;
          } finally {
            clearTimeout(timer);
          }
        },
      });
    },
  };
}

export async function publishOverTunnel(): Promise<void> {
  const socket: Duplex = await openMyTunnel();
  const session = await createTransportClient(useDuplex(socket), { clientId: 'sensor-7' }).connect();
  try {
    await session.publish('sensor/reading', '24.1');
  } finally {
    await session.disconnect();
  }
}

type OpenParameters = Parameters<ByteTransport['open']>;
// ByteInbound.bytes names its parameter type, and both entry points that export ByteInbound export that name.
export type InboundTakesReadonlyBytes = RequireTrue<Same<Parameters<ByteInbound['bytes']>[0], ReadonlyBytes>>;
export type PortableExportsTheSameType = RequireTrue<Same<ReadonlyBytes, PortableReadonlyBytes>>;
// PacketDecoder.push takes the same type, and mqtt/codec exports its name.
export type CodecExportsTheSameType = RequireTrue<Same<ReadonlyBytes, CodecReadonlyBytes>>;
export type DecoderTakesReadonlyBytes = RequireTrue<Same<Parameters<PacketDecoder['push']>[0], ReadonlyBytes>>;
export type OpenReceivesInbound = RequireTrue<Same<OpenParameters[0], ByteInbound>>;
export type OpenReceivesContext = RequireTrue<Same<OpenParameters[1], OpenContext>>;
export type OpenReturnsWriter = RequireTrue<Same<ReturnType<ByteTransport['open']>, Promise<ByteWriter>>>;
// `this: void` lets an adapter pass inbound.bytes, inbound.end and inbound.fail as listeners without binding them.
export type InboundMethodsNeedNoReceiver = RequireTrue<
  Same<
    [ThisParameterType<ByteInbound['bytes']>, ThisParameterType<ByteInbound['end']>, ThisParameterType<ByteInbound['fail']>],
    [void, void, void]
  >
>;
export type BothEntriesReturnAFactory = RequireTrue<
  Same<ReturnType<typeof createTransportClient>, ClientFactory<Buffer>> extends true
    ? Same<ReturnType<typeof createPortableTransportClient>, ClientFactory>
    : false
>;

const writer = { bufferedBytes: 0, write: async () => Promise.resolve(), close: async () => Promise.resolve() };

// @ts-expect-error A transport needs a name for the core's own error messages.
export const missingName: ByteTransport = {
  open: async () => Promise.resolve(writer),
};

export const missingWrite: ByteTransport = {
  name: 'no write',
  // @ts-expect-error The writer must implement write.
  open: async () => Promise.resolve({ bufferedBytes: 0, close: async () => Promise.resolve() }),
};

export const textWriter: ByteTransport = {
  name: 'text',
  open: async () =>
    // @ts-expect-error write receives bytes, not text.
    Promise.resolve({
      ...writer,
      write: async (chunk: string) => {
        await Promise.resolve(chunk);
      },
    }),
};

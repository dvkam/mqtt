import type { ByteWriter, createReconnectingClient } from '../../dist/index.js';
import type { PacketTransport } from '../../dist/portable.js';
import { createBrowserClient } from '../../dist/browser.js';

type Same<Left, Right> =
  (<Value>(_value: Value) => Value extends Left ? 1 : 2) extends <Value>(_value: Value) => Value extends Right ? 1 : 2
    ? true
    : false;
type RequireTrue<Value extends true> = Value;
type Create = Parameters<typeof createReconnectingClient<{ clientId: string }>>[0];
export type AttemptClientIdIsWritable = RequireTrue<Same<Pick<Parameters<Create>[0], 'clientId'>, { clientId: string }>>;

type PacketListener = Parameters<PacketTransport['listen']>[0];
type PacketCloseListener = Parameters<PacketTransport['listen']>[1];
type Publish = Extract<Parameters<PacketListener>[0], { cmd: 'publish' }>;
export type PacketTopicIsWritable = RequireTrue<Same<Pick<Publish, 'topic'>, { topic: string }>>;
export type PacketErrorMessageIsWritable = RequireTrue<
  Same<Pick<Parameters<PacketCloseListener>[0], 'message'>, { message: string }>
>;

// The core hands the writer its encoded bytes by identity, so an adapter can pass them to a native API that keeps them.
export type WriterBytesAreWritable = RequireTrue<Same<Parameters<ByteWriter['write']>[0], Uint8Array<ArrayBuffer>>>;

export const packetTransport: PacketTransport = {
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture writes `the payload of `packet`` on purpose, to check that the published types keep it writable for a consumer. A read-only parameter type would be false and would remove that check.
  async send(packet) {
    const admitted = await Promise.resolve(packet);
    if (admitted.cmd === 'publish') admitted.payload = new Uint8Array();
  },
  listen(_receive, onClose) {
    const error = new Error('transport failure');
    onClose(error);
    return () => {};
  },
  async close() {},
};

export const browserFactory = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'mutable-consumer',
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture writes `the topic and the payload of `message`` on purpose, to check that the published types keep it writable for a consumer. A read-only parameter type would be false and would remove that check.
  onMessage(message) {
    message.topic = 'consumer-normalized';
    message.payload = new Uint8Array();
  },
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture writes `the payload of `message`` on purpose, to check that the published types keep it writable for a consumer. A read-only parameter type would be false and would remove that check.
  onQosTwoMessage(message) {
    message.payload = new Uint8Array();
    message.messageId = 0;
  },
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture writes `the topic and the payload of `message`` on purpose, to check that the published types keep it writable for a consumer. A read-only parameter type would be false and would remove that check.
  onUnhandledMessage(message) {
    message.topic = 'consumer-normalized';
    message.payload = new Uint8Array();
  },
});

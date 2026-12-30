import {
  batch,
  parallel,
  type BatchHandler,
  type BatchOptions,
  type DeliveryOptions,
  type DeliveryPolicy,
} from 'durable-mqtt/delivery';
import type { WirePacket } from 'durable-mqtt/codec';
import { createBrowserClient, createReconnectingClient, createSessionState } from 'durable-mqtt/browser';
import type { BrowserClientOptions, BrowserSession, ClientFactory, ClientSession } from 'durable-mqtt/browser';

const policy: DeliveryPolicy = parallel(4);
const delivery: DeliveryOptions = { delivery: policy };
// @ts-expect-error The order comes from parallel, never a bare number.
export const invalid: DeliveryOptions = { delivery: 4 };
const limits: BatchOptions = { maxItems: 100, maxWaitMs: 20 };
const store: BatchHandler = async (messages) => {
  const first: Uint8Array | undefined = messages[0]?.payload;
  await Promise.resolve(first);
};
export const batched = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'batches',
  delivery: policy,
  onMessage: batch(limits, store),
});
// @ts-expect-error A batch needs a size.
export const unlimited = batch({ maxWaitMs: 20 }, store);
const namedOptions: BrowserClientOptions = {
  url: 'wss://localhost/mqtt',
  clientId: 'named-browser-types',
  ...delivery,
  onMessage(message) {
    const bytes: Uint8Array = message.payload;
    const qualityOfService: 0 | 1 | 2 = message.qos;
    bytes[0] = qualityOfService;
  },
};
export const browserFactory: ClientFactory = createBrowserClient(namedOptions);
type RequireTrue<Value extends true> = Value;
export type BrowserSessionIsCommon = RequireTrue<BrowserSession extends ClientSession ? true : false>;

export async function checkBrowserTypes(signal: Readonly<AbortSignal>) {
  const client = await createBrowserClient({
    url: new URL('wss://localhost/mqtt'),
    clientId: 'browser-types',
    signal,
    onMessage(message) {
      const payload: Uint8Array = message.payload;
      payload.byteLength.toFixed();
    },
  }).connect();
  await client.subscribe('a');
  await client.publish('a', 'hello');
  await client.ping();
  await client.disconnect();
}

type RequireFalse<Value extends false> = Value;
type Password = NonNullable<BrowserClientOptions['password']>;
export type PasswordAcceptsText = RequireTrue<string extends Password ? true : false>;
export type PasswordAcceptsBytes = RequireTrue<Uint8Array extends Password ? true : false>;
export type PasswordRejectsNumbers = RequireFalse<number extends Password ? true : false>;
export type KeepAliveAcceptsNumber = RequireTrue<number extends NonNullable<BrowserClientOptions['keepAlive']> ? true : false>;
export type KeepAliveRejectsText = RequireFalse<string extends NonNullable<BrowserClientOptions['keepAlive']> ? true : false>;
export type ReceiveMaximumAcceptsNumber = RequireTrue<
  number extends NonNullable<BrowserClientOptions['receiveMaximum']> ? true : false
>;

export const textPassword = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'text-password',
  username: 'u',
  password: 'secret',
});
export const bytePassword = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'byte-password',
  password: Uint8Array.of(1, 2),
});

export async function publishBrowserBytes(session: Readonly<BrowserSession>): Promise<void> {
  await session.publish('bytes', Uint8Array.of(1, 2), {
    qos: 1,
    retain: true,
    payloadFormatIndicator: 0,
    messageExpiryInterval: 60,
    contentType: 'application/octet-stream',
    responseTopic: 'reply',
    correlationData: Uint8Array.of(9),
    userProperties: [['k', 'v']],
    signal: AbortSignal.timeout(1000),
  });
}

export const reconnectingBrowser = createReconnectingClient(
  createBrowserClient,
  { url: 'wss://localhost/mqtt', clientId: 'reconnecting' },
  { subscriptions: [{ topic: 'alerts' }] },
);

export const resumingBrowser = createReconnectingClient(
  createBrowserClient,
  { url: 'wss://localhost/mqtt', clientId: 'resuming', sessionExpiryInterval: 600 },
  { resume: true },
);
export const resumedBrowser = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'resumed',
  cleanStart: false,
  sessionExpiryInterval: 600,
  sessionState: createSessionState(),
});

export * from '../../packed/browser/consumer.js';

// @ts-expect-error A broker that supports QoS 2 leaves Maximum QoS out of CONNACK.
export const invalidMaximum: WirePacket = { cmd: 'connack', sessionPresent: false, reasonCode: 0, maximumQoS: 2 };

import { enhancedAuthentication } from 'durable-mqtt/auth';
import {
  compressPayload,
  createCompactPublisher,
  decompressPayload,
  packBatch,
  unpackBatch,
  unpackMessages,
  type CompactPublisher,
  type CompactPublisherOptions,
} from 'durable-mqtt/compact';
import { scram } from 'durable-mqtt/scram';

export async function checkCompactBrowser(session: Readonly<BrowserSession>): Promise<CompactPublisher> {
  const options: CompactPublisherOptions = { maxItems: 16, maxBytes: 4096, maxWaitMs: 10, compress: true };
  const publisher = createCompactPublisher(session, options);
  const qosZeroPromise: Promise<void> = publisher.publish('compact/qos0', 'hello');
  await qosZeroPromise;
  const ack = await publisher.publish('compact/qos1', Uint8Array.of(1, 2), { qos: 1, wait: true });
  ack.reasonCode.toFixed();
  const packed: Uint8Array = packBatch(['a', Uint8Array.of(1)]);
  const unpacked: Uint8Array[] = unpackBatch(packed);
  const compressed: Uint8Array = await compressPayload(packed);
  const restored: Uint8Array = await decompressPayload(compressed, { maxDecompressedBytes: 1024 });
  unpacked.push(restored);
  await session.subscribe('compact/#', {
    qos: 1,
    onMessage: unpackMessages((message) => {
      message.payload[0] = message.qos;
    }),
  });
  return publisher;
}

export const withScram = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'scram',
  authentication: scram({ username: 'user', password: 'pencil', hash: 'SHA-512' }),
});

export const withAuthentication = createBrowserClient({
  url: 'wss://localhost/mqtt',
  clientId: 'authenticated',
  authentication: enhancedAuthentication({
    method: 'example',
    start: () => ({
      async challenge(packet) {
        const bytes = packet.authenticationData;
        if (!bytes) throw new Error('Expected challenge data');
        const result = await crypto.subtle.digest('SHA-256', bytes);
        bytes[0] = 0;
        packet.authenticationMethod = 'local';
        return { authenticationData: new Uint8Array(result) };
      },
      verify(packet) {
        if (packet.authenticationData) packet.authenticationData[0] = 0;
        packet.reasonString = '';
      },
    }),
  }),
});

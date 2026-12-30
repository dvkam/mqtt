// Resolves the package as an application does that extends @react-native/typescript-config, which sets the module
// resolution and the condition of this project.
import {
  createReconnectingClient,
  createTransportClient,
  withJoinedWrites,
  type ByteClientOptions,
  type ByteTransport,
} from 'durable-mqtt';
import { createTransportClient as portable, withJoinedWrites as portableWriter } from 'durable-mqtt/portable';
import { createCompactPublisher, packBatch, unpackBatch, unpackMessages } from 'durable-mqtt/compact';

declare const transport: ByteTransport;
declare const options: ByteClientOptions;
export const client = createTransportClient(transport, options);
export const reconnecting = createReconnectingClient(() => createTransportClient(transport, options), { clientId: 'phone' });
export const compact = createCompactPublisher(reconnecting, { compress: false });
export const packed = unpackBatch(packBatch(['hello']));
export const unpack = unpackMessages(() => {});
export const same: typeof portable = createTransportClient;
export const sameWriter: typeof portableWriter = withJoinedWrites;
// @ts-expect-error The TCP client needs node:net, so the root entry does not contain it for this condition.
export type Tcp = typeof import('durable-mqtt').createTcpClient;
// @ts-expect-error The entry is closed for this condition.
export type Outbox = typeof import('durable-mqtt/outbox');
// @ts-expect-error The entry is closed for this condition.
export type SessionFile = typeof import('durable-mqtt/session-file');
// @ts-expect-error The entry is closed for this condition.
export type Ws = typeof import('durable-mqtt/ws');

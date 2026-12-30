// Resolves the package as an application does whose tsconfig.json has `workerd` in `customConditions`.
import { createReconnectingClient, createTcpClient, type TcpClientOptions } from 'durable-mqtt';
import { createBrowserClient } from 'durable-mqtt/browser';
import { createCompactPublisher, unpackMessages } from 'durable-mqtt/compact';

const options: TcpClientOptions = { host: 'broker.example', tls: {}, clientId: 'worker' };
export const tcp = createTcpClient(options);
export const plain = createTcpClient({ host: 'broker.example', clientId: 'plain' });
export const reconnecting = createReconnectingClient(createTcpClient, options);
export const compact = createCompactPublisher(reconnecting, { maxItems: 16 });
export const unpack = unpackMessages(() => {});
export const webSocket = createBrowserClient({ url: 'wss://broker.example/mqtt', clientId: 'socket' });
// @ts-expect-error Workers ignore a certificate authority of the application.
export const authority: TcpClientOptions = { ...options, tls: { ca: 'mine' } };
// @ts-expect-error The entry is closed for this condition.
export type Outbox = typeof import('durable-mqtt/outbox');
// @ts-expect-error The entry is closed for this condition.
export type SessionFile = typeof import('durable-mqtt/session-file');
// @ts-expect-error The entry is closed for this condition.
export type Ws = typeof import('durable-mqtt/ws');

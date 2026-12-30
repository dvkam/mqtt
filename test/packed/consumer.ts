import { batch, parallel } from 'durable-mqtt/delivery';
import {
  createTcpClient,
  createTransportClient,
  type ByteTransport,
  type ClientDiagnostic,
  type ConnectionInfo,
  type DiagnosticObserver,
  type DisconnectOptions,
  type NodeMessage,
  type ReconnectEvent,
  type SessionEnd,
  type SubscribeResult,
  type UnsubscribeResult,
  type WillOptions,
} from 'durable-mqtt';
import { createWebSocketClient } from 'durable-mqtt/ws';
export type { ClientFactory, ClientSession, NodeMessage, PublishOptions, TcpClientOptions } from 'durable-mqtt';
export type { WebSocketClientOptions } from 'durable-mqtt/ws';
export type {
  BrowserClientOptions,
  ClientFactory as BrowserFactory,
  ClientSession as BrowserClientSession,
} from 'durable-mqtt/browser';
import type { ProtocolInputCode, ProtocolInputError } from 'durable-mqtt/portable';

type RequireTrue<Value extends true> = Value;
type RequireFalse<Value extends false> = Value;
type IsAny<Value> = 0 extends 1 & Value ? true : false;
type EndNotice = Parameters<NonNullable<import('durable-mqtt').TcpClientOptions['onSessionEnd']>>[0];
type WebSocketEndNotice = Parameters<NonNullable<import('durable-mqtt/ws').WebSocketClientOptions['onSessionEnd']>>[0];
export type TcpEndNoticeIsSpecific = RequireFalse<IsAny<EndNotice>>;
export type WebSocketEndNoticeIsSpecific = RequireFalse<IsAny<WebSocketEndNotice>>;
export type TcpEndNoticeUsesNamedType = RequireTrue<EndNotice extends SessionEnd ? true : false>;
export type WebSocketEndNoticeUsesNamedType = RequireTrue<WebSocketEndNotice extends SessionEnd ? true : false>;
type Received = Parameters<NonNullable<import('durable-mqtt').TcpClientOptions['onMessage']>>[0];
export type PackedPayloadIsSpecific = RequireFalse<IsAny<Received['payload']>>;
export type PackedPayloadIsBuffer = RequireTrue<Received['payload'] extends Buffer ? true : false>;
// A transport passes a Buffer or any other Uint8Array to ByteInbound.bytes, whose parameter type the package exports by name.
export type PackedInboundTakesReadonlyBytes = RequireTrue<
  Parameters<Parameters<ByteTransport['open']>[0]['bytes']>[0] extends import('durable-mqtt').ReadonlyBytes ? true : false
>;
export type PackedReadonlyBytesAcceptsBuffer = RequireTrue<Buffer extends import('durable-mqtt').ReadonlyBytes ? true : false>;
export type PackedMessageCoversEveryQos = RequireTrue<0 | 1 | 2 extends Received['qos'] ? true : false>;
export type PackedMessageIsFlat = RequireFalse<'properties' extends keyof Received ? true : false>;
export type PackedMessageNamesItsProperties = RequireTrue<Received extends import('durable-mqtt').MessageProperties ? true : false>;
export type PackedUserPropertiesAreOrderedPairs = RequireTrue<
  NonNullable<Received['userProperties']> extends readonly import('durable-mqtt').UserProperty[] ? true : false
>;
type BrowserReceived = Parameters<NonNullable<import('durable-mqtt/browser').BrowserClientOptions['onMessage']>>[0];
export type BrowserPayloadIsSpecific = RequireFalse<IsAny<BrowserReceived['payload']>>;
export type BrowserPayloadIsBytes = RequireTrue<BrowserReceived['payload'] extends Uint8Array ? true : false>;
export type NodeCallbackUsesNamedMessage = RequireTrue<Received extends NodeMessage ? true : false>;
export type NamedNodeMessageMatchesCallback = RequireTrue<NodeMessage extends Received ? true : false>;
export type BrowserCallbackUsesNamedMessage = RequireTrue<
  BrowserReceived extends import('durable-mqtt/browser').BrowserMessage ? true : false
>;
type Acknowledged = Extract<Received | BrowserReceived, { qos: 1 | 2 }>;
export type AcknowledgedMessageHasIdentifier = RequireTrue<Acknowledged['messageId'] extends number ? true : false>;
export type AcknowledgedMessageCoversBothLevels = RequireTrue<1 | 2 extends Acknowledged['qos'] ? true : false>;
export type SubscribeGrantsUpToQosTwo = RequireTrue<0 | 1 | 2 extends SubscribeResult['grantedQos'] ? true : false>;
type Uncertain = NonNullable<Extract<SessionEnd, { kind: 'error' }>['uncertain']>[number];
export type UncertainNamesItsQos = RequireTrue<Uncertain['qos'] extends 1 | 2 ? true : false>;
export type UncertainCoversBothLevels = RequireTrue<1 | 2 extends Uncertain['qos'] ? true : false>;
export type ReconnectReportsEachAcknowledgment = RequireTrue<
  'puback' | 'pubrec' | 'pubcomp' extends ReconnectEvent['kind'] ? true : false
>;
export type ProtocolInputCodeIsSpecific = RequireFalse<IsAny<ProtocolInputCode>>;
export type ProtocolInputCodeIsBounded = RequireTrue<ProtocolInputCode extends 0x81 | 0x82 | 0x94 | 0x9b ? true : false>;
export type ProtocolInputCodeIsComplete = RequireTrue<0x81 | 0x82 | 0x94 | 0x9b extends ProtocolInputCode ? true : false>;
export type TransportProtocolCodeUsesNamedType = RequireTrue<
  ProtocolInputError['reasonCode'] extends ProtocolInputCode ? true : false
>;
export type ProtocolInputErrorIsCoded = RequireTrue<ProtocolInputError['code'] extends 'ERR_MQTT_PROTOCOL' ? true : false>;
type TransportPayload = Parameters<NonNullable<Parameters<typeof createTransportClient>[1]['onMessage']>>[0]['payload'];
export type TransportPayloadIsSpecific = RequireFalse<IsAny<TransportPayload>>;
export type TransportPayloadIsBuffer = RequireTrue<TransportPayload extends Buffer ? true : false>;

export async function checkDeclarations(transport: Readonly<ByteTransport>) {
  const will: WillOptions = { topic: 'consumer/status', payload: Buffer.from('offline'), qos: 1 };
  const portable = await createTransportClient(transport, { clientId: 'consumer', will }).connect();
  const connection: ConnectionInfo = portable.connection;
  const subscribed: SubscribeResult = await portable.subscribe('consumer/test');
  const subscribedMany: SubscribeResult[] = await portable.subscribeMany(['consumer/a', 'consumer/b']);
  const unsubscribed: UnsubscribeResult = await portable.unsubscribe('consumer/test');
  const unsubscribedMany: UnsubscribeResult[] = await portable.unsubscribeMany(['consumer/a', 'consumer/b']);
  await portable.publish('consumer/test', 'hello');
  // @ts-expect-error The client accepts a string or a Uint8Array payload.
  await portable.publish('consumer/test', 42);
  const options: DisconnectOptions = { drainTimeoutMs: 1000, reasonCode: 4 };
  await portable.disconnect(options);
  // @ts-expect-error The client only sends normal disconnection or disconnection with Will.
  await portable.disconnect({ reasonCode: 1 });
  return {
    connection,
    grantedQos: subscribed.grantedQos,
    manyGranted: subscribedMany.length,
    reasonCode: unsubscribed.reasonCode,
    manyRemoved: unsubscribedMany.length,
  };
}

export function checkWillOptionTypes() {
  const options = { host: 'localhost', clientId: 'will-consumer' };
  createTcpClient({ ...options, will: { topic: 'status', payload: 'offline', qos: 2 } });
  // @ts-expect-error The Will requires text or a Uint8Array.
  createTcpClient({ ...options, will: { topic: 'status', payload: 12 } });
  // @ts-expect-error MQTT reserves the QoS 3 flag pattern.
  createTcpClient({ ...options, will: { topic: 'status', payload: 'offline', qos: 3 } });
}

export async function checkTcpDeclarations(signal: Readonly<AbortSignal>) {
  const observer: DiagnosticObserver = (event: ClientDiagnostic) => {
    if (event.kind === 'connection') event.state.toUpperCase();
  };
  const tcp = createTcpClient({
    delivery: parallel(4),
    onDiagnostic: observer,
    host: '127.0.0.1',
    maxPacketBytes: 4096,
    clientId: 'consumer',
    maxPendingSubscriptions: 4,
    maxPendingSubscriptionBytes: 4096,
    signal,
    onMessage(packet) {
      const payload: Buffer = packet.payload;
      payload[0] = packet.qos;
    },
  });
  const connected = await tcp.connect();
  await connected.subscribe('consumer/qos1', { qos: 1 });
  await connected.subscribe('consumer/batches', {
    qos: 1,
    onMessage: batch({ maxItems: 100 }, (messages) => {
      for (const message of messages) {
        const bytes: Buffer = message.payload;
        bytes[0] = message.qos;
      }
    }),
  });
  const reply: import('durable-mqtt').PublishResult = await connected.publish('consumer/qos1', 'hello', { qos: 1, signal });
  const successful: 0 | 16 = reply.reasonCode;
  await connected.publish('consumer/qos2', 'hello', { qos: 2, signal });
  // @ts-expect-error MQTT has no QoS 3.
  await connected.publish('consumer/qos3', 'hello', { qos: 3 });
  const granted: 0 | 1 | 2 = (await connected.subscribe('consumer/qos2', { qos: 2 })).grantedQos;
  await connected.ping();
  await connected.disconnect();
  return { granted, successful };
}

export async function checkWebSocketDeclarations(signal: Readonly<AbortSignal>) {
  const factory = createWebSocketClient({
    url: new URL('wss://localhost/mqtt'),
    clientId: 'consumer',
    maxPendingSubscriptions: 4,
    maxPendingSubscriptionBytes: 4096,
    maxWebSocketMessageBytes: 4096,
    maxPacketBytes: 4096,
    signal,
    onMessage(packet) {
      const payload: Buffer = packet.payload;
      payload[0] = packet.qos;
    },
  });
  const client = await factory.connect();
  await client.ping();
  await client.disconnect();
}
import { createBrowserClient } from 'durable-mqtt/browser';

export async function checkBrowserClientDeclarations(signal: Readonly<AbortSignal>) {
  const client = await createBrowserClient({
    url: 'wss://localhost/mqtt',
    clientId: 'consumer',
    maxPendingSubscriptions: 4,
    maxPendingSubscriptionBytes: 4096,
    maxWebSocketMessageBytes: 4096,
    signal,
    onMessage(message) {
      const bytes: Uint8Array = message.payload;
      bytes.byteLength.toFixed();
    },
  }).connect();
  await client.subscribe('a', { qos: 1 });
  await client.publish('a', 'hello');
  await client.ping();
  await client.disconnect();
}
import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';

export function checkCodecDeclarations() {
  const bytes: Uint8Array = encodePacket({ cmd: 'connect', clientId: 'consumer' });
  const decoder = new PacketDecoder({ maxPacketBytes: 4096 });
  const packets = decoder.push(bytes);
  decoder.finish();
  return packets;
}

export const secureTcpConsumer = createTcpClient({
  host: 'broker.example',
  clientId: 'packed-tls',
  tls: { servername: 'broker.example' } satisfies import('durable-mqtt').TcpTlsOptions,
});

import { isMqttError, type MqttErrorCode } from 'durable-mqtt';
export type MqttErrorCodeIsClosed = RequireFalse<string extends MqttErrorCode ? true : false>;

export function retryAfterCapacity(error: unknown): boolean {
  return isMqttError(error, 'ERR_MQTT_CAPACITY') && !error.fatal;
}

import { openSessionFile, type SessionFile, type SessionFileOptions } from 'durable-mqtt/session-file';
export async function connectWithFile(path: string) {
  const handlers: SessionFileOptions['handlers'] = [
    {
      topic: 'commands/#',
      onMessage({ payload }) {
        const text: string = payload.toString('utf8');
        if (text === '') throw new Error('Empty command');
      },
    },
  ];
  await using file: SessionFile = await openSessionFile(path, { handlers });
  const session = await createTcpClient({
    host: 'localhost',
    clientId: 'packed',
    sessionState: file,
    sessionExpiryInterval: 60,
  }).connect();
  try {
    const attempt: string | undefined = file.firstConnectPending;
    const created: boolean = file.created;
    return { attempt, created };
  } finally {
    await session.disconnect();
  }
}

import { openOutbox, OutboxSettledError, type Outbox, type OutboxResult } from 'durable-mqtt/outbox';

export async function saveReading(path: string, id: string, onResults: (results: readonly OutboxResult[]) => void) {
  await using box: Outbox = await openOutbox(path, { onResults });
  try {
    return await box.add('readings', Buffer.from(id), { id, messageExpiryInterval: 60 });
  } catch (error) {
    if (error instanceof OutboxSettledError) return error.result;
    throw error;
  }
}

export function resumedOutboxId(event: ReconnectEvent): string | undefined {
  return event.kind === 'puback' ? event.outboxId : undefined;
}

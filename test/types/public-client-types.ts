import {
  createReconnectingClient,
  createSessionState,
  createTcpClient,
  subscribeMany,
  type ReconnectEvent,
} from '../../dist/index.js';
import { createWebSocketClient, type WebSocketClientOptions } from '../../dist/ws.js';
import { batch, type BatchHandler } from '../../dist/delivery.js';
import type {
  MessageHandler,
  ClientFactory,
  ClientSession,
  DroppedPublication,
  MessageProperties,
  PublishProperties,
  PublishResult,
  NodeMessage,
  SessionEnd,
  SessionState,
  SubscribeOutcome,
  SubscribeResult,
  TcpClientOptions,
  UncertainPublication,
  UserProperty,
} from '../../dist/index.js';

type RequireTrue<Value extends true> = Value;
type RequireFalse<Value extends false> = Value;
type Same<A, B> = [A, B] extends [B, A] ? true : false;
type IsAny<Value> = 0 extends 1 & Value ? true : false;
type CallbackMessage = Parameters<NonNullable<TcpClientOptions['onMessage']>>[0];

export type PayloadIsSpecific = RequireFalse<IsAny<CallbackMessage['payload']>>;
export type PayloadIsBuffer = RequireTrue<CallbackMessage['payload'] extends Buffer ? true : false>;
export type MessageCoversEveryQos = RequireTrue<0 | 1 | 2 extends CallbackMessage['qos'] ? true : false>;
export type MessageIdIsReadableAtEveryQos = RequireTrue<Same<CallbackMessage['messageId'], number | undefined>>;
export type NodeMessageHasBuffer = RequireTrue<NodeMessage['payload'] extends Buffer ? true : false>;
export type NodeMessageIsFlat = RequireFalse<'properties' extends keyof NodeMessage ? true : false>;
export type NodeMessageHasNoLength = RequireFalse<'length' extends keyof NodeMessage ? true : false>;
export type NodeMessageNamesItsProperties = RequireTrue<NodeMessage extends MessageProperties ? true : false>;
export type NodeCorrelationDataIsBuffer = RequireTrue<NonNullable<NodeMessage['correlationData']> extends Buffer ? true : false>;
export type NodeUserPropertiesAreOrderedPairs = RequireTrue<
  NonNullable<NodeMessage['userProperties']> extends readonly UserProperty[] ? true : false
>;
export type CallbackUserPropertyIsStringPair = RequireTrue<
  NonNullable<CallbackMessage['userProperties']>[number] extends readonly [string, string] ? true : false
>;
export type NodeSubscriptionIdentifiersAreAList = RequireTrue<
  NonNullable<NodeMessage['subscriptionIdentifiers']> extends readonly number[] ? true : false
>;
export type NodePayloadFormatIsNumeric = RequireTrue<
  NonNullable<NodeMessage['payloadFormatIndicator']> extends 0 | 1 ? true : false
>;
export type NodeContentTypeIsOptionalText = RequireTrue<CallbackMessage['contentType'] extends string | undefined ? true : false>;
export type PortRejectsText = RequireFalse<string extends NonNullable<TcpClientOptions['port']> ? true : false>;
export type TcpKeepAliveAcceptsNumber = RequireTrue<number extends NonNullable<TcpClientOptions['keepAlive']> ? true : false>;
export type TcpKeepAliveRejectsText = RequireFalse<string extends NonNullable<TcpClientOptions['keepAlive']> ? true : false>;
export type WebSocketKeepAliveAcceptsNumber = RequireTrue<
  number extends NonNullable<WebSocketClientOptions['keepAlive']> ? true : false
>;
export type TcpReceiveMaximumAcceptsNumber = RequireTrue<
  number extends NonNullable<TcpClientOptions['receiveMaximum']> ? true : false
>;
export type TcpReceiveMaximumRejectsText = RequireFalse<
  string extends NonNullable<TcpClientOptions['receiveMaximum']> ? true : false
>;
export type WebSocketReceiveMaximumAcceptsNumber = RequireTrue<
  number extends NonNullable<WebSocketClientOptions['receiveMaximum']> ? true : false
>;
export type SessionIsNamed = RequireTrue<Awaited<ReturnType<ClientFactory['connect']>> extends ClientSession ? true : false>;

const tcpOptions: TcpClientOptions = {
  host: '127.0.0.1',
  clientId: 'named-tcp-types',
  onMessage(message) {
    const payload: Buffer = message.payload;
    const qualityOfService: 0 | 1 | 2 = message.qos;
    payload[0] = qualityOfService;
  },
};
const websocketOptions: WebSocketClientOptions = {
  url: 'wss://localhost/mqtt',
  clientId: 'named-ws-types',
  tls: { ca: Buffer.from('CA') },
  onMessage(message) {
    message.payload.subarray(0, 1).fill(0);
  },
};

export type WebSocketTlsMatchesTcp = RequireTrue<Same<WebSocketClientOptions['tls'], TcpClientOptions['tls']>>;
export type ExposesNoVerificationSetting = RequireFalse<
  'rejectUnauthorized' extends keyof NonNullable<WebSocketClientOptions['tls']> ? true : false
>;
const oldWebSocketOptions = { url: 'wss://localhost', clientId: 'old', ca: Buffer.from('CA') };
// @ts-expect-error Move the certificate authority into tls, even when passing a variable.
createWebSocketClient(oldWebSocketOptions);
// @ts-expect-error A WebSocket key belongs inside tls.
createWebSocketClient({ url: 'wss://localhost', clientId: 'old', key: 'secret' });

export const tcpFactory: ClientFactory = createTcpClient(tcpOptions);
export const websocketFactory: ClientFactory = createWebSocketClient(websocketOptions);

type NodePassword = NonNullable<TcpClientOptions['password']>;
export type NodePasswordAcceptsText = RequireTrue<string extends NodePassword ? true : false>;
export type NodePasswordAcceptsBytes = RequireTrue<
  Buffer extends NodePassword ? (Uint8Array extends NodePassword ? true : false) : false
>;
export type NodePasswordRejectsNumbers = RequireFalse<number extends NodePassword ? true : false>;
export type WebSocketPasswordMatchesTcp = RequireTrue<
  NonNullable<WebSocketClientOptions['password']> extends NodePassword
    ? NodePassword extends NonNullable<WebSocketClientOptions['password']>
      ? true
      : false
    : false
>;
export const textPasswordTcp = createTcpClient({
  host: 'broker.example',
  clientId: 'text-password',
  maxWaitingPublishes: 16,
  maxWaitingPublishBytes: 32_768,
  username: 'u',
  password: 'secret',
});
export const bytePasswordTcp = createTcpClient({
  host: 'broker.example',
  clientId: 'byte-password',
  password: Buffer.from('secret'),
});

type Publish = ClientSession['publish'];
export type PublishAcceptsTextAndBytes = RequireTrue<
  string extends Parameters<Publish>[1] ? (Uint8Array extends Parameters<Publish>[1] ? true : false) : false
>;
export type PublishRejectsNumbers = RequireFalse<number extends Parameters<Publish>[1] ? true : false>;
export type PublishOptionsCarryProperties = RequireTrue<
  NonNullable<Parameters<Publish>[2]> extends Readonly<PublishProperties> ? true : false
>;

export async function publishWithProperties(session: Readonly<ClientSession>, signal: Readonly<AbortSignal>): Promise<void> {
  await session.publish('bytes', Buffer.from([1, 2]), { signal, wait: true });
  // @ts-expect-error Waiting is a boolean choice.
  await session.publish('bytes', '', { wait: 1 });
  await session.publish('reply', 'text', {
    qos: 1,
    retain: true,
    payloadFormatIndicator: 1,
    messageExpiryInterval: 60,
    contentType: 'text/plain',
    responseTopic: 'reply/7',
    correlationData: Uint8Array.of(7),
    userProperties: [['k', 'v']],
    signal,
  });
}

export async function subscribeWithHandler(): Promise<void> {
  const session = await createTcpClient(tcpOptions).connect();
  await session.subscribe('sensor/+', {
    qos: 1,
    onMessage(message) {
      const payload: Buffer = message.payload;
      payload.fill(0);
      message.topic = 'consumer-normalized';
      if (message.qos !== 0) message.messageId = 0;
    },
  });
  // @ts-expect-error A handler is a function.
  await session.subscribe('sensor/+', { onMessage: 'handler' });
}

type TaggedSignal = AbortSignal & { readonly tag: string };
declare const signal: TaggedSignal;
declare function needsTag(options: Readonly<{ signal: Pick<TaggedSignal, 'tag'> }>): ClientFactory;
// @ts-expect-error Each attempt receives a fresh signal without the caller's tag.
createReconnectingClient<{ signal: TaggedSignal }>(needsTag, { signal });
declare function alwaysClean(options: Readonly<{ cleanStart: true; sessionExpiryInterval: number }>): ClientFactory;
// @ts-expect-error After the first connection the supervisor can send Clean Start false.
createReconnectingClient(alwaysClean, { cleanStart: true, sessionExpiryInterval: 60 }, { resume: true });

export const reconnectingWithHandler = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'reconnecting' },
  {
    subscriptions: [
      {
        topic: 'sensor/+',
        onMessage(message) {
          const payload: Buffer = message.payload;
          payload.fill(0);
        },
      },
    ],
  },
);

export const reconnectingTcp = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'reconnecting' },
  { subscriptions: [{ topic: 'sensor/+', qos: 0 }], maxAttempts: 5, retryLogin: [0x86, 0x87, 0x8c] },
);
// @ts-expect-error Server shutting down is a DISCONNECT reason.
createReconnectingClient(createTcpClient, { host: 'localhost', clientId: 'login' }, { retryLogin: [0x8b] });
export const reconnectingWebSocket = createReconnectingClient(createWebSocketClient, {
  url: 'ws://localhost:8080',
  clientId: 'reconnecting',
});
// Literals inside `will` and `tls` keep their types, as in a call of the factory.
export const reconnectingWithWill = createReconnectingClient(createTcpClient, {
  host: 'localhost',
  clientId: 'reconnecting',
  tls: { minVersion: 'TLSv1.3' },
  will: { topic: 'status', payload: 'offline', qos: 1, payloadFormatIndicator: 1, userProperties: [['unit', 'C']] },
});
export const reconnectingWebSocketWithWill = createReconnectingClient(createWebSocketClient, {
  url: 'wss://localhost:8080',
  clientId: 'reconnecting',
  tls: { maxVersion: 'TLSv1.3' },
  will: { topic: 'status', payload: 'offline', qos: 2 },
});
// A wrapped handler gets the message type of the factory, as an inline handler does.
export const reconnectingWithBatch = createReconnectingClient(createTcpClient, {
  host: 'localhost',
  clientId: 'reconnecting',
  onMessage: batch({ maxItems: 64 }, (messages) => {
    for (const { payload } of messages) payload.readUInt16BE(0);
  }),
});
declare function openWithFreshUrl(): Promise<ClientFactory<Buffer>>;
export const reconnectingWithFreshUrl = createReconnectingClient(openWithFreshUrl, {
  clientId: 'reconnecting',
  onMessage: batch({ maxItems: 64 }, async (messages) => {
    for (const { payload } of messages) payload.readUInt16BE(0);
    return Promise.resolve();
  }),
});
createReconnectingClient(createTcpClient, {
  host: 'localhost',
  clientId: 'reconnecting',
  onMessage: batch({ maxItems: 64 }, (messages) => {
    // @ts-expect-error The payload of this factory is a Buffer, so a handler cannot put plain bytes in its place.
    for (const message of messages) message.payload = new Uint8Array();
  }),
});
declare const storeAnyBytes: BatchHandler;
// A handler for any bytes still fits, and a factory can give `onMessage` a meaning of its own.
export const reconnectingWithAnyBytes = createReconnectingClient(createTcpClient, {
  host: 'localhost',
  clientId: 'reconnecting',
  onMessage: batch({ maxItems: 64 }, storeAnyBytes),
});
export const reconnectingWithOwnMessages = createReconnectingClient(
  ({ clientId }: Readonly<{ clientId: string; onMessage: (line: string) => number }>) =>
    createTcpClient({ host: 'localhost', clientId }),
  { clientId: 'reconnecting', onMessage: (line) => line.length },
);
// The factory alone decides about every other option.
export const reconnectingWithCertificate = createReconnectingClient(createTcpClient, {
  host: 'localhost',
  clientId: 'reconnecting',
  tls: { ca: ['certificate'], ALPNProtocols: ['mqtt'] },
});
export const reconnectingWebSocketWithName = createReconnectingClient(createWebSocketClient, {
  url: 'wss://localhost:8080',
  clientId: 'reconnecting',
  tls: { servername: 'broker.example' },
});
interface OwnOptions {
  readonly clientId: string;
  readonly tls: boolean;
  readonly will: string;
}
export const reconnectingWithOwnFactory = createReconnectingClient(
  ({ clientId, tls, will }: OwnOptions) => createTcpClient({ host: tls ? 'secure' : will, clientId }),
  { clientId: 'reconnecting', tls: true, will: 'plain' },
);
declare function readToken(signal: AbortSignal): Promise<string>;
// The attempt always has a signal, and an asynchronous factory keeps the message type of its handlers.
export const reconnectingWithToken = createReconnectingClient(
  async (options) => createTcpClient({ ...options, password: await readToken(options.signal) }),
  { host: 'localhost', clientId: 'reconnecting' },
  {
    subscriptions: [
      {
        topic: 'sensor/+',
        onMessage(message) {
          const payload: Buffer = message.payload;
          payload.fill(0);
        },
      },
    ],
  },
);
// Options that name a replaced field as undefined, and a union of options, keep their fields.
createReconnectingClient((options) => createTcpClient({ ...options, host: 'localhost' }), { clientId: 'x', signal: undefined });
createReconnectingClient((options) => createTcpClient({ ...options, host: 'localhost' }), {
  clientId: 'x',
  onSessionEnd: undefined,
});
declare const withoutSignal: { clientId: string; signal?: never };
createReconnectingClient((options) => createTcpClient({ ...options, host: 'localhost' }), withoutSignal);
declare const eitherLogin: { kind: 'token'; clientId: string; token: string } | { kind: 'path'; clientId: string; path: string };
createReconnectingClient(
  (options) =>
    createTcpClient({
      clientId: options.clientId,
      host: 'localhost',
      password: options.kind === 'token' ? options.token : options.path,
    }),
  eitherLogin,
);
const invalidWill = { topic: 'status', payload: 'offline', qos: 3 } as const;
// @ts-expect-error A Will has QoS 0, 1 or 2.
createReconnectingClient(createTcpClient, { host: 'localhost', clientId: 'reconnecting', will: invalidWill });
export type ReconnectSessionIsClientSession = RequireTrue<
  Awaited<ReturnType<typeof reconnectingTcp.session>> extends ClientSession ? true : false
>;
export type ConnectedEventNamesThePreviousEnd = RequireTrue<
  Same<SessionEnd | undefined, Extract<ReconnectEvent, { kind: 'connected' }>['previous']>
>;

export const resumingTcp = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'resuming', sessionExpiryInterval: 3600 },
  { subscriptions: [{ topic: 'sensor/+', qos: 0 }], resume: true },
);
export const resumedTcp = createTcpClient({
  host: 'localhost',
  clientId: 'resumed',
  cleanStart: false,
  sessionExpiryInterval: 3600,
  sessionState: createSessionState(),
});
export const oneHandler = createTcpClient({ host: 'localhost', clientId: 'one-handler', async onMessage() {} });
export type SessionStateIsBranded = RequireFalse<
  { readonly inFlight: readonly { topic: string; messageId: number; acknowledged: boolean }[] } extends SessionState ? true : false
>;
export type SessionStateListsUncertainPublications = RequireTrue<
  SessionState['inFlight'] extends readonly { readonly topic: string; readonly messageId: number }[] ? true : false
>;
type Dropped = Extract<DroppedPublication, { acknowledged: false }>;
export type DroppedPayloadIsWritable = RequireTrue<Same<Uint8Array, Dropped['payload']>>;
/** `lost.options` goes into a new publish as it is, and `acknowledged` tells whether there is a payload. */
export async function publishAgain(session: Readonly<ClientSession>, event: ReconnectEvent): Promise<void> {
  if (event.kind !== 'connected' && event.kind !== 'stopped') return;
  for (const lost of event.dropped ?? []) {
    if (lost.acknowledged) {
      const nothing: undefined = lost.payload;
      console.log(nothing);
      continue;
    }
    const answer: PublishResult = await session.publish(lost.topic, lost.payload, lost.options);
    const tag: string | undefined = lost.tag;
    console.log(answer.reasonCode, tag);
  }
}
/** Every stop except the one after a `disconnect()` call has an error, so a check of the reason is enough. */
export function stopMessage(event: ReconnectEvent): string | undefined {
  if (event.kind !== 'stopped') return undefined;
  if (event.reason !== 'disconnect') return event.error.message;
  const nothing: undefined = event.error;
  return nothing;
}
export function uncheckedStop(event: ReconnectEvent): string | undefined {
  if (event.kind !== 'stopped') return undefined;
  // @ts-expect-error A `disconnect()` call stops the client without an error.
  console.log(event.error.message);
  return event.error?.message;
}
export type UncertainPublicationNamesTheTag = RequireTrue<Same<string | undefined, UncertainPublication['tag']>>;
export type AcknowledgmentNamesTheTag = RequireTrue<Same<string | undefined, Extract<ReconnectEvent, { kind: Ack }>['tag']>>;
export type ConnectedEventReportsResumption = RequireTrue<Same<boolean, Extract<ReconnectEvent, { kind: 'connected' }>['resumed']>>;
type Ack = 'puback' | 'pubrec' | 'pubcomp';
type AckCodes = { [Kind in Ack]: Extract<ReconnectEvent, { kind: Kind }>['reasonCode'] };
export type EachAcknowledgmentCarriesAReason = RequireTrue<Same<Record<Ack, number>, AckCodes>>;

declare const nodeFactory: ClientFactory<Buffer>;
declare const portableFactory: ClientFactory;
// A session that hands out a Buffer also hands out a Uint8Array, so code for every client accepts the Node clients.
export const anyFactory: ClientFactory = nodeFactory;
// @ts-expect-error The handlers of a browser or portable client receive no Buffer.
export const bufferFactory: ClientFactory<Buffer> = portableFactory;
declare const bufferHandler: MessageHandler<Buffer>;
export const portableReconnecting = createReconnectingClient(
  // @ts-expect-error The handler below asks for a Buffer, and this factory delivers a Uint8Array.
  () => portableFactory,
  { clientId: 'portable' },
  { subscriptions: [{ topic: 'a', onMessage: bufferHandler }] },
);

// A callback such as message => list.push(message) returns a number.
export type CollectReturnsLength = RequireTrue<
  ((message: Readonly<{ topic: string }>) => number) extends TcpClientOptions['onMessage'] ? true : false
>;
export type HandlerNeedsNoReceiver = RequireTrue<
  ThisParameterType<NonNullable<TcpClientOptions['onMessage']>> extends void ? true : false
>;

export function publishResults(session: Readonly<ClientSession>, qos: 0 | 1 | 2) {
  const plain: Promise<void> = session.publish('topic', 'text');
  const zero: Promise<void> = session.publish('topic', 'text', { qos: 0, wait: true });
  const one: Promise<PublishResult> = session.publish('topic', 'text', { qos: 1 });
  const two: Promise<PublishResult> = session.publish('topic', 'text', { qos: 2 });
  const dynamic: Promise<void | PublishResult> = session.publish('topic', 'text', { qos });
  // @ts-expect-error The selected QoS can be zero.
  const uncertain: Promise<PublishResult> = session.publish('topic', 'text', { qos });
  return { plain, zero, one, two, dynamic, uncertain };
}

// The session type has no method for several filters, so a test double needs nothing new.
// @ts-expect-error ClientSession declares no subscribeMany.
export const noSubscribeMany: ClientSession['subscribeMany'] = undefined;
export async function subscribeSeveral(session: Readonly<ClientSession<Buffer>>): Promise<number> {
  const outcomes: SubscribeOutcome[] = await subscribeMany(session, ['a', 'b'], {
    qos: 1,
    onMessage(message) {
      const payload: Buffer = message.payload;
      payload.fill(0);
    },
  });
  let granted = 0;
  for (const outcome of outcomes) {
    if ('result' in outcome) granted += outcome.result.grantedQos;
    else {
      // The error of a refused filter is the MqttError that subscribe() rejects with.
      const code: string = outcome.error.code;
      granted += code.length;
      // @ts-expect-error The error of a refused filter is no result.
      const refused: SubscribeResult = outcome.error;
      granted += refused.grantedQos;
    }
  }
  return granted;
}
export async function subscribePortable(session: Readonly<ClientSession>) {
  // @ts-expect-error The handlers of a browser or portable session receive no Buffer.
  return subscribeMany(session, ['a'], { onMessage: bufferHandler });
}

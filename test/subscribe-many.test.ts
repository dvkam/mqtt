import { setImmediate } from 'node:timers/promises';
import { expect, test } from 'vitest';
import { encodePacket, type ClientPacket } from '../src/codec.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { createTransportClient, type ByteClientOptions, type ReceivedMessage } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import { SubscriptionExchanges } from '../src/subscriptionExchanges.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

type ReadingTransport = Omit<PacketTransport, 'send'> & { send: (packet: ReadonlyDeep<ClientPacket>) => Promise<void> };

async function peer(options = {}) {
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  let retire: Parameters<PacketTransport['listen']>[1] = () => {
    throw new Error('The session has not listened yet');
  };
  const packets: ReadonlyDeep<ClientPacket>[] = [];
  const transport: ReadingTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      packets.push(packet);
      if (packet.cmd === 'connect') receive({ cmd: 'connack', sessionPresent: false, reasonCode: 0 });
      return Promise.resolve();
    },
    listen(onPacket, onClose) {
      receive = onPacket;
      retire = onClose;
      return () => {};
    },
    async close() {},
  };
  const client = await connectPortable(transport, { clientId: 'many', ...options });
  return { client, transport, packets, receive, retire };
}

async function connect(options: ReadonlyDeep<Partial<ByteClientOptions>> = {}, script: Readonly<ExchangeScript> = {}) {
  const broker = exchangeBroker(script);
  const session = await createTransportClient(broker.transport, {
    clientId: 'many-wire',
    keepAlive: 0,
    onMessage() {},
    ...options,
  }).connect();
  return { broker, session, remote: broker.connection(0) };
}

test('subscribeMany and unsubscribeMany send one packet each and return per-topic results in order', async () => {
  const broker = await peer({ onMessage() {} });
  const subscribed = broker.client.subscribeMany(['sensors/a', 'sensors/b', 'sensors/c'], {
    qos: 2,
    noLocal: true,
    retainAsPublished: true,
    retainHandling: 1,
  });
  expect(broker.packets[1]).toEqual({
    cmd: 'subscribe',
    messageId: 1,
    topics: ['sensors/a', 'sensors/b', 'sensors/c'],
    qos: 2,
    noLocal: true,
    retainAsPublished: true,
    retainHandling: 1,
  });
  broker.receive({
    cmd: 'suback',
    messageId: 1,
    granted: [2, 1, 0],
    reasonString: 'mixed',
    userProperties: [['k', 'v']],
  });
  await expect(subscribed).resolves.toEqual([
    { grantedQos: 2, reasonCode: 2, reasonString: 'mixed', userProperties: [['k', 'v']] },
    { grantedQos: 1, reasonCode: 1, reasonString: 'mixed', userProperties: [['k', 'v']] },
    { grantedQos: 0, reasonCode: 0, reasonString: 'mixed', userProperties: [['k', 'v']] },
  ]);

  const unsubscribed = broker.client.unsubscribeMany(['sensors/a', 'sensors/b', 'sensors/c']);
  expect(broker.packets[2]).toEqual({
    cmd: 'unsubscribe',
    messageId: 2,
    topics: ['sensors/a', 'sensors/b', 'sensors/c'],
  });
  broker.receive({ cmd: 'unsuback', messageId: 2, granted: [0, 17, 0], reasonString: 'done' });
  await expect(unsubscribed).resolves.toEqual([
    { reasonCode: 0, reasonString: 'done' },
    { reasonCode: 17, reasonString: 'done' },
    { reasonCode: 0, reasonString: 'done' },
  ]);
  await broker.client.disconnect();
});

test('subscribeMany with a handler shares one Subscription Identifier and routes each filter independently', async () => {
  const seen: string[] = [];
  const { session, remote } = await connect();
  const onMessage = (message: Readonly<Pick<ReceivedMessage, 'topic'>>) => {
    seen.push(message.topic);
  };
  await session.subscribeMany(['a/+', 'b/+'], { qos: 0, onMessage });
  expect(remote.packets.slice(1)).toEqual([{ cmd: 'subscribe', messageId: 1, topics: ['a/+', 'b/+'], subscriptionIdentifier: 1 }]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'a/1', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'b/2', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  expect(seen).toEqual(['a/1', 'b/2']);

  // Removing one filter keeps the remaining filter active under the same Subscription Identifier.
  const removing = session.unsubscribeMany(['a/+']);
  await settle();
  remote.deliverBytes([...encodePacket({ cmd: 'unsuback', messageId: 2, granted: [0] })]);
  await removing;
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'a/3', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'b/4', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  expect(seen).toEqual(['a/1', 'b/2', 'b/4']);
  await session.disconnect();
});

test('subscribeMany with conflicting existing Subscription Identifiers splits packets cleanly', async () => {
  const seen: string[] = [];
  const { session, remote } = await connect();
  const first = (message: Readonly<Pick<ReceivedMessage, 'topic'>>) => {
    seen.push('1:' + message.topic);
  };
  const second = (message: Readonly<Pick<ReceivedMessage, 'topic'>>) => {
    seen.push('2:' + message.topic);
  };
  const shared = (message: Readonly<Pick<ReceivedMessage, 'topic'>>) => {
    seen.push('shared:' + message.topic);
  };
  await session.subscribe('x', { onMessage: first });
  await session.subscribe('y', { onMessage: second });
  const results = await session.subscribeMany(['x', 'y'], { onMessage: shared });
  expect(results).toEqual([
    { grantedQos: 0, reasonCode: 0 },
    { grantedQos: 0, reasonCode: 0 },
  ]);
  expect(remote.packets.slice(3)).toEqual([
    { cmd: 'subscribe', messageId: 3, topics: ['x'], subscriptionIdentifier: 1 },
    { cmd: 'subscribe', messageId: 4, topics: ['y'], subscriptionIdentifier: 2 },
  ]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'x', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'y', payload: new Uint8Array(), subscriptionIdentifiers: [2] })]);
  expect(seen).toEqual(['shared:x', 'shared:y']);
  await session.disconnect();
});

test('partial refusal in subscribeMany and unsubscribeMany settles each route individually and keeps the session open', async () => {
  const seen: string[] = [];
  const { session, remote } = await connect(
    {
      onMessage(message) {
        seen.push('fallback:' + message.topic);
      },
    },
    { suback: (topic) => (topic === 'denied' ? 0x87 : 0) },
  );
  const handler = (message: Readonly<Pick<ReceivedMessage, 'topic'>>) => {
    seen.push('handler:' + message.topic);
  };
  await expect(session.subscribeMany(['ok1', 'denied', 'ok2'], { onMessage: handler })).rejects.toMatchObject({
    code: 'ERR_MQTT_REFUSED',
    reasonCode: 0x87,
    fatal: false,
  });
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'ok1', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  remote.deliverBytes([
    ...encodePacket({ cmd: 'publish', topic: 'denied', payload: new Uint8Array(), subscriptionIdentifiers: [1] }),
  ]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'ok2', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  expect(seen).toEqual(['handler:ok1', 'fallback:denied', 'handler:ok2']);

  const removing = session.unsubscribeMany(['ok1', 'ok2']);
  await settle();
  remote.deliverBytes([...encodePacket({ cmd: 'unsuback', messageId: 2, granted: [0, 0x87] })]);
  await expect(removing).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false });
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'ok1', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'ok2', payload: new Uint8Array(), subscriptionIdentifiers: [1] })]);
  expect(seen).toEqual(['handler:ok1', 'fallback:denied', 'handler:ok2', 'fallback:ok1', 'handler:ok2']);
  await session.ping();
  await session.disconnect();
});

test.each([
  { kind: 'suback', granted: [0], code: 0x82 },
  { kind: 'suback', granted: [0, 0, 0], code: 0x82 },
  { kind: 'suback', granted: [0, 1], code: 0x82 },
  { kind: 'unsuback', granted: [0], code: 0x82 },
  { kind: 'unsuback', granted: [0, 0, 0], code: 0x82 },
  { kind: 'unsuback', granted: [0, 1], code: 0x82 },
] as const)('retires on malformed multi-topic $kind with $granted', async ({ kind, granted, code }) => {
  const broker = await peer();
  const pending = kind === 'suback' ? broker.client.subscribeMany(['a', 'b']) : broker.client.unsubscribeMany(['a', 'b']);
  const outcome = pending.catch((reason: unknown) => reason);
  broker.receive({ cmd: kind, messageId: 1, granted: [...granted] });
  await setImmediate();
  expect(await outcome).toMatchObject({ reasonCode: code });
  expect(broker.packets.at(-1)).toEqual({ cmd: 'disconnect', reasonCode: code });
});

test('validates multi-topic filter lists and charges exact multi-topic wire bytes', async () => {
  const topics = Array.from({ length: 20 }, (_, index) => `sensors/zone-${String(index)}/temp`);
  const subscribeBytes = encodePacket({ cmd: 'subscribe', messageId: 1, topics }).length;
  const unsubscribeBytes = encodePacket({ cmd: 'unsubscribe', messageId: 1, topics }).length;
  expect(subscribeBytes).toBeGreaterThan(128);

  const rejectedSub = new SubscriptionExchanges({ maxPendingSubscriptionBytes: subscribeBytes - 1 });
  expect(() => rejectedSub.reserveMany(topics, 'suback')).toThrow('MQTT subscription capacity exceeded');
  const acceptedSub = new SubscriptionExchanges({ maxPendingSubscriptionBytes: subscribeBytes });
  const subLease = acceptedSub.reserveMany(topics, 'suback');
  subLease.release();

  const rejectedUnsub = new SubscriptionExchanges({ maxPendingSubscriptionBytes: unsubscribeBytes - 1 });
  expect(() => rejectedUnsub.reserveMany(topics, 'unsuback')).toThrow('MQTT subscription capacity exceeded');
  const acceptedUnsub = new SubscriptionExchanges({ maxPendingSubscriptionBytes: unsubscribeBytes });
  const unsubLease = acceptedUnsub.reserveMany(topics, 'unsuback');
  unsubLease.release();

  const { session, remote } = await connect();
  await expect(session.subscribeMany([])).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
  await expect(session.unsubscribeMany([])).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
  await expect(session.subscribeMany(['valid', 'bad/#/filter'])).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    fatal: false,
  });
  expect(remote.packets).toHaveLength(1);
  await session.disconnect();
});

test('createReconnectingClient batches compatible subscriptions into one SUBSCRIBE packet and handles partial refusals', async () => {
  const peerBroker = exchangeBroker({
    suback: (topic, requested) => (topic === 'sensor/3' ? 0x87 : requested),
  });
  const events: ReconnectEvent[] = [];
  const intents = Array.from({ length: 10 }, (_, index) => ({ topic: `sensor/${String(index)}`, qos: 1 as const }));
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peerBroker.transport, options),
    { clientId: 'batch-reconnect', keepAlive: 0, onMessage() {} },
    {
      subscriptions: intents,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await client.session();
  const subscribePackets = peerBroker.connection(0).packets.filter((packet) => packet.cmd === 'subscribe');
  expect(subscribePackets).toHaveLength(1);
  expect(subscribePackets[0]).toMatchObject({
    cmd: 'subscribe',
    qos: 1,
    topics: intents.map(({ topic }) => topic),
  });
  const connected = events.find((event) => event.kind === 'connected');
  if (connected?.kind !== 'connected') throw new Error('Expected a connected event');
  expect(connected.subscriptions).toHaveLength(10);
  expect(connected.subscriptions[3]).toMatchObject({
    topic: 'sensor/3',
    qos: 1,
    error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false },
  });
  expect(connected.subscriptions[0]).toMatchObject({ topic: 'sensor/0', qos: 1, result: { grantedQos: 1 } });
  expect(connected.subscriptions[9]).toMatchObject({ topic: 'sensor/9', qos: 1, result: { grantedQos: 1 } });
  await client.disconnect();
});

test('createReconnectingClient splits batches by options, handlers and maximumPacketSize', async () => {
  const peerBroker = exchangeBroker({ connack: () => ({ maximumPacketSize: 40 }) });
  const handlerA = (): void => {};
  const handlerB = (): void => {};
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peerBroker.transport, options),
    { clientId: 'split-reconnect', keepAlive: 0, onMessage() {} },
    {
      subscriptions: [
        { topic: 'sensor/alpha/01', qos: 1 },
        { topic: 'sensor/alpha/02', qos: 1 },
        { topic: 'sensor/alpha/03', qos: 1 },
        { topic: 'other/0', qos: 0 },
        { topic: 'other/1', qos: 0 },
        { topic: 'handled/a', qos: 1, onMessage: handlerA },
        { topic: 'handled/b', qos: 1, onMessage: handlerB },
      ],
    },
  );
  await client.session();
  const subscribes = peerBroker.connection(0).packets.filter((packet) => packet.cmd === 'subscribe');
  // sensor/alpha/01 + 02 is 41 bytes > 40, so each fits one per packet; other/0 + other/1 is 25 bytes <= 40; distinct handlers split.
  expect(subscribes.map((packet) => packet.topics)).toEqual([
    ['sensor/alpha/01'],
    ['sensor/alpha/02'],
    ['sensor/alpha/03'],
    ['other/0', 'other/1'],
    ['handled/a'],
    ['handled/b'],
  ]);
  await client.disconnect();
});

test('CONNECT omits default sessionExpiryInterval 0, receiveMaximum 65535, and Will delayInterval/payloadFormatIndicator 0', async () => {
  const broker = exchangeBroker();
  const session = await createTransportClient(broker.transport, {
    clientId: 'compact-connect',
    keepAlive: 0,
    sessionExpiryInterval: 0,
    receiveMaximum: 65_535,
    will: {
      topic: 'status/client',
      payload: 'offline',
      delayInterval: 0,
      payloadFormatIndicator: 0,
    },
  }).connect();
  const connectPacket = broker.connection(0).packets[0];
  if (connectPacket?.cmd !== 'connect') throw new Error('Expected a CONNECT packet');
  expect(connectPacket).toMatchObject({ cmd: 'connect', clientId: 'compact-connect' });
  expect(connectPacket).not.toHaveProperty('sessionExpiryInterval');
  expect(connectPacket).not.toHaveProperty('receiveMaximum');
  expect(connectPacket.will).toMatchObject({ topic: 'status/client' });
  expect(connectPacket.will).not.toHaveProperty('delayInterval');
  expect(connectPacket.will).not.toHaveProperty('payloadFormatIndicator');
  expect(session.connection.sessionExpiryInterval).toBe(0);
  await session.disconnect();
});

import { expect, test, vi } from 'vitest';
import { encodePacket } from '../src/codec.js';
import {
  createTransportClient,
  MqttError,
  subscribeMany,
  type ByteClientOptions,
  type ClientSession,
  type SubscribeOptions,
} from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { durableSession } from './experiments/durable-session.js';
import { exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

const encoder = new TextEncoder();

type Options = SubscribeOptions;

/** The bytes of a QoS 0 PUBLISH from the broker with the given Subscription Identifiers. */
function publish(topic: string, identifiers?: readonly number[]): number[] {
  return [
    ...encodePacket({
      cmd: 'publish',
      topic,
      payload: encoder.encode(topic),
      ...(identifiers === undefined ? {} : { subscriptionIdentifiers: identifiers }),
    }),
  ];
}

async function connect(options: ReadonlyDeep<Partial<ByteClientOptions>> = {}, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const received: string[] = [];
  const onSessionEnd = vi.fn<(event: unknown) => void>();
  const session = await createTransportClient(peer.transport, {
    clientId: 'many',
    onMessage(message) {
      received.push('options ' + message.topic);
    },
    onSessionEnd,
    ...options,
  }).connect();
  return { peer, session, received, onSessionEnd, remote: peer.connection(0) };
}

const subscribes = (remote: Readonly<{ packets: readonly Readonly<{ cmd: string }>[] }>) =>
  remote.packets.filter(({ cmd }) => cmd === 'subscribe');

test('one SUBSCRIBE carries every filter, and the results follow the order of the filters', async () => {
  const { session, remote } = await connect({}, { suback: (topic, qos) => (topic === 'b' ? 0 : qos) });
  const outcomes = await subscribeMany(session, ['a', 'b', 'c/+'], { qos: 1 });
  expect(subscribes(remote)).toEqual([expect.objectContaining({ cmd: 'subscribe', topics: ['a', 'b', 'c/+'], qos: 1 })]);
  expect(subscribes(remote)[0]).not.toHaveProperty('subscriptionIdentifier');
  expect(outcomes).toEqual([
    { topic: 'a', result: { grantedQos: 1, reasonCode: 1 } },
    { topic: 'b', result: { grantedQos: 0, reasonCode: 0 } },
    { topic: 'c/+', result: { grantedQos: 1, reasonCode: 1 } },
  ]);
  await session.disconnect();
});

test('a refused filter carries the error that subscribe() rejects with, and the other filters keep their grants', async () => {
  const { session, remote, received } = await connect({}, { suback: (topic, qos) => (topic === 'b' ? 0x87 : qos) });
  const [first, second, third] = await subscribeMany(session, ['a', 'b', 'c'], { onMessage() {} });
  expect(first).toEqual({ topic: 'a', result: { grantedQos: 0, reasonCode: 0 } });
  expect(third).toEqual({ topic: 'c', result: { grantedQos: 0, reasonCode: 0 } });
  expect(second?.topic).toBe('b');
  const error = second !== undefined && 'error' in second ? second.error : undefined;
  expect(error).toBeInstanceOf(MqttError);
  expect(error).toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false });
  // The refused filter has no handler, so its messages go to the handler in the options.
  remote.deliverBytes(publish('b'));
  await settle();
  expect(received).toEqual(['options b']);
  await session.disconnect();
});

test('with a handler of its own, each filter gets its own SUBSCRIBE and Subscription Identifier', async () => {
  const { session, remote } = await connect();
  await session.subscribe('earlier', { onMessage() {} });
  await subscribeMany(session, ['a/+', 'a/b'], { qos: 0, onMessage() {} });
  expect(subscribes(remote)).toEqual([
    expect.objectContaining({ topics: ['earlier'], subscriptionIdentifier: 1 }),
    expect.objectContaining({ topics: ['a/+'], subscriptionIdentifier: 2 }),
    expect.objectContaining({ topics: ['a/b'], subscriptionIdentifier: 3 }),
  ]);
  await session.disconnect();
});

test('overlapping filters call one handler as often as two subscribe() calls do', async () => {
  const calls = async (subscribe: (session: Readonly<ClientSession>, options: Readonly<Options>) => Promise<unknown>) => {
    const { session, remote } = await connect();
    const topics: string[] = [];
    await subscribe(session, {
      onMessage(message) {
        topics.push(message.topic);
      },
    });
    const [plus, exact] = subscribes(remote).map((packet) =>
      'subscriptionIdentifier' in packet && typeof packet.subscriptionIdentifier === 'number' ? packet.subscriptionIdentifier : 0,
    );
    // Mosquitto 2.0.22 and EMQX 6.3.4 send one copy for each matching subscription with its identifier.
    remote.deliverBytes([...publish('a/b', [plus ?? 0]), ...publish('a/b', [exact ?? 0])]);
    // A broker may also send one copy with both identifiers (MQTT-3.3.4-4).
    remote.deliverBytes(publish('a/b', [plus ?? 0, exact ?? 0]));
    await settle();
    await session.disconnect();
    return topics.length;
  };
  const separate = await calls(async (session, options) => {
    await session.subscribe('a/+', options);
    await session.subscribe('a/b', options);
  });
  const together = await calls(async (session, options) => subscribeMany(session, ['a/+', 'a/b'], options));
  expect(together).toBe(separate);
  expect(together).toBe(4);
});

test('with a handler, each filter gets a SUBSCRIBE of its own, also without Subscription Identifiers', async () => {
  const { session, remote } = await connect({}, { connack: () => ({ subscriptionIdentifiersAvailable: false }) });
  await subscribeMany(session, ['a', 'b'], { onMessage() {} });
  expect(subscribes(remote)).toEqual([expect.objectContaining({ topics: ['a'] }), expect.objectContaining({ topics: ['b'] })]);
  await session.disconnect();
});

test('an empty list resolves with no outcome and sends nothing', async () => {
  const { session, remote } = await connect();
  await expect(subscribeMany(session, [])).resolves.toEqual([]);
  expect(subscribes(remote)).toEqual([]);
  await session.disconnect();
});

test.each([
  ['a duplicate filter', ['a', 'b', 'a'], 'Duplicate MQTT topic filter'],
  ['an invalid filter', ['a', 'b/#/c'], 'Invalid MQTT topic filter'],
  ['a QoS 1 filter without a handler', ['a'], 'QoS 1 subscription requires onMessage'],
])('%s rejects the call before anything is sent', async (_, topics, message) => {
  const { session, remote } = await connect({ onMessage: undefined });
  const error = await subscribeMany(session, topics, { qos: topics.length === 1 ? 1 : 0 }).catch((reason: unknown) => reason);
  expect(error).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(String(error)).toContain(message);
  expect(subscribes(remote)).toEqual([]);
  await session.subscribe('later');
  expect(subscribes(remote)).toHaveLength(1);
  await session.disconnect();
});

test.each([
  ['wildcard', { wildcardSubscriptionAvailable: false }, ['a', 'b/+'], 'Broker does not support wildcard subscriptions'],
  ['shared', { sharedSubscriptionAvailable: false }, ['a', '$share/g/b'], 'Broker does not support shared subscriptions'],
])('the %s flag of CONNACK applies to each filter', async (_, connack, topics, message) => {
  const { session, remote } = await connect({}, { connack: () => connack });
  await expect(subscribeMany(session, topics)).rejects.toThrow(message);
  expect(subscribes(remote)).toEqual([]);
  await session.disconnect();
});

test('each filter takes a place of maxPendingSubscriptions, and a call that does not fit sends nothing', async () => {
  const { session, remote } = await connect({ maxPendingSubscriptions: 3 }, { withholdSuback: (topic) => topic === 'held' });
  const held = session.subscribe('held').catch((error: unknown) => error);
  await settle();
  await expect(subscribeMany(session, ['a', 'b', 'c'])).rejects.toMatchObject({
    code: 'ERR_MQTT_CAPACITY',
  });
  await expect(subscribeMany(session, ['a', 'b'], { onMessage() {} })).resolves.toHaveLength(2);
  expect(subscribes(remote).map((packet) => ('topics' in packet ? packet.topics : []))).toEqual([['held'], ['a'], ['b']]);
  await session.disconnect().catch(() => {});
  await held;
});

test('33 filters do not fit the default limit of 32, and with a handler the call subscribes 32 of them before it rejects', async () => {
  const { session, remote } = await connect();
  const topics = Array.from({ length: 33 }, (_, index) => `rooms/${String(index)}`);
  await expect(subscribeMany(session, topics)).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  expect(subscribes(remote)).toEqual([]);
  // The refused call holds no place and no Packet Identifier.
  await expect(session.subscribe('after')).resolves.toMatchObject({ reasonCode: 0 });
  // Each filter calls subscribe() on its own, and the last one finds every place taken.
  await expect(subscribeMany(session, topics, { onMessage() {} })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  expect(subscribes(remote).map((packet) => ('topics' in packet ? packet.topics : []))).toEqual([
    ['after'],
    ...topics.slice(0, 32).map((topic) => [topic]),
  ]);
  await session.disconnect();
});

test('the bytes of the whole SUBSCRIBE count against maxPendingSubscriptionBytes and the broker packet limit', async () => {
  // One filter of one byte takes 9 bytes in a SUBSCRIBE, and each further one 4 more.
  const small = await connect({ maxPendingSubscriptionBytes: 12 });
  await expect(subscribeMany(small.session, ['a', 'b'])).rejects.toMatchObject({
    code: 'ERR_MQTT_CAPACITY',
  });
  await expect(subscribeMany(small.session, ['a'])).resolves.toHaveLength(1);
  await small.session.disconnect();
  const limited = await connect({}, { connack: () => ({ maximumPacketSize: 12 }) });
  await expect(subscribeMany(limited.session, ['a', 'b'])).rejects.toMatchObject({
    code: 'ERR_MQTT_CAPACITY',
  });
  expect(subscribes(limited.remote)).toEqual([]);
  await limited.session.disconnect();
});

test('a SUBACK with the wrong number of reason codes ends the session with a Protocol Error', async () => {
  const { session, remote, onSessionEnd } = await connect({}, { withholdSuback: () => true });
  const outcome = subscribeMany(session, ['a', 'b']);
  await settle();
  const [packet] = subscribes(remote);
  const messageId = packet !== undefined && 'messageId' in packet && typeof packet.messageId === 'number' ? packet.messageId : 0;
  remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId, granted: [0] })]);
  await expect(outcome).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL' });
  await settle();
  expect(onSessionEnd).toHaveBeenCalledOnce();
});

test('a durable session records each granted filter as subscribe() does', async () => {
  const store = durableSession({ mode: 'grouped' });
  const peer = exchangeBroker({ suback: (topic, qos) => (topic === 'b' ? 0x87 : qos) });
  const session = await createTransportClient(peer.transport, {
    clientId: 'many',
    sessionExpiryInterval: 60,
    sessionState: store.binding.state,
    onMessage() {},
  }).connect();
  await subscribeMany(session, ['a', 'b'], { qos: 2 });
  expect(store.reopen().binding.deliveryQos()).toBe(2);
  await session.disconnect();
});

test('a session of your own gets one subscribe() call for each filter, and only a refusal becomes an outcome', async () => {
  const { session } = await connect({}, { suback: (topic, qos) => (topic === 'b' ? 0x87 : qos) });
  const subscribe = vi.fn<ClientSession['subscribe']>(async (topic, options) => session.subscribe(topic, options));
  const wrapped: ClientSession = { ...session, subscribe };
  const outcomes = await subscribeMany(wrapped, ['a', 'b']);
  expect(subscribe.mock.calls.map(([topic]) => topic)).toEqual(['a', 'b']);
  expect(outcomes).toMatchObject([
    { topic: 'a', result: { reasonCode: 0 } },
    { topic: 'b', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 } },
  ]);
  // The first failure in the order of the filters rejects the call, after every call settled.
  const order: string[] = [];
  const failing: ClientSession = {
    ...session,
    async subscribe(topic) {
      await settle();
      order.push(topic);
      if (topic === 'c') throw new MqttError('ERR_MQTT_CAPACITY', 'MQTT subscription capacity exceeded');
      if (topic === 'd') throw new Error('d failed');
      return { grantedQos: 0, reasonCode: 0 };
    },
  };
  await expect(subscribeMany(failing, ['b', 'c', 'd'])).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  expect(order).toEqual(['b', 'c', 'd']);
  await session.disconnect();
});

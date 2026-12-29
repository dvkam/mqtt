import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { parallel } from '../src/delivery.js';
import { MqttError } from '../src/mqttError.js';
import { createReconnectingClient, createSessionState, createTransportClient, type SessionStatus } from '../src/portableClient.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const ended: SessionStatus = {
  state: 'ended',
  publishing: { pending: 0, pendingBytes: 0, waiting: 0, waitingBytes: 0, activeExchanges: 0 },
  receiving: { receiveMaximumUsed: 0, queued: 0 },
};

function publish(messageId: number, qos: 1 | 2): Delivery {
  return { cmd: 'publish', topic: 'in', payload: 'x', qos, messageId };
}

test('counts the publications by what they wait for', async () => {
  const peer = exchangeBroker({ connack: () => ({ receiveMaximum: 2 }) });
  const session = await createTransportClient(peer.transport, { clientId: 's', maxPendingPublishes: 3 }).connect();
  expect(session.status()).toEqual({ ...ended, state: 'active' });
  const outcomes = [1, 2, 3, 4, 5].map(async (n) =>
    session.publish('t', String(n), { qos: n === 2 ? 2 : 1, wait: true }).catch((error: unknown) => error),
  );
  await settle();
  // Each PUBLISH takes 9 bytes: the fixed header, the topic, the Packet Identifier, no properties and one payload byte.
  expect(session.status().publishing).toEqual({ pending: 3, pendingBytes: 27, waiting: 2, waitingBytes: 18, activeExchanges: 2 });
  const wire = peer.connection(0);
  wire.deliver({ cmd: 'pubrec', messageId: 2, reasonCode: 0 });
  await settle();
  // The exchange keeps its place until PUBCOMP.
  expect(session.status().publishing.activeExchanges).toBe(2);
  wire.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await settle();
  expect(session.status().publishing).toEqual({ pending: 3, pendingBytes: 27, waiting: 1, waitingBytes: 9, activeExchanges: 2 });
  wire.end();
  await Promise.all(outcomes);
  expect(session.status()).toEqual(ended);
});

test('counts the received messages until their PUBACK or PUBCOMP', async () => {
  const peer = exchangeBroker();
  const running: PromiseWithResolvers<void>[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 's',
    async onMessage() {
      const call = Promise.withResolvers<void>();
      running.push(call);
      await call.promise;
    },
  }).connect();
  const wire = peer.connection(0);
  for (const delivery of [publish(1, 2), publish(2, 1), publish(3, 1)]) wire.deliver(delivery);
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 3, queued: 2 });
  running[0]?.resolve();
  await settle();
  expect(peer.sent(0)).toEqual(['pubrec 1']);
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 3, queued: 1 });
  wire.deliver({ cmd: 'pubrel', messageId: 1, reasonCode: 0 });
  await settle();
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 2, queued: 1 });
  running[1]?.resolve();
  await settle();
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 1, queued: 0 });
  running[2]?.resolve();
  await settle();
  expect(session.status()).toEqual({ ...ended, state: 'active' });
  await session.disconnect();
});

test('counts the messages that wait for a place in parallel delivery', async () => {
  const peer = exchangeBroker();
  const running: PromiseWithResolvers<void>[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 's',
    delivery: parallel(2),
    async onMessage() {
      const call = Promise.withResolvers<void>();
      running.push(call);
      await call.promise;
    },
  }).connect();
  for (const messageId of [1, 2, 3, 4]) peer.connection(0).deliver(publish(messageId, 1));
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 4, queued: 2 });
  running[1]?.resolve();
  await settle();
  // The second message finished, but its PUBACK waits for the first one.
  expect(session.status().receiving).toEqual({ receiveMaximumUsed: 4, queued: 1 });
  for (let index = 0; index < 4; index++) {
    running[index]?.resolve();
    await settle();
  }
  expect(session.status()).toEqual({ ...ended, state: 'active' });
  await session.disconnect();
});

test('keeps the numbers while disconnect drains, and returns zeros after it', async () => {
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { clientId: 's' }).connect();
  const publishing = session.publish('t', 'x', { qos: 1 });
  await settle();
  const closing = session.disconnect();
  expect(session.status()).toMatchObject({ state: 'closing', publishing: { pending: 1, activeExchanges: 1 } });
  peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([publishing, closing]);
  expect(session.status()).toEqual(ended);
});

test('exchanges that a session resumes after their PUBREC can exceed the Receive Maximum', async () => {
  const peer = exchangeBroker({ connack: (n) => ({ sessionPresent: n > 1, receiveMaximum: n > 1 ? 1 : 2 }) });
  const options = { clientId: 's', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, options).connect();
  const lost = Promise.allSettled([first.publish('t', 'x', { qos: 2 }), first.publish('t', 'y', { qos: 2 })]);
  await settle();
  for (const messageId of [1, 2]) peer.connection(0).deliver({ cmd: 'pubrec', messageId, reasonCode: 0 });
  await settle();
  peer.connection(0).end();
  await lost;
  const session = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  await settle();
  expect(session.status().publishing).toMatchObject({ pending: 2, activeExchanges: 2 });
  for (const messageId of [1, 2]) peer.connection(1).deliver({ cmd: 'pubcomp', messageId, reasonCode: 0 });
  await settle();
  expect(session.status()).toEqual({ ...ended, state: 'active' });
  await session.disconnect();
});

test('returns a new frozen object on each call', async () => {
  const session = await createTransportClient(exchangeBroker().transport, { clientId: 's' }).connect();
  const status = session.status();
  expect([status, status.publishing, status.receiving].every(Object.isFrozen)).toBe(true);
  expect(session.status()).not.toBe(status);
  await session.disconnect();
});

test('a reconnecting client reports its state, the next attempt and the last failure without its text', async () => {
  const peer = exchangeBroker();
  let failing = true;
  const client = createReconnectingClient(
    async (options) => {
      if (failing) throw new Error('GET https://login.example/?secret=1 failed');
      return Promise.resolve(createTransportClient(peer.transport, options));
    },
    { clientId: 'r' },
    { random: () => 0, initialDelayMs: 1000 },
  );
  expect(client.status()).toEqual({ state: 'connecting', generation: 0, attempt: 0, totalAttempts: 0 });
  await settle();
  const waiting = client.status();
  expect(waiting).toEqual({
    state: 'waiting',
    generation: 0,
    attempt: 2,
    totalAttempts: 1,
    retryInMs: 500,
    failure: { stage: 'create' },
  });
  expect(Object.isFrozen(waiting)).toBe(true);
  await vi.advanceTimersByTimeAsync(200);
  expect(client.status().retryInMs).toBe(300);
  failing = false;
  client.retryNow();
  expect(client.status()).toEqual({
    state: 'connecting',
    generation: 0,
    attempt: 2,
    totalAttempts: 2,
    failure: { stage: 'create' },
  });
  await client.session();
  expect(client.status()).toEqual({
    state: 'connected',
    generation: 1,
    attempt: 2,
    totalAttempts: 2,
    session: { ...ended, state: 'active' },
  });
  peer.connection(0).deliver({ cmd: 'disconnect', reasonCode: 0x8b });
  await settle();
  expect(client.status()).toMatchObject({
    state: 'waiting',
    generation: 1,
    failure: { stage: 'session', code: 'ERR_MQTT_BROKER_DISCONNECT', reasonCode: 0x8b },
  });
  await client.disconnect();
  expect(client.status()).toMatchObject({ state: 'stopped', stopReason: 'disconnect' });
  expect(client.status()).not.toHaveProperty('retryInMs');
});

test('a stopped client keeps the numbers of a session that still drains', async () => {
  const peer = exchangeBroker();
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'r' },
  );
  const session = await client.session();
  const publishing = session.publish('t', 'x', { qos: 1 });
  await settle();
  const closing = client.disconnect();
  expect(client.status()).toMatchObject({ state: 'stopped', session: { state: 'closing', publishing: { pending: 1 } } });
  peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([publishing, closing]);
  expect(client.status()).toEqual({ state: 'stopped', generation: 1, attempt: 1, totalAttempts: 1, stopReason: 'disconnect' });
});

test('a refused connection names the reason code of the broker', async () => {
  const peer = exchangeBroker({ connack: () => ({ reasonCode: 0x87 }) });
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'r' },
  );
  await expect(client.session()).rejects.toBeInstanceOf(MqttError);
  expect(client.status()).toEqual({
    state: 'stopped',
    generation: 0,
    attempt: 1,
    totalAttempts: 1,
    failure: { stage: 'connect', code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 },
    stopReason: 'refused',
  });
});

const unreadable: PropertyDescriptor = {
  get() {
    throw new Error('unreadable');
  },
};
const text: PropertyDescriptor = { value: 'https://host/?token=1' };

test.each<[string, PropertyDescriptorMap]>([
  ['with other content', { code: text, reasonCode: text }],
  ['outside a byte', { code: { value: '' }, reasonCode: { value: 256 } }],
  ['with another code', { code: { value: 'ERR_MQTT_DENIED_PAYROLL_NORTH' } }],
  ['with an object as the code', { code: { value: { url: 'https://host/?token=1', toString: () => 'ERR_MQTT_REFUSED' } } }],
  ['with a reason code that throws', { reasonCode: unreadable }],
  ['with a code that throws', { code: unreadable }],
])('fields %s in the error of a factory stay out of the snapshot', async (_, fields) => {
  const error = Object.defineProperties(new MqttError('ERR_MQTT_AUTHENTICATION', 'bad'), fields);
  const client = createReconnectingClient(() => ({ connect: async () => Promise.reject(error) }), { clientId: 'r' });
  await expect(client.session()).rejects.toBe(error);
  expect(client.status()).toEqual({
    state: 'stopped',
    generation: 0,
    attempt: 1,
    totalAttempts: 1,
    failure: { stage: 'connect' },
    stopReason: 'fatal',
  });
});

test('a delay above the limit of a timer waits for that limit', async () => {
  const client = createReconnectingClient(
    async () => Promise.reject(new Error('offline')),
    { clientId: 'r' },
    { initialDelayMs: 2 ** 40, random: () => 1 },
  );
  await settle();
  expect(client.status()).toMatchObject({ state: 'waiting', attempt: 2, retryInMs: 2 ** 31 - 1 });
  await client.disconnect();
});

test.each(['fatal', 'cause'])('a refusal whose %s throws still ends the attempt', async (field) => {
  const error = Object.defineProperty(new MqttError('ERR_MQTT_REFUSED', 'bad', { reasonCode: 0x87 }), field, unreadable);
  const client = createReconnectingClient(() => ({ connect: async () => Promise.reject(error) }), { clientId: 'r' });
  await expect(client.session()).rejects.toBe(error);
  expect(client.status()).toMatchObject({ state: 'stopped', stopReason: 'refused' });
});

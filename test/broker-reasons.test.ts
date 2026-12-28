import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { encodePacket, type BrokerPacket } from '../src/codec.js';
import { endingFailure, MqttError } from '../src/mqttError.js';
import { createTransportClient } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';
import { broker } from './experiments/scripted-broker.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

type Decision = 'retry' | 'refused' | 'fatal';

// Every reason code of 0x80 or above in MQTT 5 section 3.2.2.2.
const refusals: readonly (readonly [name: string, reasonCode: number, decision: Decision])[] = [
  ['Unspecified error', 0x80, 'refused'],
  ['Malformed Packet', 0x81, 'refused'],
  ['Protocol Error', 0x82, 'refused'],
  ['Implementation specific error', 0x83, 'refused'],
  ['Unsupported Protocol Version', 0x84, 'refused'],
  ['Client Identifier not valid', 0x85, 'refused'],
  ['Bad User Name or Password', 0x86, 'refused'],
  ['Not authorized', 0x87, 'refused'],
  ['Server unavailable', 0x88, 'retry'],
  ['Server busy', 0x89, 'retry'],
  ['Banned', 0x8a, 'refused'],
  ['Bad authentication method', 0x8c, 'refused'],
  ['Topic Name invalid', 0x90, 'refused'],
  ['Packet too large', 0x95, 'refused'],
  ['Quota exceeded', 0x97, 'retry'],
  ['Payload format invalid', 0x99, 'refused'],
  ['Retain not supported', 0x9a, 'refused'],
  ['QoS not supported', 0x9b, 'refused'],
  ['Use another server', 0x9c, 'refused'],
  ['Server moved', 0x9d, 'refused'],
  ['Connection rate exceeded', 0x9f, 'retry'],
];

// Every reason code in MQTT 5 section 3.14.2.1 that a server may send.
const disconnects: readonly (readonly [name: string, reasonCode: number, decision: Decision])[] = [
  ['Normal disconnection', 0, 'retry'],
  ['Unspecified error', 0x80, 'retry'],
  ['Malformed Packet', 0x81, 'fatal'],
  ['Protocol Error', 0x82, 'fatal'],
  ['Implementation specific error', 0x83, 'retry'],
  ['Not authorized', 0x87, 'fatal'],
  ['Server busy', 0x89, 'retry'],
  ['Server shutting down', 0x8b, 'retry'],
  ['Keep Alive timeout', 0x8d, 'retry'],
  ['Session taken over', 0x8e, 'fatal'],
  ['Topic Filter invalid', 0x8f, 'retry'],
  ['Topic Name invalid', 0x90, 'retry'],
  ['Receive Maximum exceeded', 0x93, 'retry'],
  ['Topic Alias invalid', 0x94, 'retry'],
  ['Packet too large', 0x95, 'retry'],
  ['Message rate too high', 0x96, 'retry'],
  ['Quota exceeded', 0x97, 'retry'],
  ['Administrative action', 0x98, 'retry'],
  ['Payload format invalid', 0x99, 'retry'],
  ['Retain not supported', 0x9a, 'retry'],
  ['QoS not supported', 0x9b, 'retry'],
  ['Use another server', 0x9c, 'fatal'],
  ['Server moved', 0x9d, 'fatal'],
  ['Shared Subscriptions not supported', 0x9e, 'retry'],
  ['Connection rate exceeded', 0x9f, 'retry'],
  ['Maximum connect time', 0xa0, 'retry'],
  ['Subscription Identifiers not supported', 0xa1, 'retry'],
  ['Wildcard Subscriptions not supported', 0xa2, 'retry'],
];

const details = {
  reasonString: 'why',
  userProperties: [
    ['k', 'v'],
    ['k', 'w'],
  ],
} as const;
const redirect = { ...details, serverReference: 'other.example:8883' } as const;

function reconnecting(peer: ReadonlyDeep<Pick<ReturnType<typeof broker>, 'transport'>>) {
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'reasons' },
    {
      random: () => 0,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  return { client, events };
}

async function publisher() {
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { clientId: 'publisher' }).connect();
  return { session, connection: peer.connection(0) };
}

function keys(value: unknown): readonly string[] {
  return typeof value === 'object' && value !== null ? Object.keys(value) : [];
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

test.each(refusals)('a CONNACK with %s (%i) ends the attempt with the decision %s', async (_name, reasonCode, decision) => {
  const peer = broker({ connack: (connection) => (connection === 1 ? reasonCode : 0) });
  const { client, events } = reconnecting(peer);
  const session = client.session();
  session.catch(() => {});
  await vi.advanceTimersByTimeAsync(60_000);
  const retried = decision === 'retry';
  const error = { code: 'ERR_MQTT_REFUSED', fatal: true, reasonCode };
  expect(events).toMatchObject(
    retried ? [{ kind: 'retrying', error }, { kind: 'connected' }] : [{ kind: 'stopped', reason: decision, error }],
  );
  expect(peer.connections).toHaveLength(retried ? 2 : 1);
  const outcome: unknown = await session.then(
    () => ({ connected: true }),
    (reason: unknown) => reason,
  );
  expect(outcome).toMatchObject(retried ? { connected: true } : error);
  await client.disconnect();
});

test.each(disconnects)('a DISCONNECT with %s (%i) ends the session with the decision %s', async (_name, reasonCode, decision) => {
  const peer = broker();
  const { client, events } = reconnecting(peer);
  const session = await client.session();
  peer.connections[0]?.deliver({ cmd: 'disconnect', reasonCode });
  await vi.advanceTimersByTimeAsync(0);
  const error = { code: 'ERR_MQTT_BROKER_DISCONNECT', fatal: true, reasonCode };
  await expect(session.publish('a', 'x')).rejects.toMatchObject(error);
  await vi.advanceTimersByTimeAsync(60_000);
  expect(events[1]).toMatchObject(
    decision === 'retry' ? { kind: 'retrying', error } : { kind: 'stopped', reason: decision, error },
  );
  expect(peer.connections).toHaveLength(decision === 'retry' ? 2 : 1);
  await client.disconnect();
});

test('the tables list every reason code the codec encodes', () => {
  const encodes = (packet: ReadonlyDeep<BrokerPacket>): boolean => {
    try {
      encodePacket(packet);
      return true;
    } catch {
      return false;
    }
  };
  const codes = Array.from({ length: 128 }, (_, index) => index + 128);
  expect(codes.filter((reasonCode) => encodes({ cmd: 'connack', sessionPresent: false, reasonCode }))).toEqual(
    refusals.map(([, reasonCode]) => reasonCode),
  );
  expect([0, ...codes].filter((reasonCode) => encodes({ cmd: 'disconnect', reasonCode }))).toEqual(
    disconnects.map(([, reasonCode]) => reasonCode),
  );
});

test.each([0x9c, 0x9d])(
  'a refused CONNACK with reason %i reports the other server and opens no connection to it',
  async (reasonCode) => {
    const peer = broker({ connack: () => undefined });
    const { client, events } = reconnecting(peer);
    const session = client.session();
    session.catch(() => {});
    await vi.advanceTimersByTimeAsync(0);
    peer.connections[0]?.deliver({ cmd: 'connack', sessionPresent: false, reasonCode, ...redirect });
    await expect(session).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode, ...redirect });
    await vi.advanceTimersByTimeAsync(60_000);
    expect(events).toMatchObject([{ kind: 'stopped', reason: 'refused', error: redirect }]);
    expect(peer.connections).toHaveLength(1);
  },
);

test.each([0x9c, 0x9d])(
  'a DISCONNECT with reason %i reports the other server and opens no connection to it',
  async (reasonCode) => {
    const peer = broker();
    const { client, events } = reconnecting(peer);
    await client.session();
    peer.connections[0]?.deliver({ cmd: 'disconnect', reasonCode, ...redirect });
    await vi.advanceTimersByTimeAsync(60_000);
    expect(events[1]).toMatchObject({ kind: 'stopped', reason: 'fatal', error: { reasonCode, ...redirect } });
    expect(peer.connections).toHaveLength(1);
  },
);

test('an error without broker details has no such keys', async () => {
  const peer = broker({ suback: () => 0x87 });
  const session = await createTransportClient(peer.transport, { clientId: 'plain' }).connect();
  const error: unknown = await session.subscribe('a').catch((reason: unknown) => reason);
  expect(error).toBeInstanceOf(MqttError);
  expect(keys(error)).toEqual(['name', 'code', 'fatal', 'reasonCode']);
  await session.disconnect();
});

test('the fatal copy of an error keeps the details of the broker', () => {
  const refused = new MqttError('ERR_MQTT_REFUSED', 'refused', { fatal: false, reasonCode: 0x97, ...redirect });
  expect(endingFailure(refused)).toMatchObject({ fatal: true, reasonCode: 0x97, ...redirect, cause: refused });
});

test('a refused SUBACK and a refused UNSUBACK carry the details of the broker', async () => {
  const peer = broker({ suback: () => undefined });
  const session = await createTransportClient(peer.transport, { clientId: 'subscriber' }).connect();
  const refused = { code: 'ERR_MQTT_REFUSED', fatal: false, reasonCode: 0x87, ...details };
  const subscribing = session.subscribe('a');
  peer.connections[0]?.deliver({ cmd: 'suback', messageId: 1, granted: [0x87], ...details });
  await expect(subscribing).rejects.toMatchObject(refused);
  const unsubscribing = session.unsubscribe('a');
  peer.connections[0]?.deliver({ cmd: 'unsuback', messageId: 2, granted: [0x87], ...details });
  await expect(unsubscribing).rejects.toMatchObject(refused);
  await session.disconnect();
});

test.each([
  ['PUBACK', 'puback', 1],
  ['PUBREC', 'pubrec', 2],
] as const)('each publication refused by %s carries its own details', async (_name, cmd, qos) => {
  const { session, connection } = await publisher();
  const first = session.publish('a', 'one', { qos });
  const second = session.publish('b', 'two', { qos });
  const third = session.publish('c', 'three', { qos });
  await settle();
  connection.deliver({ cmd, messageId: 2, reasonCode: 0x97, reasonString: 'second' });
  connection.deliver({ cmd, messageId: 1, reasonCode: 0x87, ...details });
  connection.deliver({ cmd, messageId: 3, reasonCode: 0x99 });
  await expect(first).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', fatal: false, reasonCode: 0x87, ...details });
  const error: unknown = await second.catch((reason: unknown) => reason);
  expect(error).toMatchObject({ reasonCode: 0x97, reasonString: 'second' });
  expect(error).not.toHaveProperty('userProperties');
  const plain: unknown = await third.catch((reason: unknown) => reason);
  expect(keys(plain)).toEqual(['name', 'code', 'fatal', 'reasonCode']);
  await session.disconnect();
});

test('a refusal whose PUBLISH write is pending keeps its details when the drain expires', async () => {
  const peer = exchangeBroker({ hold: ({ cmd }) => cmd === 'publish' });
  const session = await createTransportClient(peer.transport, { clientId: 'held' }).connect();
  const refused = session.publish('a', 'one', { qos: 1 });
  refused.catch(() => {});
  await settle();
  peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0x97, ...details });
  const closing = session.disconnect({ drainTimeoutMs: 5 });
  closing.catch(() => {});
  await vi.advanceTimersByTimeAsync(60_000);
  await expect(refused).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x97, ...details });
});

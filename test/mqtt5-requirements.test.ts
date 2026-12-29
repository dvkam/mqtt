import { expect, test } from 'vitest';
import { encodePacket } from '../src/codec.js';
import {
  type ByteInbound,
  type ByteTransport,
  type ReadonlyBytes,
  createSessionState,
  createTransportClient,
} from '../src/portableClient.js';
import { acknowledge, exchangeBroker, settle } from './experiments/exchange-broker.js';

for (const { flags, options, fields } of [
  { flags: 0x02, options: {}, fields: [] },
  { flags: 0x82, options: { username: 'é' }, fields: [0, 2, 0xc3, 0xa9] },
  { flags: 0x42, options: { password: Uint8Array.of(0xff) }, fields: [0, 1, 0xff] },
  { flags: 0xc2, options: { username: '', password: new Uint8Array() }, fields: [0, 0, 0, 0] },
]) {
  test('CONNECT flags ' + String(flags) + ' distinguish absent credentials from empty ones', () => {
    const bytes = encodePacket({ cmd: 'connect', clientId: 'c', ...options });
    expect([...bytes]).toEqual([0x10, 14 + fields.length, 0, 4, 77, 81, 84, 84, 5, flags, 0, 0, 0, 0, 1, 99, ...fields]);
  });
}

test.each(['a\u0000b', '\ud800'])('CONNECT rejects %j in either the User Name or the Will Topic', (value) => {
  const connect = { cmd: 'connect', clientId: 'c' } as const;
  expect(() => encodePacket({ ...connect, username: value })).toThrow('Invalid MQTT UTF-8 string');
  expect(() => encodePacket({ ...connect, will: { topic: value, payload: new Uint8Array() } })).toThrow('Invalid MQTT Will topic');
});

test('CONNECT includes the zero length of an empty Client Identifier before the User Name', () => {
  const bytes = encodePacket({ cmd: 'connect', clientId: '', username: 'a' });
  expect([...bytes]).toEqual([0x10, 16, 0, 4, 77, 81, 84, 84, 5, 0x82, 0, 0, 0, 0, 0, 0, 1, 97]);
});

test('a client PUBLISH leaves out Subscription Identifiers even when the caller passes them', async () => {
  const peer = exchangeBroker();
  const client = await createTransportClient(peer.transport, { clientId: 'sender' }).connect();
  const options = { retain: false, subscriptionIdentifier: 1, subscriptionIdentifiers: [1, 2] };
  await client.publish('t', 'x', options);
  expect(peer.connection(0).frames).toEqual([[0x30, 5, 0, 1, 0x74, 0, 0x78]]);
  await client.disconnect();
});

test('resuming a session does not restore a Topic Alias from the previous connection', async () => {
  const bound = [0x30, 6, 0, 0, 3, 0x23, 0, 1];
  let resumed = false;
  const transport: ByteTransport = {
    name: 'Topic Alias broker',
    async open({ bytes }: Readonly<ByteInbound>) {
      return Promise.resolve({
        bufferedBytes: 0,
        async write(packet: ReadonlyBytes) {
          await Promise.resolve();
          if (packet[0] === 0x10) bytes(Uint8Array.of(0x20, 3, resumed ? 1 : 0, 0, 0));
          if (packet[0] !== 0xc0) return;
          // Bind t to alias 1 on the first connection only, then use that alias without a topic on both.
          if (!resumed) bytes(Uint8Array.of(0x30, 7, 0, 1, 0x74, 3, 0x23, 0, 1));
          bytes(Uint8Array.of(...bound, 0xd0, 0));
        },
        async close() {},
      });
    },
  };
  const topics: string[] = [];
  const options = {
    clientId: 'aliases',
    sessionState: createSessionState(),
    sessionExpiryInterval: 60,
    inboundTopicAliasMaximum: 1,
    onMessage({ topic }: Readonly<{ topic: string }>) {
      topics.push(topic);
    },
  };
  const first = await createTransportClient(transport, options).connect();
  await first.ping();
  expect(topics).toEqual(['t', 't']);
  await first.disconnect();

  resumed = true;
  const second = await createTransportClient(transport, { ...options, cleanStart: false }).connect();
  expect(second.connection.sessionPresent).toBe(true);
  await expect(second.ping()).rejects.toMatchObject({ reasonCode: 0x82 });
  expect(topics).toEqual(['t', 't']);
});

test('a zero send quota still allows a ping, a subscription and the acknowledgments of both peers', async () => {
  const peer = exchangeBroker({ connack: () => ({ receiveMaximum: 1 }) });
  const session = await createTransportClient(peer.transport, { clientId: 'quota', onMessage() {} }).connect();
  const remote = peer.connection(0);
  const first = session.publish('a', '1', { qos: 2 });
  const second = session.publish('b', '2', { qos: 1 });
  await settle();
  await session.ping();
  await session.subscribe('t');
  remote.deliver({ cmd: 'publish', topic: 't', payload: 'v', qos: 1, messageId: 7 });
  await settle();
  remote.deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  expect(peer.sent(0)).toEqual(['publish a qos 2 id 1', 'pingreq', 'subscribe', 'puback 7', 'pubrel 1']);
  remote.deliver({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 });
  await first;
  await settle();
  expect(peer.sent(0).at(-1)).toBe('publish b qos 1 id 3');
  remote.deliver({ cmd: 'puback', messageId: 3, reasonCode: 0 });
  await second;
  await session.disconnect();
});

test('a zero Message Expiry Interval does not end a QoS 2 exchange after its first write', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index === 2 }),
    answer: (packet, index) => (index === 2 ? acknowledge(packet) : undefined),
  });
  const options = { clientId: 'expiry', sessionState: createSessionState(), sessionExpiryInterval: 60 };
  const first = await createTransportClient(peer.transport, options).connect();
  const lost = first.publish('t', 'x', { qos: 2, messageExpiryInterval: 0 });
  await settle();
  expect(peer.connection(0).packets.at(-1)).toMatchObject({ cmd: 'publish', messageExpiryInterval: 0 });
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  await settle();
  expect(peer.sent(1)).toEqual(['publish t qos 2 id 1 dup', 'pubrel 1']);
  expect(options.sessionState.inFlight).toEqual([]);
  await second.disconnect();
});

test('a QoS 2 receiver finishes the exchange even with zero Message Expiry Interval', async () => {
  const peer = exchangeBroker({ connack: () => ({ maximumPacketSize: 4 }) });
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    onMessage() {},
  }).connect();
  const remote = peer.connection(0);
  // The broker sends a QoS 2 PUBLISH on t, identifier 7, with just the Message Expiry Interval property.
  remote.deliverBytes([0x34, 11, 0, 1, 0x74, 0, 7, 5, 2, 0, 0, 0, 0]);
  await settle();
  expect(remote.frames).toEqual([[0x50, 2, 0, 7]]);
  remote.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  remote.deliver({ cmd: 'publish', topic: 't', payload: 'v', qos: 1, messageId: 9 });
  await settle();
  remote.deliver({ cmd: 'pubrec', messageId: 10, reasonCode: 0 });
  await settle();
  await session.disconnect();
  expect(remote.frames).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x40, 2, 0, 9],
    [0x62, 2, 0, 10],
    [0xe0, 0],
  ]);
});

test('the client sends both empty credentials in CONNECT', async () => {
  const peer = exchangeBroker();
  const client = await createTransportClient(peer.transport, { clientId: 'c', username: '', password: new Uint8Array() }).connect();
  expect(peer.connection(0).packets[0]).toMatchObject({ cmd: 'connect', username: '', password: new Uint8Array() });
  await client.disconnect();
});

test('a Session Expiry Interval from the broker in DISCONNECT is a protocol error', async () => {
  const peer = exchangeBroker();
  const client = await createTransportClient(peer.transport, { clientId: 'c' }).connect();
  const remote = peer.connection(0);
  remote.deliverBytes([0xe0, 7, 0, 5, 0x11, 0, 0, 0, 0]);
  await settle();
  expect(remote.frames).toEqual([[0xe0, 1, 0x82]]);
  expect(remote.closes).toEqual([true]);
  await expect(client.ping()).rejects.toMatchObject({ reasonCode: 0x82 });
});

test.each([1, 2] as const)('a granted QoS %i subscription can receive above the broker Maximum QoS', async (qos) => {
  const peer = exchangeBroker({ connack: () => ({ maximumQoS: 0 }) });
  const received: string[] = [];
  const client = await createTransportClient(peer.transport, {
    clientId: 'c',
    onMessage({ topic }: Readonly<{ topic: string }>) {
      received.push(topic);
    },
  }).connect();
  await client.subscribe('t', { qos });
  peer.connection(0).deliver({ cmd: 'publish', topic: 't', payload: 'v', qos, messageId: 7 });
  await settle();
  expect(received).toEqual(['t']);
  expect(peer.sent(0)).toEqual(['subscribe', qos === 1 ? 'puback 7' : 'pubrec 7']);
  await expect(client.publish('t', 'v', { qos })).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  await client.disconnect();
});

test('a pending request counts until SUBACK lowers its QoS, even in one read', async () => {
  const peer = exchangeBroker({ connack: () => ({ maximumQoS: 0 }), withholdSuback: () => true });
  const client = await createTransportClient(peer.transport, { clientId: 'c', onMessage() {} }).connect();
  const subscribing = client.subscribe('t', { qos: 2 });
  const result = Promise.allSettled([subscribing]);
  const remote = peer.connection(0);
  await settle();
  remote.deliver({ cmd: 'publish', topic: 't', payload: 'v', qos: 2, messageId: 7 });
  await settle();
  expect(peer.sent(0)).toEqual(['subscribe', 'pubrec 7']);
  remote.deliverBytes([0x90, 4, 0, 1, 0, 1, 0x34, 6, 0, 1, 0x74, 0, 8, 0]);
  await result;
  await settle();
  expect(remote.frames.at(-1)).toEqual([0xe0, 1, 0x9b]);
});

test('the delivery QoS follows Session Present before a PUBLISH in the same read', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ maximumQoS: 0, sessionPresent: index === 2 }),
    answer: ({ cmd }, index) =>
      cmd === 'connect' && index > 1 ? [{ cmd: 'publish', topic: 't', qos: 1, messageId: 7, payload: 'v' }] : undefined,
  });
  const options = { clientId: 'c', sessionExpiryInterval: 60, sessionState: createSessionState(), onMessage() {} };
  const first = await createTransportClient(peer.transport, options).connect();
  await first.subscribe('t', { qos: 1 });
  await first.disconnect();
  const resume = async () => createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  const second = await resume();
  await settle();
  expect(peer.sent(1)).toEqual(['puback 7']);
  await second.disconnect();
  await expect(resume()).rejects.toMatchObject({ reasonCode: 0x9b });
  await settle();
  expect(peer.connection(2).frames).toEqual([[0xe0, 1, 0x9b]]);
});

import { parser, type IPublishPacket, type Packet } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { encodePacket, type BrokerPacket } from '../src/codec.js';
import { createTcpClient } from '../src/index.js';
import { createSessionState, createTransportClient, type ByteInbound, type ByteTransport } from '../src/portableClient.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { startTcpPacketPeer } from './experiments/tcp-packet-peer.js';
import { startWebSocketPacketPeer } from './experiments/websocket-packet-peer.js';

const topic = 'sites/example/sensor/temperature';
const other = 'sites/example/sensor/humidity';
type Publish = ReadonlyDeep<IPublishPacket>;
type Connack = Extract<BrokerPacket, { cmd: 'connack' }>;

function broker(
  connack: (index: number) => Readonly<Partial<Pick<Connack, 'topicAliasMaximum' | 'maximumPacketSize' | 'sessionPresent'>>>,
  acknowledge = (index: number) => index > 0,
  frameOverhead?: (length: number) => number,
) {
  const connections: {
    readonly publish: Publish[];
    readonly frames: ReadonlyBytes[];
    readonly packets: ReadonlyDeep<Packet>[];
    end(): void;
  }[] = [];
  let pendingWrite: (() => Promise<void>) | undefined;
  let buffered = 0;
  const transport: ByteTransport = {
    name: 'alias peer',
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture is a ByteTransport, and calls inbound.end to end a connection before testing its replacement. A read-only parameter would be false.
    async open(inbound: ByteInbound) {
      const index = connections.length;
      const captured: (typeof connections)[number] = {
        publish: [],
        frames: [],
        packets: [],
        end: () => {
          inbound.end();
        },
      };
      connections.push(captured);
      const decoder = parser({ protocolVersion: 5 });
      decoder.on('error', (error: Readonly<Error>) => {
        throw new Error(error.message);
      });
      decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
        captured.packets.push(packet);
        let response: Readonly<BrokerPacket> | undefined;
        switch (packet.cmd) {
          case 'connect':
            response = { cmd: 'connack', sessionPresent: false, reasonCode: 0, ...connack(index) };
            break;
          case 'publish':
            captured.publish.push(packet);
            if (!acknowledge(index) || packet.messageId === undefined) break;
            if (packet.qos === 1) response = { cmd: 'puback', messageId: packet.messageId, reasonCode: 0 };
            if (packet.qos === 2) response = { cmd: 'pubrec', messageId: packet.messageId, reasonCode: 0 };
            break;
          case 'pubrel':
            if (index > 0 && packet.messageId !== undefined) {
              response = { cmd: 'pubcomp', messageId: packet.messageId, reasonCode: 0 };
            }
            break;
          case 'auth':
          case 'connack':
          case 'disconnect':
          case 'pingreq':
          case 'pingresp':
          case 'puback':
          case 'pubcomp':
          case 'pubrec':
          case 'suback':
          case 'subscribe':
          case 'unsuback':
          case 'unsubscribe':
            break;
        }
        if (response !== undefined) inbound.bytes(encodePacket(response));
      });
      return Promise.resolve({
        frameOverhead,
        get bufferedBytes() {
          return buffered;
        },
        async write(bytes: ReadonlyBytes) {
          const isPublish = (bytes[0] ?? 0) >> 4 === 3;
          if (isPublish) captured.frames.push(bytes);
          decoder.parse(Buffer.from(bytes));
          if (isPublish && pendingWrite !== undefined) {
            const hold = pendingWrite;
            pendingWrite = undefined;
            await hold();
          }
        },
        async close() {},
      });
    },
  };
  return {
    transport,
    connection(index: number) {
      const connection = connections[index];
      if (connection === undefined) throw new Error('Expected a connection');
      return connection;
    },
    holdWrite(hold: () => Promise<void>) {
      pendingWrite = hold;
    },
    bufferedBytes(bytes: number) {
      buffered = bytes;
    },
  };
}

function names(packets: readonly Publish[]) {
  return packets.map((packet) => [packet.topic, packet.properties?.topicAlias]);
}

test.each([
  { cap: undefined, max: 10, first: undefined, second: undefined },
  { cap: 0, max: 10, first: undefined, second: undefined },
  { cap: 4, max: undefined, first: undefined, second: undefined },
  { cap: 4, max: 0, first: undefined, second: undefined },
  { cap: 4, max: 1, first: 1, second: undefined },
  { cap: 1, max: 4, first: 1, second: undefined },
  { cap: 2, max: 4, first: 1, second: 2 },
] as const)(
  'negotiates cap $cap against broker maximum $max without advertising inbound aliases',
  async ({ cap, max, first, second }) => {
    const peer = broker(() => ({ topicAliasMaximum: max }));
    const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: cap }).connect();
    for (const name of ['short', 'short', topic, other, topic, other]) await client.publish(name, 'payload');
    const { packets, publish } = peer.connection(0);
    const connect = packets[0];
    expect(connect?.cmd).toBe('connect');
    if (connect?.cmd !== 'connect') throw new Error('Expected CONNECT');
    expect(connect.properties?.topicAliasMaximum).toBeUndefined();
    expect(names(publish)).toEqual([
      ['short', undefined],
      ['short', undefined],
      [topic, first],
      [other, second],
      [first === undefined ? topic : '', first],
      [second === undefined ? other : '', second],
    ]);
    await client.disconnect();
  },
);

test.each([-1, 65_536, 1.5, Number.NaN])('rejects outbound alias cap %s before opening', async (cap) => {
  const peer = broker(() => ({}));
  const open = vi.spyOn(peer.transport, 'open');
  await expect(
    createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: cap }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(open).not.toHaveBeenCalled();
});

test('does not send an alias alone until its own binding write settles', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const held = Promise.withResolvers<void>();
  peer.holdWrite(async () => {
    await held.promise;
  });
  const binding = client.publish(topic, 'first');
  await client.publish(topic, 'second');
  await client.publish(topic, 'third');
  held.resolve();
  await binding;
  await client.publish(topic, 'fourth');
  expect(names(peer.connection(0).publish)).toEqual([
    [topic, 1],
    [topic, undefined],
    [topic, undefined],
    ['', 1],
  ]);
  await client.disconnect();
});

test('releases a binding refused by the native write budget and charges the compact frame', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, {
    clientId: 'alias',
    outboundTopicAliasMaximum: 1,
    maxBufferedBytes: 100,
    reservedControlBytes: 0,
  }).connect();
  peer.bufferedBytes(100);
  await expect(client.publish(topic, 'first')).rejects.toThrow('write budget exceeded');
  peer.bufferedBytes(0);
  await client.publish(other, 'second');
  peer.bufferedBytes(85);
  await client.publish(other, 'third');
  expect(names(peer.connection(0).publish)).toEqual([
    [other, 1],
    ['', 1],
  ]);
  await client.disconnect();
});

test.each([
  { cap: 0, alias: undefined, lastTopic: topic },
  { cap: 1, alias: 1, lastTopic: '' },
] as const)('charges frame overhead and preserves the control reserve with alias cap $cap', async ({ cap, alias, lastTopic }) => {
  const overhead = (length: number) => (length < 16 ? 4 : 8);
  const peer = broker(
    () => ({ topicAliasMaximum: 1 }),
    () => true,
    overhead,
  );
  const maxBufferedBytes = 100;
  const reservedControlBytes = 16;
  const limit = maxBufferedBytes - reservedControlBytes;
  const fitsExactly = (length: number) => limit - length - overhead(length);
  const client = await createTransportClient(peer.transport, {
    clientId: 'budget',
    outboundTopicAliasMaximum: cap,
    maxBufferedBytes,
    reservedControlBytes,
  }).connect();
  const { frames, publish, packets } = peer.connection(0);
  const payload = Buffer.from('x');
  const send = async () => client.publish(topic, payload, { qos: 1 });
  const plain = encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId: 1 }).length;

  // A new binding needs three more bytes than a plain topic. Falling back must leave the alias free.
  peer.bufferedBytes(fitsExactly(plain));
  await send();
  expect(names(publish)).toEqual([[topic, undefined]]);
  peer.bufferedBytes(0);
  await send();

  const length = cap === 0 ? plain : plain - Buffer.byteLength(topic) + 3;
  peer.bufferedBytes(fitsExactly(length) + 1);
  await expect(send()).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  expect(frames).toHaveLength(2);
  peer.bufferedBytes(fitsExactly(length));
  await send();
  expect(frames[2]?.length).toBe(length);
  expect(names(publish)).toEqual([
    [topic, undefined],
    [topic, alias],
    [lastTopic, alias],
  ]);

  peer.bufferedBytes(limit);
  await client.disconnect();
  expect(packets.at(-1)?.cmd).toBe('disconnect');
});

test.each([127, 16_383])('encodes canonical Remaining Length widths around %s', async (remaining) => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const unicodeTopic = '温度温度';
  const payload = new Uint8Array(remaining - 3 - Buffer.byteLength(unicodeTopic)).fill(7);
  await client.publish(unicodeTopic, payload);
  await client.publish(unicodeTopic, payload);
  const { frames, publish } = peer.connection(0);
  expect(names(publish)).toEqual([
    [unicodeTopic, 1],
    ['', 1],
  ]);
  expect(frames[0]?.length).toBe(remaining + 3 + (remaining === 127 ? 3 : 4));
  expect(frames[1]?.length).toBe(remaining - 9 + (remaining === 127 ? 2 : 3));
  expect(publish.map((packet) => packet.payload)).toEqual([Buffer.from(payload), Buffer.from(payload)]);
  await client.disconnect();
});

test('preserves properties and payload across a Property Length width change', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const contentType = 'x'.repeat(122);
  await client.publish(topic, 'first', { contentType });
  await client.publish(topic, 'second', { contentType, retain: true });
  const { publish, frames } = peer.connection(0);
  expect(names(publish)).toEqual([
    [topic, 1],
    ['', 1],
  ]);
  expect(publish.map((packet) => packet.properties?.contentType)).toEqual([contentType, contentType]);
  expect(publish.map((packet) => [packet.retain, packet.payload.toString()])).toEqual([
    [false, 'first'],
    [true, 'second'],
  ]);
  const original = encodePacket({ cmd: 'publish', topic, payload: Buffer.from('first'), contentType });
  expect(frames[0]?.length).toBe(original.length + 4);
  await client.disconnect();
});

test('falls back when adding a binding would exceed the broker Maximum Packet Size', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1, maximumPacketSize: 132 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const payload = new Uint8Array(127 - 3 - Buffer.byteLength(topic));
  await client.publish(topic, payload);
  await client.publish(topic, 'short');
  await client.publish(topic, payload);
  const { frames, publish } = peer.connection(0);
  expect(names(publish)).toEqual([
    [topic, undefined],
    [topic, 1],
    ['', 1],
  ]);
  expect(frames[0]?.length).toBe(129);
  expect(publish[2]?.payload).toEqual(Buffer.from(payload));
  await client.disconnect();
});

test('replays a stored PUBLISH when only the alias binding exceeds the native write budget', async () => {
  const peer = broker((index) => ({ topicAliasMaximum: 1, sessionPresent: index > 0 }));
  const payload = Buffer.from('in flight');
  const budget = encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId: 1, dup: true }).length;
  const options = {
    clientId: 'alias',
    cleanStart: false,
    sessionExpiryInterval: 60,
    sessionState: createSessionState(),
    outboundTopicAliasMaximum: 1,
    reservedControlBytes: 0,
  };
  const first = await createTransportClient(peer.transport, options).connect();
  const retired = first.publish(topic, payload, { qos: 1 }).catch((error: unknown) => error);
  const old = peer.connection(0);
  await vi.waitFor(() => {
    expect(names(old.publish)).toEqual([[topic, 1]]);
  });
  old.end();
  expect(await retired).toBeInstanceOf(Error);

  const next = await createTransportClient(peer.transport, { ...options, maxBufferedBytes: budget }).connect();
  const resumed = peer.connection(1);
  await vi.waitFor(() => {
    expect(names(resumed.publish)).toEqual([[topic, undefined]]);
  });
  expect(resumed.publish[0]).toMatchObject({ qos: 1, dup: true, messageId: old.publish[0]?.messageId, payload });
  await next.disconnect();
});

test.each([
  { qos: 1, nextMaximum: 1, firstReceived: false },
  { qos: 2, nextMaximum: 1, firstReceived: false },
  { qos: 2, nextMaximum: 0, firstReceived: false },
  { qos: 2, nextMaximum: 1, firstReceived: true },
] as const)(
  'resumes QoS $qos at maximum $nextMaximum without carrying an alias across connections (PUBREC sent: $firstReceived)',
  async ({ qos, nextMaximum, firstReceived }) => {
    const peer = broker(
      (index) => ({ topicAliasMaximum: index === 0 ? 1 : nextMaximum, sessionPresent: index > 0 }),
      (index) => index > 0 || firstReceived,
    );
    const options = {
      clientId: 'alias',
      cleanStart: false,
      sessionExpiryInterval: 60,
      sessionState: createSessionState(),
      outboundTopicAliasMaximum: 1,
    };
    const first = await createTransportClient(peer.transport, options).connect();
    await first.publish(topic, 'bind');
    const retired = first.publish(topic, 'in flight', { qos }).catch((error: unknown) => error);
    const old = peer.connection(0);
    await vi.waitFor(
      () => {
        expect(names(old.publish)).toEqual([
          [topic, 1],
          ['', 1],
        ]);
        expect(old.packets.some((packet) => packet.cmd === 'pubrel')).toBe(firstReceived);
      },
      { interval: 1 },
    );
    old.end();
    expect(await retired).toBeInstanceOf(Error);
    const next = await createTransportClient(peer.transport, options).connect();
    await next.publish(topic, 'after reconnect');
    const { publish, packets } = peer.connection(1);
    expect(packets.map((packet) => packet.cmd)).toEqual(
      firstReceived
        ? ['connect', 'pubrel', 'publish']
        : qos === 1
          ? ['connect', 'publish', 'publish']
          : ['connect', 'publish', 'pubrel', 'publish'],
    );
    expect(names(publish)).toEqual(
      firstReceived
        ? [[topic, 1]]
        : nextMaximum > 0
          ? [
              [topic, 1],
              ['', 1],
            ]
          : [
              [topic, undefined],
              [topic, undefined],
            ],
    );
    expect(publish[0]).toMatchObject(
      firstReceived
        ? { qos: 0, dup: false, payload: Buffer.from('after reconnect') }
        : { qos, dup: true, messageId: old.publish[1]?.messageId, payload: Buffer.from('in flight') },
    );
    await next.disconnect();
  },
);

test.each(['tcp', 'node-websocket', 'browser'])('%s sends the same binding and alias-only PUBLISH', async (adapter) => {
  const reply = Array.from(encodePacket({ cmd: 'connack', reasonCode: 0, sessionPresent: false, topicAliasMaximum: 1 }));
  const options = { clientId: 'alias', outboundTopicAliasMaximum: 1 };
  const peer = await (adapter === 'tcp'
    ? startTcpPacketPeer('fixed-connect', reply)
    : startWebSocketPacketPeer('fixed-connect', reply));
  const factory =
    'host' in peer
      ? createTcpClient({ host: peer.host, port: peer.port, ...options })
      : adapter === 'browser'
        ? createBrowserClient({ url: peer.url, ...options })
        : createWebSocketClient({ url: peer.url, ...options });
  try {
    const client = await factory.connect();
    await client.publish(topic, 'first');
    await client.publish(topic, 'second');
    await vi.waitFor(
      () => {
        expect(names(peer.publications)).toEqual([
          [topic, 1],
          ['', 1],
        ]);
      },
      { interval: 1 },
    );
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

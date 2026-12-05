import { setImmediate } from 'node:timers/promises';
import { generate, parser, type Packet } from 'mqtt-packet';
import { expect, test } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { encodePacket, PacketDecoder, type ClientPacket } from '../src/codec.js';
import { createTransportClient } from '../src/index.js';
import type { PublishMessage } from '../src/messageProperties.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import type { QosOneMessage } from '../src/session.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

const codec = { protocolVersion: 5 } as const;

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return { cmd: 'publish', qos: 1, messageId, dup: false, retain: false, topic: 'a', payload: Buffer.from('hello') };
}

function pubacks(sent: readonly ReadonlyDeep<ClientPacket>[]): number[] {
  const ids: number[] = [];
  for (const packet of sent) if (packet.cmd === 'puback') ids.push(packet.messageId);
  return ids;
}

/** A packet transport whose PUBACK writes stay pending until `acknowledgment` settles. */
async function peer(options: ReadonlyDeep<Partial<PortableOptions>>, acknowledgment?: Readonly<Promise<void>>) {
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const closes: Array<boolean | undefined> = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet);
      if (packet.cmd === 'connect') receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
      if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
      if (packet.cmd === 'puback') await acknowledgment;
    },
    listen(onPacket) {
      receive = onPacket;
      return () => {};
    },
    async close(force) {
      closes.push(force);
      await Promise.resolve();
    },
  };
  const client = await connectPortable(transport, { clientId: 'receive-maximum', ...options });
  return { client, receive, sent, closes };
}

/** A byte transport that answers CONNECT with one chunk holding CONNACK and `publications` QoS 1 PUBLISH packets. */
function chunkPeer(publications: number) {
  const decoder = parser(codec);
  const received: ReadonlyDeep<Packet>[] = [];
  let inbound: Readonly<ByteInbound> | undefined;
  let opens = 0;
  const closes: boolean[] = [];
  decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
    received.push(packet);
    if (packet.cmd !== 'connect') return;
    const packets: Buffer[] = [generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, codec)];
    for (let messageId = 1; messageId <= publications; messageId++)
      packets.push(generate({ cmd: 'publish', qos: 1, messageId, dup: false, retain: false, topic: 'a', payload: 'x' }, codec));
    const chunk = Buffer.concat(packets);
    void setImmediate().then(() => inbound?.bytes(chunk));
  });
  const transport: ByteTransport = {
    name: 'Memory',
    async open(next: Readonly<ByteInbound>) {
      opens++;
      inbound = next;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          decoder.parse(Buffer.from(bytes));
          return Promise.resolve();
        },
        async close(force: boolean) {
          closes.push(force);
          return Promise.resolve();
        },
      });
    },
  };
  return { transport, received, opens: () => opens, closes };
}

test.each([
  { name: 'zero', options: { receiveMaximum: 0 }, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: '65,536', options: { receiveMaximum: 65_536 }, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'a fraction', options: { receiveMaximum: 1.5 }, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'NaN', options: { receiveMaximum: Number.NaN }, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'a string', options: { receiveMaximum: '2' }, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'no handler', options: { receiveMaximum: 1 }, message: 'MQTT receiveMaximum needs onQosOneMessage' },
  {
    name: 'a QoS 2 handler',
    options: { receiveMaximum: 2, onQosOneMessage() {}, onQosTwoMessage() {} },
    message: 'MQTT receiveMaximum above 1 does not support onQosTwoMessage',
  },
] as const)('rejects receiveMaximum with $name before opening the transport', async ({ options, message }) => {
  const { transport, opens } = chunkPeer(0);
  const values: Record<string, unknown> = options;
  const factory = createTransportClient(transport, { clientId: 'invalid-receive-maximum', ...values });
  await expect(factory.connect()).rejects.toMatchObject({ message, code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
  expect(opens()).toBe(0);
  let listened = false;
  const packets: PacketTransport = {
    async send() {},
    listen() {
      listened = true;
      return () => {};
    },
    async close() {},
  };
  await expect(connectPortable(packets, { clientId: 'invalid-receive-maximum', ...values })).rejects.toMatchObject({
    message,
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(listened).toBe(false);
});

test.each([1, 7, 65_535])('advertises receiveMaximum %i in CONNECT', async (receiveMaximum) => {
  const broker = await peer({ receiveMaximum, onQosOneMessage() {} });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
  await broker.client.disconnect();
});

test('accepts receiveMaximum 1 together with a QoS 2 handler', async () => {
  const broker = await peer({ receiveMaximum: 1, onQosOneMessage() {}, onQosTwoMessage() {} });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await broker.client.disconnect();
});

test('encodes the largest CONNECT Receive Maximum', () => {
  const bytes = encodePacket({ cmd: 'connect', clientId: 'a', receiveMaximum: 65_535 });
  expect(new PacketDecoder().push(bytes)).toEqual([
    { cmd: 'connect', clientId: 'a', cleanStart: true, keepAlive: 0, receiveMaximum: 65_535 },
  ]);
});

test('lets the broker fill the window, runs one handler at a time and acknowledges in arrival order', async () => {
  const handlers = [gate(), gate(), gate()];
  const started: number[] = [];
  let running = 0;
  let overlapping = false;
  const broker = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      started.push(message.messageId);
      running++;
      if (running > 1) overlapping = true;
      try {
        await handlers[started.length - 1]?.promise;
      } finally {
        running--;
      }
    },
  });
  broker.receive(publication(5));
  broker.receive(publication(3));
  broker.receive(publication(9));
  await broker.client.ping();
  expect(started).toEqual([5]);
  expect(pubacks(broker.sent)).toEqual([]);
  handlers[0]?.release();
  await setImmediate();
  expect(pubacks(broker.sent)).toEqual([5]);
  expect(started).toEqual([5, 3]);
  // The PUBACK of 5 freed one slot, so the broker may send one more.
  broker.receive(publication(1));
  handlers[1]?.release();
  handlers[2]?.release();
  await setImmediate();
  await setImmediate();
  expect(started).toEqual([5, 3, 9, 1]);
  expect(pubacks(broker.sent)).toEqual([5, 3, 9, 1]);
  expect(overlapping).toBe(false);
  await broker.client.disconnect();
});

test('a broker that exceeds the window gets DISCONNECT 0x93 and nothing more is delivered or acknowledged', async () => {
  const handler = gate();
  const started: number[] = [];
  const broker = await peer({
    receiveMaximum: 2,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      started.push(message.messageId);
      await handler.promise;
    },
  });
  try {
    broker.receive(publication(1));
    broker.receive(publication(2));
    await broker.client.ping();
    broker.receive(publication(3));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
    expect(broker.closes).toEqual([true]);
  } finally {
    handler.release();
  }
  await setImmediate();
  await setImmediate();
  expect(started).toEqual([1]);
  expect(pubacks(broker.sent)).toEqual([]);
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const write = gate();
  const started: number[] = [];
  const broker = await peer(
    {
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        started.push(message.messageId);
      },
    },
    write.promise,
  );
  broker.receive(publication(1));
  await setImmediate();
  expect(pubacks(broker.sent)).toEqual([1]);
  broker.receive(publication(2));
  broker.receive(publication(3));
  await broker.client.ping();
  expect(started).toEqual([1]);
  write.release();
  await setImmediate();
  await setImmediate();
  expect(started).toEqual([1, 2, 3]);
  expect(pubacks(broker.sent)).toEqual([1, 2, 3]);
  await broker.client.disconnect();
});

test('a window full of PUBACK writes still rejects one more publication', async () => {
  const write = gate();
  const broker = await peer({ receiveMaximum: 2, onQosOneMessage() {} }, write.promise);
  try {
    broker.receive(publication(1));
    await setImmediate();
    broker.receive(publication(2));
    broker.receive(publication(3));
    broker.receive(publication(4));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  } finally {
    write.release();
  }
  await setImmediate();
  expect(pubacks(broker.sent)).toEqual([1]);
});

test('disconnect drops queued publications and fences the running handler', async () => {
  const handler = gate();
  const started: number[] = [];
  const broker = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      started.push(message.messageId);
      await handler.promise;
    },
  });
  broker.receive(publication(1));
  broker.receive(publication(2));
  broker.receive(publication(3));
  await broker.client.disconnect();
  handler.release();
  await setImmediate();
  await setImmediate();
  expect(started).toEqual([1]);
  expect(pubacks(broker.sent)).toEqual([]);
});

function acknowledgedIds(received: readonly ReadonlyDeep<Packet>[]): number[] {
  return received.flatMap((packet: ReadonlyDeep<Packet>) =>
    packet.cmd === 'puback' && packet.messageId !== undefined ? [packet.messageId] : [],
  );
}

test('fills the window with publications in the chunk that carries CONNACK', async () => {
  const peerSide = chunkPeer(3);
  const delivered: number[] = [];
  const client = await createTransportClient(peerSide.transport, {
    clientId: 'coalesced-window',
    receiveMaximum: 3,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
    },
  }).connect();
  expect(peerSide.received[0]).toMatchObject({ cmd: 'connect', properties: { receiveMaximum: 3 } });
  await expect.poll(() => acknowledgedIds(peerSide.received)).toEqual([1, 2, 3]);
  expect(delivered).toEqual([1, 2, 3]);
  await client.disconnect();
});

test('rejects one publication beyond the window in the chunk that carries CONNACK', async () => {
  const peerSide = chunkPeer(4);
  const delivered: number[] = [];
  await expect(
    createTransportClient(peerSide.transport, {
      clientId: 'coalesced-window',
      receiveMaximum: 3,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await expect.poll(() => peerSide.closes).toEqual([true]);
  expect(peerSide.received.map((packet: ReadonlyDeep<Packet>) => packet.cmd)).toEqual(['connect', 'disconnect']);
  expect(peerSide.received[1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  await setImmediate();
  expect(delivered).toEqual([]);
});

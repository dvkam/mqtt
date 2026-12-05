import { setImmediate } from 'node:timers/promises';
import { expect, test } from 'vitest';
import type { ClientPacket } from '../src/codec.js';
import type { PublishMessage } from '../src/messageProperties.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import { createTransportClient } from '../src/portableClient.js';
import type { QosOneMessage } from '../src/session.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery } from './experiments/exchange-broker.js';

const noop = (): void => {};

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return { cmd: 'publish', qos: 1, messageId, dup: false, retain: false, topic: 'a', payload: Buffer.from('hello') };
}

function delivery(messageId: number): Delivery {
  return { cmd: 'publish', topic: 'a', payload: 'hi', qos: 1, messageId };
}

/** A scripted broker over the packet transport. Each PUBACK write settles when `acknowledgment` does. */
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
  const client = await connectPortable(transport, { clientId: 'window', ...options });
  const pubacks = (): number[] =>
    sent.flatMap((packet: ReadonlyDeep<ClientPacket>) => (packet.cmd === 'puback' ? [packet.messageId] : []));
  return { client, receive, sent, closes, pubacks };
}

const invalidValues = [0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY, '2', null] as const;

test.each(invalidValues)('rejects receiveMaximum %s before the transport opens', async (receiveMaximum) => {
  const peer = exchangeBroker();
  const options: unknown = { clientId: 'window', onQosOneMessage: noop, receiveMaximum };
  const factory: unknown = Reflect.apply(createTransportClient, undefined, [peer.transport, options]);
  if (typeof factory !== 'object' || factory === null || !('connect' in factory) || typeof factory.connect !== 'function')
    throw new Error('Expected a client factory');
  await expect(Reflect.apply(factory.connect, factory, [])).rejects.toMatchObject({
    name: 'MqttError',
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT receiveMaximum must be an integer from 1 to 65535',
  });
  expect(peer.connections).toEqual([]);
});

test.each([
  { name: 'without onQosOneMessage', options: { receiveMaximum: 1 }, message: 'MQTT receiveMaximum needs onQosOneMessage' },
  {
    name: 'without onQosOneMessage but with onMessage',
    options: { receiveMaximum: 4, onMessage: noop },
    message: 'MQTT receiveMaximum needs onQosOneMessage',
  },
  {
    name: 'above 1 with onQosTwoMessage',
    options: { receiveMaximum: 2, onQosOneMessage: noop, onQosTwoMessage: noop },
    message: 'MQTT receiveMaximum above 1 cannot be combined with onQosTwoMessage',
  },
])(
  'rejects receiveMaximum $name before the transport opens',
  async ({ options, message }: Readonly<{ options: Readonly<Record<string, unknown>>; message: string }>) => {
    const broker = exchangeBroker();
    await expect(createTransportClient(broker.transport, { clientId: 'window', ...options }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message,
    });
    expect(broker.connections).toEqual([]);
  },
);

test('the packet client rejects an invalid receiveMaximum before it listens or writes', async () => {
  let used = false;
  const transport: PacketTransport = {
    async send() {
      used = true;
      await Promise.resolve();
    },
    listen() {
      used = true;
      return () => {};
    },
    async close() {
      used = true;
      await Promise.resolve();
    },
  };
  await expect(connectPortable(transport, { clientId: 'window', receiveMaximum: 3 })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT receiveMaximum needs onQosOneMessage',
  });
  expect(used).toBe(false);
});

test.each([1, 2, 65_535])('advertises receiveMaximum %i in CONNECT', async (receiveMaximum) => {
  const broker = await peer({ onQosOneMessage: noop, receiveMaximum });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
  await broker.client.disconnect();
});

test('receiveMaximum 1 keeps working with onQosTwoMessage', async () => {
  const broker = await peer({ onQosOneMessage: noop, onQosTwoMessage: noop, receiveMaximum: 1 });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await broker.client.disconnect();
});

test('fills the window from the CONNACK chunk and acknowledges in arrival order with one handler at a time', async () => {
  const broker = exchangeBroker({
    connack: () => ({ receiveMaximum: 10 }),
    answer: ({ cmd }) => (cmd === 'connect' ? [delivery(5), delivery(3), delivery(9)] : undefined),
  });
  const delivered: number[] = [];
  let running = 0;
  let mostRunning = 0;
  const session = await createTransportClient(broker.transport, {
    clientId: 'window',
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      running++;
      mostRunning = Math.max(mostRunning, running);
      delivered.push(message.messageId);
      await setImmediate();
      running--;
    },
  }).connect();
  expect(broker.connection(0).packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 3 });
  await expect.poll(() => broker.sent(0)).toEqual(['puback 5', 'puback 3', 'puback 9']);
  expect(delivered).toEqual([5, 3, 9]);
  expect(mostRunning).toBe(1);
  await session.disconnect();
});

test('a publication beyond the window in the CONNACK chunk ends the session with DISCONNECT 0x93', async () => {
  const broker = exchangeBroker({
    answer: ({ cmd }) => (cmd === 'connect' ? [delivery(1), delivery(2), delivery(3)] : undefined),
  });
  const delivered: number[] = [];
  await expect(
    createTransportClient(broker.transport, {
      clientId: 'window',
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await settle();
  expect(broker.connection(0).frames).toEqual([[0xe0, 1, 0x93]]);
  expect(delivered).toEqual([]);
});

test('queues up to the window while the handler waits, then fences the queue after an excess publication', async () => {
  const held = gate();
  const delivered: number[] = [];
  const broker = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      await held.promise;
    },
  });
  try {
    broker.receive(publication(1));
    broker.receive(publication(2));
    broker.receive(publication(3));
    await expect(broker.client.ping()).resolves.toBeUndefined();
    expect(delivered).toEqual([1]);
    broker.receive(publication(4));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
    expect(broker.closes).toEqual([true]);
  } finally {
    held.release();
  }
  await setImmediate();
  await settle();
  expect(delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const write = gate();
  const delivered: number[] = [];
  const broker = await peer(
    {
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    },
    write.promise,
  );
  try {
    broker.receive(publication(1));
    broker.receive(publication(2));
    await setImmediate();
    expect(broker.pubacks()).toEqual([1]);
    broker.receive(publication(3));
    await expect(broker.client.ping()).resolves.toBeUndefined();
    expect(delivered).toEqual([1]);
    write.release();
    await expect.poll(() => broker.pubacks()).toEqual([1, 2, 3]);
    expect(delivered).toEqual([1, 2, 3]);
    await broker.client.disconnect();
  } finally {
    write.release();
  }
});

test('the window counts publications whose PUBACK write is pending as freed, and not more', async () => {
  const write = gate();
  const broker = await peer({ receiveMaximum: 2, onQosOneMessage: noop }, write.promise);
  try {
    broker.receive(publication(1));
    broker.receive(publication(2));
    await setImmediate();
    broker.receive(publication(3));
    broker.receive(publication(4));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    write.release();
    await setImmediate();
    await settle();
    expect(broker.pubacks()).toEqual([1]);
  } finally {
    write.release();
  }
});

test('a graceful disconnect drops queued publications and the running handler sends no PUBACK', async () => {
  const held = gate();
  const delivered: number[] = [];
  const broker = await peer({
    receiveMaximum: 4,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      await held.promise;
    },
  });
  broker.receive(publication(1));
  broker.receive(publication(2));
  broker.receive(publication(3));
  await setImmediate();
  await broker.client.disconnect();
  held.release();
  await setImmediate();
  await settle();
  expect(delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

test('a handler rejection ends the session and later queued publications are not delivered', async () => {
  const failure = new Error('handler failed');
  const delivered: number[] = [];
  const broker = await peer({
    receiveMaximum: 3,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      if (message.messageId === 2) throw failure;
    },
  });
  broker.receive(publication(1));
  broker.receive(publication(2));
  broker.receive(publication(3));
  await setImmediate();
  await expect(broker.client.ping()).rejects.toBe(failure);
  await settle();
  expect(delivered).toEqual([1, 2]);
  expect(broker.pubacks()).toEqual([1]);
});

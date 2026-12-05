import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test } from 'vitest';
import type { ClientPacket } from '../src/codec.js';
import type { PublishMessage } from '../src/messageProperties.js';
import type { QosOneMessage } from '../src/session.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import { createTransportClient } from '../src/index.js';
import type { ByteInbound } from '../src/byteTransport.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return { cmd: 'publish', qos: 1, messageId, dup: false, retain: false, topic: 'a', payload: Buffer.from('hello') };
}

type Delivery = Readonly<{ messageId: number }>;

/** A scripted broker. CONNACK arrives inside the CONNECT write, followed by `withConnack` QoS 1 publications. */
async function peer(
  options: ReadonlyDeep<Partial<PortableOptions>>,
  pubackWrite?: Readonly<Promise<void>>,
  withConnack: readonly number[] = [],
) {
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const closes: Array<boolean | undefined> = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet);
      if (packet.cmd === 'connect') {
        receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
        for (const id of withConnack) receive(publication(id));
      }
      if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
      if (packet.cmd === 'puback') await pubackWrite;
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
  const pubacks = () => sent.flatMap((packet: ReadonlyDeep<ClientPacket>) => (packet.cmd === 'puback' ? [packet.messageId] : []));
  return {
    client,
    receive: (id: number) => {
      receive(publication(id));
    },
    sent,
    closes,
    pubacks,
  };
}

/** A handler that holds each delivery until the test releases it, and records how many ran at once. */
function heldHandler() {
  const delivered: number[] = [];
  const holds: Array<() => void> = [];
  let running = 0;
  let mostRunning = 0;
  return {
    delivered,
    get mostRunning() {
      return mostRunning;
    },
    releaseNext() {
      holds.shift()?.();
    },
    async onQosOneMessage(message: Delivery) {
      running += 1;
      mostRunning = Math.max(mostRunning, running);
      delivered.push(message.messageId);
      const { promise, resolve } = Promise.withResolvers<void>();
      holds.push(resolve);
      try {
        await promise;
      } finally {
        running -= 1;
      }
    },
  };
}

test.each([2, 3, 65_535])('advertises receiveMaximum %i in CONNECT', async (receiveMaximum) => {
  const broker = await peer({ receiveMaximum, onQosOneMessage() {} });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
  await broker.client.disconnect();
});

test('keeps Receive Maximum 1 when the option is omitted or 1, also with a QoS 2 handler', async () => {
  for (const options of [
    { onQosOneMessage() {} },
    { receiveMaximum: 1, onQosOneMessage() {} },
    { receiveMaximum: 1, onQosOneMessage() {}, onQosTwoMessage() {} },
  ]) {
    const broker = await peer(options);
    expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
    await broker.client.disconnect();
  }
});

test.each<Readonly<{ name: string; options: Readonly<Record<string, unknown>> }>>([
  { name: 'zero', options: { receiveMaximum: 0, onQosOneMessage() {} } },
  { name: 'above 65535', options: { receiveMaximum: 65_536, onQosOneMessage() {} } },
  { name: 'a fraction', options: { receiveMaximum: 1.5, onQosOneMessage() {} } },
  { name: 'NaN', options: { receiveMaximum: Number.NaN, onQosOneMessage() {} } },
  { name: 'a string', options: { receiveMaximum: '2', onQosOneMessage() {} } },
  { name: 'null', options: { receiveMaximum: null, onQosOneMessage() {} } },
  { name: 'no QoS 1 handler', options: { receiveMaximum: 1 } },
  { name: 'only onMessage', options: { receiveMaximum: 4, onMessage() {} } },
  { name: 'a QoS 2 handler above 1', options: { receiveMaximum: 2, onQosOneMessage() {}, onQosTwoMessage() {} } },
])('rejects receiveMaximum with $name before the transport opens', async ({ options }) => {
  let opened = 0;
  const factory = createTransportClient(
    {
      name: 'scripted',
      async open() {
        opened += 1;
        await Promise.resolve();
        throw new Error('The transport must not open');
      },
    },
    { clientId: 'invalid', ...options },
  );
  await expect(factory.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(opened).toBe(0);
});

test('rejects an invalid receiveMaximum in connectPortable before CONNECT', async () => {
  const sent: string[] = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet.cmd);
      await Promise.resolve();
    },
    listen() {
      return () => {};
    },
    async close() {},
  };
  await expect(connectPortable(transport, { clientId: 'invalid', receiveMaximum: 0, onQosOneMessage() {} })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(sent).toEqual([]);
});

test('fills the window one handler at a time and sends PUBACKs in arrival order', async () => {
  const handler = heldHandler();
  const broker = await peer({ receiveMaximum: 3, onQosOneMessage: handler.onQosOneMessage.bind(handler) });
  broker.receive(5);
  broker.receive(3);
  broker.receive(9);
  await broker.client.ping();
  expect(handler.delivered).toEqual([5]);
  expect(broker.pubacks()).toEqual([]);
  for (let index = 0; index < 3; index += 1) {
    handler.releaseNext();
    await setImmediate();
  }
  expect(handler.delivered).toEqual([5, 3, 9]);
  expect(broker.pubacks()).toEqual([5, 3, 9]);
  expect(handler.mostRunning).toBe(1);
  expect(broker.closes).toEqual([]);
  await broker.client.disconnect();
});

test('takes a full window that arrives with CONNACK', async () => {
  const delivered: number[] = [];
  const broker = await peer(
    {
      receiveMaximum: 4,
      onQosOneMessage(message: Delivery) {
        delivered.push(message.messageId);
      },
    },
    undefined,
    [1, 2, 3, 4],
  );
  await setImmediate();
  expect(delivered).toEqual([1, 2, 3, 4]);
  expect(broker.pubacks()).toEqual([1, 2, 3, 4]);
  await broker.client.disconnect();
});

test('takes a full window in the byte chunk that carries CONNACK', async () => {
  const window = 5;
  const delivered: number[] = [];
  const written: Array<Readonly<{ type: number; messageId: number }>> = [];
  let inbound: ByteInbound | undefined;
  const chunk = Buffer.concat([
    generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, { protocolVersion: 5 }),
    ...Array.from({ length: window }, (_, index) =>
      generate(
        { cmd: 'publish', topic: 'a', payload: Buffer.from('hello'), qos: 1, messageId: index + 1, dup: false, retain: false },
        { protocolVersion: 5 },
      ),
    ),
  ]);
  const factory = createTransportClient(
    {
      name: 'scripted',
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture keeps `peer` and calls `bytes` on it, which hands input to the session. A read-only parameter type would be false.
      async open(peer: ByteInbound) {
        inbound = peer;
        await Promise.resolve();
        return {
          bufferedBytes: 0,
          async write(bytes: ReadonlyBytes) {
            written.push({ type: bytes[0] ?? 0, messageId: bytes.length < 4 ? 0 : Buffer.from(bytes).readUInt16BE(2) });
            if (bytes[0] === 0x10) inbound?.bytes(chunk);
            await Promise.resolve();
          },
          async close() {},
        };
      },
    },
    {
      clientId: 'chunk',
      receiveMaximum: window,
      onQosOneMessage(message: Delivery) {
        delivered.push(message.messageId);
      },
    },
  );
  const client = await factory.connect();
  await setImmediate();
  expect(delivered).toEqual([1, 2, 3, 4, 5]);
  const pubacks = written.flatMap(({ type, messageId }) => (type === 0x40 ? [messageId] : []));
  expect(pubacks).toEqual([1, 2, 3, 4, 5]);
  expect(written.some(({ type }) => type === 0xe0)).toBe(false);
  await client.disconnect();
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const write = gate();
  const handler = heldHandler();
  const broker = await peer({ receiveMaximum: 2, onQosOneMessage: handler.onQosOneMessage.bind(handler) }, write.promise);
  try {
    broker.receive(1);
    broker.receive(2);
    await setImmediate();
    handler.releaseNext();
    await setImmediate();
    expect(broker.pubacks()).toEqual([1]);
    // PUBACK 1 is submitted, so 2 and 3 fill the window although the write of PUBACK 1 is pending.
    broker.receive(3);
    await broker.client.ping();
    expect(broker.closes).toEqual([]);
    expect(handler.delivered).toEqual([1]);
    write.release();
    await setImmediate();
    expect(handler.delivered).toEqual([1, 2]);
    broker.receive(4);
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  } finally {
    write.release();
  }
});

test('a broker that exceeds the window gets DISCONNECT 0x93 and nothing after it', async () => {
  const handler = heldHandler();
  const broker = await peer({ receiveMaximum: 3, onQosOneMessage: handler.onQosOneMessage.bind(handler) });
  for (const id of [1, 2, 3, 4]) broker.receive(id);
  await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  expect(broker.closes).toEqual([true]);
  const sentAtTermination = broker.sent.length;
  for (let index = 0; index < 4; index += 1) {
    handler.releaseNext();
    await setImmediate();
  }
  expect(handler.delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
  expect(broker.sent).toHaveLength(sentAtTermination);
});

test('a window exceeded with CONNACK ends the attempt with DISCONNECT 0x93', async () => {
  const delivered: number[] = [];
  await expect(
    peer(
      {
        receiveMaximum: 2,
        onQosOneMessage(message: Delivery) {
          delivered.push(message.messageId);
        },
      },
      undefined,
      [1, 2, 3],
    ),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await setImmediate();
  expect(delivered).toEqual([]);
});

test('graceful disconnect discards queued publications and fences the running handler', async () => {
  const handler = heldHandler();
  const broker = await peer({ receiveMaximum: 4, onQosOneMessage: handler.onQosOneMessage.bind(handler) });
  for (const id of [1, 2, 3]) broker.receive(id);
  await setImmediate();
  await broker.client.disconnect();
  for (let index = 0; index < 3; index += 1) {
    handler.releaseNext();
    await setImmediate();
  }
  expect(handler.delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
  expect(broker.sent.map((packet: ReadonlyDeep<ClientPacket>) => packet.cmd)).toEqual(['connect', 'disconnect']);
});

test('a handler failure ends the session without delivering the queued publications', async () => {
  const failure = new Error('handler failed');
  const delivered: number[] = [];
  const held = gate();
  const broker = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Delivery) {
      delivered.push(message.messageId);
      await held.promise;
      throw failure;
    },
  });
  for (const id of [1, 2, 3]) broker.receive(id);
  held.release();
  await setImmediate();
  await expect(broker.client.ping()).rejects.toBe(failure);
  await setImmediate();
  expect(delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

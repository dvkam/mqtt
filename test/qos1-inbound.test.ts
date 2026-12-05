import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { encodePacket, PacketDecoder, type ClientPacket } from '../src/codec.js';
import { createTcpClient } from '../src/index.js';
import type { PublishMessage } from '../src/messageProperties.js';
import { MqttError } from '../src/mqttError.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import { createTransportClient } from '../src/portableClient.js';
import type { QosOneMessage } from '../src/session.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

test('encodes and parses CONNECT Receive Maximum and QoS 1 SUBSCRIBE', () => {
  const connect = Uint8Array.of(0x10, 17, 0, 4, 77, 81, 84, 84, 5, 2, 0, 0, 3, 0x21, 0, 1, 0, 1, 97);
  expect(encodePacket({ cmd: 'connect', clientId: 'a', receiveMaximum: 1 })).toEqual(connect);
  expect(new PacketDecoder().push(connect)).toEqual([
    { cmd: 'connect', clientId: 'a', cleanStart: true, keepAlive: 0, receiveMaximum: 1 },
  ]);
  const subscribe = Uint8Array.of(0x82, 7, 0, 1, 0, 0, 1, 97, 1);
  expect(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['a'], qos: 1 })).toEqual(subscribe);
  expect(new PacketDecoder().push(subscribe)).toEqual([{ cmd: 'subscribe', messageId: 1, topics: ['a'], qos: 1 }]);
  expect(generate({ cmd: 'subscribe', messageId: 1, subscriptions: [{ topic: 'a', qos: 1 }] }, { protocolVersion: 5 })).toEqual(
    Buffer.from(subscribe),
  );
});

test.each([
  {
    bytes: [0x10, 17, 0, 4, 77, 81, 84, 84, 5, 2, 0, 0, 3, 0x21, 0, 0, 0, 1, 97],
    reason: 'Invalid zero MQTT property value',
  },
  {
    bytes: [0x10, 20, 0, 4, 77, 81, 84, 84, 5, 2, 0, 0, 6, 0x21, 0, 1, 0x21, 0, 1, 0, 1, 97],
    reason: 'Duplicate MQTT CONNECT property',
  },
  { bytes: [0x82, 7, 0, 1, 0, 0, 1, 97, 3], reason: 'Unsupported subscription options' },
  {
    bytes: [0x82, 11, 0, 1, 0, 0, 1, 97, 0, 0, 1, 98, 1],
    reason: 'Unsupported subscription options',
  },
])(
  'rejects invalid inbound QoS 1 wire settings $bytes',
  ({ bytes, reason }: Readonly<{ bytes: readonly number[]; reason: string }>) => {
    expect(() => new PacketDecoder().push(Uint8Array.from(bytes))).toThrow(reason);
  },
);

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

async function peer(
  options: ReadonlyDeep<Partial<PortableOptions>>,
  acknowledgment?: Readonly<Promise<void>>,
  grant = 1,
  disconnectWrite?: Readonly<Promise<void>>,
) {
  // The session replaces both when it listens. A fixture that used one earlier would fail here.
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  let retire: Parameters<PacketTransport['listen']>[1] = () => {
    throw new Error('The session has not listened yet');
  };
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const closes: Array<boolean | undefined> = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet);
      if (packet.cmd === 'connect') receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
      if (packet.cmd === 'subscribe') receive({ cmd: 'suback', messageId: packet.messageId, granted: [grant] });
      if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
      if (packet.cmd === 'puback') await acknowledgment;
      if (packet.cmd === 'disconnect') await disconnectWrite;
    },
    listen(onPacket, onClose) {
      receive = onPacket;
      retire = onClose;
      return () => {};
    },
    async close(force) {
      closes.push(force);
      await Promise.resolve();
    },
  };
  return {
    client: await connectPortable(transport, { clientId: 'receive-qos1', ...options }),
    receive,
    retire,
    sent,
    closes,
  };
}

function publication(messageId: number, dup = false): QosOneMessage<PublishMessage> {
  return {
    cmd: 'publish',
    qos: 1,
    messageId,
    dup,
    retain: false,
    topic: 'a',
    payload: Buffer.from('hello'),
  };
}

test.each([0, 1])('advertises one inbound slot and accepts SUBACK grant %i', async (grant) => {
  const broker = await peer({ onQosOneMessage() {} }, undefined, grant);
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await broker.client.subscribe('a', { qos: 1 });
  expect(broker.sent[1]).toMatchObject({
    cmd: 'subscribe',
    topics: ['a'],
    qos: 1,
  });
  await broker.client.disconnect();
});

test('rejects a QoS 1 subscription locally without a handler', async () => {
  const broker = await peer({}, undefined, 0);
  expect(broker.sent[0]).not.toHaveProperty('receiveMaximum');
  await expect(broker.client.subscribe('a', { qos: 1 })).rejects.toMatchObject({
    message: 'QoS 1 subscription requires onQosOneMessage',
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(broker.sent).toHaveLength(1);
  await broker.client.ping();
  await broker.client.subscribe('a');
  expect(broker.sent[2]).toMatchObject({
    cmd: 'subscribe',
    messageId: 1,
    topics: ['a'],
    qos: 0,
  });
  await broker.client.disconnect();
});

test('keeps inbound ownership separate and waits for application success before PUBACK', async () => {
  const handler = gate();
  const delivered: number[] = [];
  const qosZero: string[] = [];
  const broker = await peer({
    onMessage(message: Readonly<{ topic: string }>) {
      qosZero.push(message.topic);
    },
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function writes to `message` (Cannot assign to 'messageId' because it is a read-only property), and the rule accepts no parameter that is written, so the code would have to copy the value first. `QosOneMessage` is declared in `src/session.ts`.
    async onQosOneMessage(message) {
      delivered.push(message.messageId);
      message.messageId = 99;
      expect(message.payload).toEqual(Buffer.from('hello'));
      await handler.promise;
    },
  });
  const published = broker.client.publish('b', 'outbound', { qos: 1 });
  const settled = Promise.allSettled([published]);
  try {
    expect(broker.sent[1]).toMatchObject({ cmd: 'publish', messageId: 1 });
    broker.receive(publication(1));
    broker.receive({ cmd: 'publish', topic: 'qos-zero', payload: Buffer.from('hello'), qos: 0, dup: false, retain: false });
    await broker.client.ping();
    expect(delivered).toEqual([1]);
    expect(qosZero).toEqual(['qos-zero']);
    expect(broker.sent.some((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toBe(false);
    broker.receive({ cmd: 'puback', messageId: 1, reasonCode: 0 });
    await published;
    handler.release();
    await setImmediate();
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  } finally {
    handler.release();
    broker.retire(new Error('fixture ended'));
    await settled;
  }
});

test('holds one next PUBLISH during ACK write settlement and delivers a reused ID as a new message', async () => {
  const acknowledged = gate();
  const delivered: boolean[] = [];
  const broker = await peer(
    {
      onQosOneMessage(message: Readonly<{ dup: boolean }>) {
        delivered.push(message.dup);
      },
    },
    acknowledged.promise,
  );
  broker.receive(publication(7));
  await setImmediate();
  expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'puback', messageId: 7, reasonCode: 0 });
  broker.receive(publication(7, true));
  await expect(broker.client.ping()).resolves.toBeUndefined();
  expect(delivered).toEqual([false]);
  acknowledged.release();
  await setImmediate();
  expect(delivered).toEqual([false, true]);
  expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toHaveLength(2);
  await broker.client.disconnect();
});

test.each(['handling', 'acknowledging'] as const)('bounds retained inbound messages while %s', async (phase) => {
  const held = gate();
  const received: number[] = [];
  const broker = await peer(
    {
      async onQosOneMessage(message: Readonly<{ messageId: number }>) {
        received.push(message.messageId);
        if (phase === 'handling') await held.promise;
      },
    },
    phase === 'acknowledging' ? held.promise : undefined,
  );
  try {
    broker.receive(publication(1));
    await setImmediate();
    broker.receive(publication(2));
    if (phase === 'acknowledging') broker.receive(publication(3));
    await setImmediate();
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
    expect(broker.closes).toEqual([true]);
    expect(received).toEqual([1]);
  } finally {
    held.release();
  }
  await setImmediate();
  expect(received).toEqual([1]);
});

test('retires on handler rejection and does not send a successful PUBACK', async () => {
  const failure = new Error('handler failed');
  const broker = await peer({
    onQosOneMessage() {
      throw failure;
    },
  });
  broker.receive(publication(7));
  await setImmediate();
  await expect(broker.client.ping()).rejects.toBe(failure);
  expect(broker.sent.some((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toBe(false);
  expect(broker.closes).toEqual([true]);
});

test('a handler that rethrows a non-fatal rejection ends the session with a fatal copy', async () => {
  const rethrown = new MqttError('ERR_MQTT_CAPACITY', 'MQTT publication capacity exceeded', { fatal: false });
  const broker = await peer({
    onQosOneMessage() {
      throw rethrown;
    },
  });
  broker.receive(publication(7));
  await setImmediate();
  const failure: unknown = await broker.client.ping().catch((error: unknown) => error);
  expect(failure).toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: true, cause: rethrown });
  expect(rethrown.fatal).toBe(false);
  await expect(broker.client.publish('a', 'late')).rejects.toBe(failure);
});

test.each(['disconnect', 'timeout'] as const)('fences handler completion after %s', async (end) => {
  const held = gate();
  const broker = await peer({
    timeoutMs: 30,
    async onQosOneMessage() {
      await held.promise;
    },
  });
  broker.receive(publication(7));
  if (end === 'disconnect') await broker.client.disconnect();
  await expect.poll(() => broker.closes).toEqual([end === 'disconnect' ? undefined : true]);
  held.release();
  await setImmediate();
  expect(broker.sent.some((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toBe(false);
  expect(broker.closes).toEqual([end === 'disconnect' ? undefined : true]);
});

test('retains the first QoS 1 PUBLISH arriving with CONNACK while CONNECT send settles', async () => {
  const sent = gate();
  const acks: number[] = [];
  const delivered: number[] = [];
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  const opening = connectPortable(
    {
      listen(onPacket) {
        receive = onPacket;
        return () => {};
      },
      async send(packet: ReadonlyDeep<ClientPacket>) {
        if (packet.cmd === 'connect') {
          receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
          receive(publication(7));
          await sent.promise;
        }
        if (packet.cmd === 'puback') acks.push(packet.messageId);
      },
      async close() {},
    },
    {
      clientId: 'coalesced',
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    },
  );
  expect(delivered).toEqual([]);
  expect(acks).toEqual([]);
  sent.release();
  const client = await opening;
  await setImmediate();
  expect(delivered).toEqual([7]);
  expect(acks).toEqual([7]);
  await client.disconnect();
});

test('bounds the protocol-error report if its transport write stays pending', async () => {
  const held = gate();
  const broker = await peer(
    {
      timeoutMs: 50,
      async onQosOneMessage() {
        await held.promise;
      },
    },
    undefined,
    1,
    held.promise,
  );
  try {
    broker.receive(publication(7));
    broker.receive(publication(8));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    await expect.poll(() => broker.closes).toEqual([true]);
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  } finally {
    held.release();
  }
});

test('the inbound deadline does not supersede an in-progress graceful disconnect', async () => {
  vi.useFakeTimers();
  const handler = gate();
  const write = gate();
  try {
    const broker = await peer(
      {
        timeoutMs: 50,
        async onQosOneMessage() {
          await handler.promise;
        },
      },
      undefined,
      1,
      write.promise,
    );
    broker.receive(publication(7));
    await vi.advanceTimersByTimeAsync(30);
    const disconnect = broker.client.disconnect();
    const settled = Promise.allSettled([disconnect]);
    try {
      await vi.advanceTimersByTimeAsync(25);
      expect(broker.closes).toEqual([]);
      write.release();
      await disconnect;
      handler.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(broker.closes).toEqual([undefined]);
      expect(broker.sent.map((packet: Readonly<{ cmd: string }>) => packet.cmd)).toEqual(['connect', 'disconnect']);
    } finally {
      write.release();
      await settled;
    }
  } finally {
    handler.release();
    vi.useRealTimers();
  }
});

test('the incoming ACK write failure owns retirement and discards its waiting follower', async () => {
  const failure = new Error('PUBACK send failed');
  const { promise: write, reject: rejectWrite } = Promise.withResolvers<void>();
  const delivered: number[] = [];
  const broker = await peer(
    {
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    },
    write,
  );
  broker.receive(publication(7));
  await setImmediate();
  broker.receive(publication(8));
  rejectWrite(failure);
  await setImmediate();
  await expect(broker.client.ping()).rejects.toBe(failure);
  expect(delivered).toEqual([7]);
  expect(broker.closes).toEqual([true]);
});

test('encodes the receive-window error with abbreviated MQTT 5 DISCONNECT', () => {
  const bytes = Uint8Array.of(0xe0, 1, 0x93);
  expect(encodePacket({ cmd: 'disconnect', reasonCode: 0x93 })).toEqual(bytes);
  expect(new PacketDecoder().push(bytes)).toEqual([{ cmd: 'disconnect', reasonCode: 0x93 }]);
  expect(new PacketDecoder().push(Uint8Array.of(0xe0, 2, 0x93, 0))).toEqual([{ cmd: 'disconnect', reasonCode: 0x93 }]);
});

const noop = (): void => {};

const invalidReceiveMaximumValues: readonly (readonly [string, unknown])[] = [
  ['0', 0],
  ['-1', -1],
  ['65536', 65_536],
  ['1.5', 1.5],
  ['NaN', Number.NaN],
  ['Infinity', Number.POSITIVE_INFINITY],
  ['-Infinity', Number.NEGATIVE_INFINITY],
  ['a string', '4'],
  ['null', null],
  ['false', false],
  ['an object', {}],
];

test.each(invalidReceiveMaximumValues)('rejects invalid receiveMaximum %s before opening the transport', async (_label, value) => {
  const broker = exchangeBroker();
  const options: unknown = { clientId: 'invalid-rm', onQosOneMessage: noop, receiveMaximum: value };
  const factory: unknown = Reflect.apply(createTransportClient, undefined, [broker.transport, options]);
  if (typeof factory !== 'object' || factory === null || !('connect' in factory) || typeof factory.connect !== 'function')
    throw new Error('Expected a client factory');
  await expect(Reflect.apply(factory.connect, factory, [])).rejects.toMatchObject({
    name: 'MqttError',
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    fatal: false,
  });
  expect(broker.connections).toEqual([]);

  const listened = vi.fn<() => void>();
  const sent = vi.fn<() => void>();
  const transport: PacketTransport = {
    async send() {
      sent();
      await Promise.resolve();
    },
    listen() {
      listened();
      return () => {};
    },
    async close() {},
  };
  await expect(Reflect.apply(connectPortable, undefined, [transport, options])).rejects.toMatchObject({
    name: 'MqttError',
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    fatal: false,
  });
  expect(listened).not.toHaveBeenCalled();
  expect(sent).not.toHaveBeenCalled();
});

test.each(['createTransportClient', 'createTcpClient', 'createWebSocketClient', 'createBrowserClient'] as const)(
  '%s rejects explicit receiveMaximum without onQosOneMessage and values above 1 with onQosTwoMessage before opening',
  async (factory) => {
    const cases = [
      { options: { clientId: 'rm-no-handler', receiveMaximum: 1 } },
      { options: { clientId: 'rm-qos0-only', onMessage: noop, receiveMaximum: 4 } },
      { options: { clientId: 'rm-with-qos2', onQosOneMessage: noop, onQosTwoMessage: noop, receiveMaximum: 2 } },
      { options: { clientId: 'rm-invalid', onQosOneMessage: noop, receiveMaximum: 0 } },
    ] as const;
    for (const { options } of cases) {
      const broker = exchangeBroker();
      const connecting =
        factory === 'createTransportClient'
          ? createTransportClient(broker.transport, options).connect()
          : factory === 'createTcpClient'
            ? createTcpClient({ host: '127.0.0.1', port: 9, ...options }).connect()
            : factory === 'createWebSocketClient'
              ? createWebSocketClient({ url: 'ws://127.0.0.1:9', ...options }).connect()
              : createBrowserClient({ url: 'ws://127.0.0.1:9', ...options }).connect();
      await expect(connecting).rejects.toMatchObject({
        name: 'MqttError',
        code: 'ERR_MQTT_INVALID_ARGUMENT',
        fatal: false,
      });
      expect(broker.connections).toEqual([]);
    }
  },
);

test('accepts explicit receiveMaximum 1 with onQosTwoMessage and advertises exact opted-in values in CONNECT', async () => {
  const withQosTwo = await peer({ onQosOneMessage: noop, onQosTwoMessage: noop, receiveMaximum: 1 });
  expect(withQosTwo.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await withQosTwo.client.disconnect();

  for (const receiveMaximum of [1, 4, 65_535]) {
    const broker = exchangeBroker();
    const session = await createTransportClient(broker.transport, {
      clientId: 'advertise-' + String(receiveMaximum),
      onQosOneMessage: noop,
      receiveMaximum,
    }).connect();
    expect(broker.connection(0).packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
    await session.disconnect();
  }
});

test('fills the opted-in QoS 1 receive window, runs one handler at a time, and sends PUBACKs in arrival order', async () => {
  const gates = [gate(), gate(), gate()];
  const delivered: number[] = [];
  let active = 0;
  let maxActive = 0;
  const broker = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      active += 1;
      maxActive = Math.max(maxActive, active);
      delivered.push(message.messageId);
      try {
        const index = delivered.length - 1;
        await gates[index]?.promise;
      } finally {
        active -= 1;
      }
    },
  });
  try {
    broker.receive(publication(10));
    broker.receive(publication(20));
    broker.receive(publication(30));
    await setImmediate();
    expect(delivered).toEqual([10]);
    expect(maxActive).toBe(1);
    expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toEqual([]);

    gates[0]?.release();
    await setImmediate();
    expect(delivered).toEqual([10, 20]);
    expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([{ messageId: 10 }]);

    gates[1]?.release();
    await setImmediate();
    expect(delivered).toEqual([10, 20, 30]);
    expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([
      { messageId: 10 },
      { messageId: 20 },
    ]);

    gates[2]?.release();
    await setImmediate();
    expect(maxActive).toBe(1);
    expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([
      { messageId: 10 },
      { messageId: 20 },
      { messageId: 30 },
    ]);
    await broker.client.disconnect();
  } finally {
    for (const item of gates) item.release();
  }
});

test('preserves arrival order across a large sliding QoS 1 receive window', async () => {
  const first = gate();
  const delivered: number[] = [];
  let active = 0;
  let maxActive = 0;
  const broker = await peer({
    receiveMaximum: 80,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      active += 1;
      maxActive = Math.max(maxActive, active);
      delivered.push(message.messageId);
      try {
        if (message.messageId === 1) await first.promise;
      } finally {
        active -= 1;
      }
    },
  });
  try {
    for (let id = 1; id <= 80; id++) broker.receive(publication(id));
    await setImmediate();
    expect(delivered).toEqual([1]);
    first.release();
    await expect.poll(() => delivered.length).toBe(80);
    for (let id = 81; id <= 140; id++) broker.receive(publication(id));
    await expect.poll(() => delivered.length).toBe(140);
    expect(maxActive).toBe(1);
    expect(delivered).toEqual(Array.from({ length: 140 }, (_, index) => index + 1));
    const pubacks = broker.sent
      .filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')
      .map((packet) => ('messageId' in packet ? packet.messageId : -1));
    expect(pubacks).toEqual(delivered);
    await broker.client.disconnect();
  } finally {
    first.release();
  }
});

test('accepts a full window of QoS 1 publications arriving in the same chunk as CONNACK', async () => {
  const delivered: number[] = [];
  const broker = exchangeBroker({
    answer(packet) {
      if (packet.cmd !== 'connect') return undefined;
      return [
        { cmd: 'publish', topic: 'a', payload: '1', qos: 1, messageId: 11 },
        { cmd: 'publish', topic: 'a', payload: '2', qos: 1, messageId: 12 },
        { cmd: 'publish', topic: 'a', payload: '3', qos: 1, messageId: 13 },
      ];
    },
  });
  const session = await createTransportClient(broker.transport, {
    clientId: 'coalesced-window',
    receiveMaximum: 3,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
    },
  }).connect();
  await expect.poll(() => delivered).toEqual([11, 12, 13]);
  await settle();
  expect(broker.connection(0).frames).toEqual([
    [0x40, 2, 0, 11],
    [0x40, 2, 0, 12],
    [0x40, 2, 0, 13],
  ]);
  await session.disconnect();
});

test('rejects publications exceeding receiveMaximum in the same chunk as CONNACK with DISCONNECT 0x93', async () => {
  const delivered: number[] = [];
  const broker = exchangeBroker({
    answer(packet) {
      if (packet.cmd !== 'connect') return undefined;
      return [
        { cmd: 'publish', topic: 'a', payload: '1', qos: 1, messageId: 1 },
        { cmd: 'publish', topic: 'a', payload: '2', qos: 1, messageId: 2 },
        { cmd: 'publish', topic: 'a', payload: '3', qos: 1, messageId: 3 },
      ];
    },
  });
  await expect(
    createTransportClient(broker.transport, {
      clientId: 'coalesced-overflow',
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await settle();
  expect(delivered).toEqual([]);
  expect(broker.connection(0).frames).toEqual([[0xe0, 1, 0x93]]);
  expect(broker.connection(0).closes).toEqual([true]);
});

test('a submitted PUBACK frees its receive window slot even while its local write promise is still pending', async () => {
  const ackGates = [gate(), gate(), gate()];
  let ackIndex = 0;
  let receive: Parameters<PacketTransport['listen']>[0] = () => {
    throw new Error('The session has not listened yet');
  };
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const delivered: number[] = [];
  const client = await connectPortable(
    {
      async send(packet: ReadonlyDeep<ClientPacket>) {
        sent.push(packet);
        if (packet.cmd === 'connect') receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
        if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
        if (packet.cmd === 'puback') await ackGates[ackIndex++]?.promise;
      },
      listen(onPacket) {
        receive = onPacket;
        return () => {};
      },
      async close() {},
    },
    {
      clientId: 'pending-puback-slot',
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    },
  );
  try {
    receive(publication(1));
    receive(publication(2));
    await setImmediate();
    expect(sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([{ messageId: 1 }]);
    expect(delivered).toEqual([1]);

    // PUBACK for 1 is submitted (write still pending), freeing one slot so 3 fits beside queued 2.
    receive(publication(3));
    await expect(client.ping()).resolves.toBeUndefined();
    expect(delivered).toEqual([1]);

    ackGates[0]?.release();
    await setImmediate();
    expect(delivered).toEqual([1, 2]);
    expect(sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([
      { messageId: 1 },
      { messageId: 2 },
    ]);

    ackGates[1]?.release();
    await setImmediate();
    expect(delivered).toEqual([1, 2, 3]);
    expect(sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toMatchObject([
      { messageId: 1 },
      { messageId: 2 },
      { messageId: 3 },
    ]);

    ackGates[2]?.release();
    await setImmediate();
    await client.disconnect();
  } finally {
    for (const item of ackGates) item.release();
  }
});

test.each(['handling', 'acknowledging'] as const)(
  'sends DISCONNECT 0x93 when exceeding an opted-in window while %s and produces no later deliveries or PUBACKs',
  async (phase) => {
    const held = gate();
    const delivered: number[] = [];
    const broker = await peer(
      {
        receiveMaximum: 2,
        async onQosOneMessage(message: Readonly<{ messageId: number }>) {
          delivered.push(message.messageId);
          if (phase === 'handling') await held.promise;
        },
      },
      phase === 'acknowledging' ? held.promise : undefined,
    );
    try {
      broker.receive(publication(1));
      broker.receive(publication(2));
      await setImmediate();
      if (phase === 'acknowledging') {
        // PUBACK 1 is pending, so 3 fills the freed slot and 4 exceeds the window of 2.
        broker.receive(publication(3));
        broker.receive(publication(4));
      } else {
        // 1 is in handler and 2 is queued, so 3 exceeds the window of 2.
        broker.receive(publication(3));
      }
      await setImmediate();
      await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
      expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
      expect(broker.closes).toEqual([true]);
      expect(delivered).toEqual([1]);
    } finally {
      held.release();
    }
    await setImmediate();
    expect(delivered).toEqual([1]);
    expect(broker.sent.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toHaveLength(
      phase === 'acknowledging' ? 1 : 0,
    );
  },
);

test('disconnect and PUBACK write failure discard all queued publications in an opted-in window', async () => {
  const held = gate();
  const deliveredOnDisconnect: number[] = [];
  const brokerA = await peer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      deliveredOnDisconnect.push(message.messageId);
      await held.promise;
    },
  });
  brokerA.receive(publication(1));
  brokerA.receive(publication(2));
  brokerA.receive(publication(3));
  await brokerA.client.disconnect();
  held.release();
  await setImmediate();
  expect(deliveredOnDisconnect).toEqual([1]);
  expect(brokerA.sent.some((packet: Readonly<{ cmd: string }>) => packet.cmd === 'puback')).toBe(false);

  const failure = new Error('PUBACK write failed');
  const { promise: ackWrite, reject: rejectAckWrite } = Promise.withResolvers<void>();
  const deliveredOnFailure: number[] = [];
  const brokerB = await peer(
    {
      receiveMaximum: 3,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        deliveredOnFailure.push(message.messageId);
      },
    },
    ackWrite,
  );
  brokerB.receive(publication(1));
  brokerB.receive(publication(2));
  brokerB.receive(publication(3));
  await setImmediate();
  brokerB.receive(publication(4));
  rejectAckWrite(failure);
  await setImmediate();
  await expect(brokerB.client.ping()).rejects.toBe(failure);
  expect(deliveredOnFailure).toEqual([1]);
  expect(brokerB.closes).toEqual([true]);
});

test('keeps outgoing Receive Maximum handling separate from the inbound receiveMaximum option', async () => {
  const broker = exchangeBroker({
    connack: () => ({ receiveMaximum: 1 }),
    answer: (packet) => (packet.cmd === 'publish' ? [] : undefined),
  });
  const session = await createTransportClient(broker.transport, {
    clientId: 'separate-windows',
    receiveMaximum: 4,
    onQosOneMessage: noop,
  }).connect();
  expect(broker.connection(0).packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 4 });
  expect(session.connection.receiveMaximum).toBe(1);

  const first = session.publish('out/1', 'a', { qos: 1 });
  const second = session.publish('out/2', 'b', { qos: 1 });
  await settle();
  // Broker Receive Maximum is 1, so only the first outbound PUBLISH has been written.
  const writtenBeforeAck = broker.connection(0).packets.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'publish');
  expect(writtenBeforeAck).toHaveLength(1);
  broker.connection(0).deliverBytes([0x40, 2, 0, 1]);
  await first;
  await settle();
  const writtenAfterAck = broker.connection(0).packets.filter((packet: Readonly<{ cmd: string }>) => packet.cmd === 'publish');
  expect(writtenAfterAck).toHaveLength(2);
  broker.connection(0).deliverBytes([0x40, 2, 0, 2]);
  await second;
  await session.disconnect();
});

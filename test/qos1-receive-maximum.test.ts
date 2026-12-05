import { setImmediate } from 'node:timers/promises';
import { expect, test } from 'vitest';
import { PacketDecoder, type ClientPacket } from '../src/codec.js';
import { createTransportClient, createSessionState, type ByteInbound, type ByteTransport } from '../src/portableClient.js';
import type { PublishMessage } from '../src/messageProperties.js';
import type { QosOneMessage } from '../src/session.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

const connack = [0x20, 3, 0, 0, 0] as const;

function publishBytes(messageId: number): number[] {
  return [0x32, 7, 0, 1, 0x61, 0, messageId, 0, 0x78];
}

/** A byte transport that records every frame the client writes and can hold each PUBACK write. */
function bytePeer(pubackWrite?: Readonly<Promise<void>>) {
  let inbound: ByteInbound | undefined;
  const frames: number[][] = [];
  let opens = 0;
  let closes = 0;
  const transport: ByteTransport = {
    name: 'window peer',
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture keeps `input` and delivers the broker's bytes to the session through it later, so it does not only read it. The rule accepts only a read-only type, and that would be false for this parameter.
    async open(input) {
      opens++;
      inbound = input;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(chunk: ReadonlyBytes) {
          frames.push([...chunk]);
          if (chunk[0] === 0x40) await pubackWrite;
        },
        async close() {
          closes++;
          return Promise.resolve();
        },
      });
    },
  };
  return {
    transport,
    frames,
    opens: () => opens,
    closes: () => closes,
    deliver(bytes: readonly number[]) {
      inbound?.bytes(Uint8Array.from(bytes));
    },
  };
}

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

async function packetPeer(options: ReadonlyDeep<Partial<PortableOptions>>, pubackWrite?: Readonly<Promise<void>>) {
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
  return {
    client,
    sent,
    closes,
    publish: (messageId: number) => {
      receive(publication(messageId));
    },
    pubacks: () => sent.flatMap((packet: ReadonlyDeep<ClientPacket>) => (packet.cmd === 'puback' ? [packet.messageId] : [])),
  };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return {
    cmd: 'publish',
    qos: 1,
    messageId,
    dup: false,
    retain: false,
    topic: 'a',
    payload: Buffer.from('x'),
  };
}

const noop = (): void => {};

test.each([0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY, '2', null])(
  'rejects receiveMaximum %s before the transport opens',
  async (receiveMaximum) => {
    const peer = bytePeer();
    const options = { clientId: 'invalid', onQosOneMessage: noop, receiveMaximum };
    // @ts-expect-error The test passes values that the option type excludes.
    const failure: unknown = await createTransportClient(peer.transport, options)
      .connect()
      .catch((error: unknown) => error);
    expect(failure).toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message: 'MQTT receiveMaximum must be an integer from 1 to 65535',
    });
    expect(peer.opens()).toBe(0);
  },
);

test.each([1, 2, 65_535])(
  'rejects receiveMaximum %i without onQosOneMessage before the transport opens',
  async (receiveMaximum) => {
    const peer = bytePeer();
    await expect(
      createTransportClient(peer.transport, {
        clientId: 'no-handler',
        onMessage: noop,
        receiveMaximum,
      }).connect(),
    ).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message: 'MQTT receiveMaximum needs onQosOneMessage',
    });
    expect(peer.opens()).toBe(0);
  },
);

test('rejects receiveMaximum above 1 with onQosTwoMessage before the transport opens', async () => {
  const peer = bytePeer();
  await expect(
    createTransportClient(peer.transport, {
      clientId: 'qos2',
      onQosOneMessage: noop,
      onQosTwoMessage: noop,
      receiveMaximum: 2,
    }).connect(),
  ).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT receiveMaximum above 1 does not support onQosTwoMessage',
  });
  expect(peer.opens()).toBe(0);
});

test('a rejected receiveMaximum leaves the session state free', async () => {
  const sessionState = createSessionState();
  const peer = bytePeer();
  await expect(
    createTransportClient(peer.transport, {
      clientId: 's',
      sessionState,
      receiveMaximum: 0,
      onQosOneMessage: noop,
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  const opening = createTransportClient(peer.transport, {
    clientId: 's',
    sessionState,
    onQosOneMessage: noop,
  }).connect();
  await setImmediate();
  expect(peer.opens()).toBe(1);
  peer.deliver(connack);
  const session = await opening;
  await session.disconnect();
});

test('rejects an invalid receiveMaximum from connectPortable before it writes', async () => {
  const sent: unknown[] = [];
  await expect(
    connectPortable(
      {
        async send(packet: ReadonlyDeep<ClientPacket>) {
          sent.push(packet);
          return Promise.resolve();
        },
        listen: () => () => {},
        async close() {},
      },
      { clientId: 'portable', receiveMaximum: 3, onQosOneMessage: noop, onQosTwoMessage: noop },
    ),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(sent).toEqual([]);
});

const advertising = {
  'onQosOneMessage only': { onQosOneMessage: noop },
  'receiveMaximum 1': { onQosOneMessage: noop, receiveMaximum: 1 },
  'receiveMaximum 1 with onQosTwoMessage': { onQosOneMessage: noop, onQosTwoMessage: noop, receiveMaximum: 1 },
  'receiveMaximum 2': { onQosOneMessage: noop, receiveMaximum: 2 },
  'receiveMaximum 65535': { onQosOneMessage: noop, receiveMaximum: 65_535 },
  'no acknowledged QoS': {},
} as const;

test.each([
  ['onQosOneMessage only', 1],
  ['receiveMaximum 1', 1],
  ['receiveMaximum 1 with onQosTwoMessage', 1],
  ['receiveMaximum 2', 2],
  ['receiveMaximum 65535', 65_535],
  ['no acknowledged QoS', undefined],
] as const)('CONNECT advertises Receive Maximum for %s as %s', async (name, advertised) => {
  const peer = bytePeer();
  const opening = createTransportClient(peer.transport, { clientId: 'advertise', ...advertising[name] }).connect();
  await setImmediate();
  const [connect] = new PacketDecoder().push(Uint8Array.from(peer.frames[0] ?? []));
  expect(connect?.cmd).toBe('connect');
  expect(connect !== undefined && 'receiveMaximum' in connect ? connect.receiveMaximum : undefined).toBe(advertised);
  peer.deliver(connack);
  const session = await opening;
  await session.disconnect();
});

test('a broker fills the window in the same chunk as CONNACK and gets PUBACKs in arrival order', async () => {
  const peer = bytePeer();
  const delivered: number[] = [];
  let running = 0;
  let mostRunning = 0;
  const opening = createTransportClient(peer.transport, {
    clientId: 'fill',
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      running++;
      mostRunning = Math.max(mostRunning, running);
      delivered.push(message.messageId);
      await setImmediate();
      running--;
    },
  }).connect();
  await setImmediate();
  peer.deliver([...connack, ...publishBytes(1), ...publishBytes(2), ...publishBytes(3)]);
  const session = await opening;
  await expect.poll(() => peer.frames.length).toBe(4);
  expect(delivered).toEqual([1, 2, 3]);
  expect(mostRunning).toBe(1);
  expect(peer.frames.slice(1)).toEqual([
    [0x40, 2, 0, 1],
    [0x40, 2, 0, 2],
    [0x40, 2, 0, 3],
  ]);
  await session.disconnect();
});

test('a broker that exceeds the window in the CONNACK chunk gets DISCONNECT 0x93 and nothing else', async () => {
  const peer = bytePeer();
  const delivered: number[] = [];
  const opening = createTransportClient(peer.transport, {
    clientId: 'exceed',
    receiveMaximum: 2,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
    },
  }).connect();
  await setImmediate();
  peer.deliver([...connack, ...publishBytes(1), ...publishBytes(2), ...publishBytes(3)]);
  await expect(opening).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    reasonCode: 0x93,
    message: 'MQTT Receive Maximum exceeded',
  });
  await setImmediate();
  expect(delivered).toEqual([]);
  expect(peer.frames.slice(1)).toEqual([[0xe0, 1, 0x93]]);
});

test('runs one handler at a time and sends PUBACKs in arrival order', async () => {
  const gates = [gate(), gate(), gate()];
  const started: number[] = [];
  const broker = await packetPeer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      started.push(message.messageId);
      await gates[message.messageId - 1]?.promise;
    },
  });
  broker.publish(1);
  broker.publish(2);
  broker.publish(3);
  await setImmediate();
  expect(started).toEqual([1]);
  gates[1]?.release();
  gates[2]?.release();
  await setImmediate();
  expect(started).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
  gates[0]?.release();
  await expect.poll(() => broker.pubacks()).toEqual([1, 2, 3]);
  expect(started).toEqual([1, 2, 3]);
  await broker.client.disconnect();
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const write = gate();
  const delivered: number[] = [];
  const broker = await packetPeer(
    {
      receiveMaximum: 2,
      onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
      },
    },
    write.promise,
  );
  try {
    broker.publish(1);
    broker.publish(2);
    await setImmediate();
    expect(broker.pubacks()).toEqual([1, 2]);
    broker.publish(3);
    broker.publish(4);
    await setImmediate();
    expect(delivered).toEqual([1, 2, 3, 4]);
    expect(broker.pubacks()).toEqual([1, 2, 3, 4]);
    await expect(broker.client.ping()).resolves.toBeUndefined();
  } finally {
    write.release();
  }
  await broker.client.disconnect();
});

test('a broker that exceeds the window while a handler runs gets DISCONNECT 0x93 and no later delivery or PUBACK', async () => {
  const held = gate();
  const delivered: number[] = [];
  const broker = await packetPeer({
    receiveMaximum: 2,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      await held.promise;
    },
  });
  broker.publish(1);
  broker.publish(2);
  broker.publish(3);
  await expect(broker.client.ping()).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    reasonCode: 0x93,
    message: 'MQTT Receive Maximum exceeded',
  });
  expect(broker.sent[broker.sent.length - 1]).toMatchObject({
    cmd: 'disconnect',
    reasonCode: 0x93,
  });
  expect(broker.closes).toEqual([true]);
  held.release();
  await setImmediate();
  await setImmediate();
  expect(delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

test('a handler that settles after disconnect sends no PUBACK and starts no queued delivery', async () => {
  const held = gate();
  const delivered: number[] = [];
  const broker = await packetPeer({
    receiveMaximum: 3,
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      await held.promise;
    },
  });
  broker.publish(1);
  broker.publish(2);
  await setImmediate();
  await broker.client.disconnect();
  held.release();
  await setImmediate();
  await setImmediate();
  expect(delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
  expect(broker.sent.map((packet: Readonly<{ cmd: string }>) => packet.cmd)).toEqual(['connect', 'disconnect']);
});

test('a failed PUBACK write ends the session and starts no queued delivery', async () => {
  const failure = new Error('PUBACK send failed');
  const { promise: write, reject } = Promise.withResolvers<void>();
  const delivered: number[] = [];
  const broker = await packetPeer(
    {
      receiveMaximum: 3,
      async onQosOneMessage(message: Readonly<{ messageId: number }>) {
        delivered.push(message.messageId);
        if (message.messageId === 2) await setImmediate();
      },
    },
    write,
  );
  broker.publish(1);
  broker.publish(2);
  broker.publish(3);
  await setImmediate();
  expect(broker.pubacks()).toEqual([1]);
  reject(failure);
  await expect.poll(() => broker.closes).toEqual([true]);
  await expect(broker.client.ping()).rejects.toBe(failure);
  await setImmediate();
  expect(delivered).toEqual([1, 2]);
  expect(broker.pubacks()).toEqual([1]);
});

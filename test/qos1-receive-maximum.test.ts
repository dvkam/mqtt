import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { PacketDecoder, type ClientPacket, type WirePacket } from '../src/codec.js';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import type { PublishMessage } from '../src/messageProperties.js';
import type { QosOneMessage } from '../src/session.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import { createTransportClient } from '../src/portableClient.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return {
    cmd: 'publish',
    qos: 1,
    messageId,
    dup: false,
    retain: false,
    topic: 'a',
    payload: Buffer.from('hello'),
  };
}

type Received = Parameters<PacketTransport['listen']>[0];

/** A scripted broker. `opening` receives the packets that arrive with CONNACK, before the CONNECT write settles. */
function scripted(
  options: Readonly<{
    acknowledgment?: Readonly<Promise<void>>;
    opening?: readonly number[];
    connectWrite?: Readonly<Promise<void>>;
  }> = {},
) {
  let receive: Received = () => {
    throw new Error('The session has not listened yet');
  };
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const closes: Array<boolean | undefined> = [];
  const listen = vi.fn<PacketTransport['listen']>((onPacket) => {
    receive = onPacket;
    return () => {};
  });
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet);
      if (packet.cmd === 'connect') {
        receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
        for (const messageId of options.opening ?? []) receive(publication(messageId));
        await options.connectWrite;
      }
      if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
      if (packet.cmd === 'puback') await options.acknowledgment;
    },
    listen,
    async close(force) {
      closes.push(force);
      await Promise.resolve();
    },
  };
  return {
    transport,
    listen,
    sent,
    closes,
    receive: (messageId: number) => {
      receive(publication(messageId));
    },
    pubacks: () => sent.filter((packet) => packet.cmd === 'puback').map((packet) => ('messageId' in packet ? packet.messageId : 0)),
  };
}

/** A handler that records each delivery and holds it until the test releases it, with a count of concurrent calls. */
function heldHandler() {
  const delivered: number[] = [];
  const gates: Array<() => void> = [];
  let running = 0;
  let maxRunning = 0;
  return {
    delivered,
    get maxRunning() {
      return maxRunning;
    },
    onQosOneMessage: async (message: Readonly<{ messageId: number }>) => {
      delivered.push(message.messageId);
      running++;
      maxRunning = Math.max(maxRunning, running);
      const { promise, resolve } = Promise.withResolvers<void>();
      gates.push(resolve);
      try {
        await promise;
      } finally {
        running--;
      }
    },
    releaseNext() {
      gates.shift()?.();
    },
    releaseAll() {
      for (const release of gates.splice(0)) release();
    },
  };
}

const invalidValues: unknown[] = [0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY, '2', null, 2n];

test.each(invalidValues)('rejects receiveMaximum %s before the packet transport listens', async (receiveMaximum: unknown) => {
  const broker = scripted();
  const options = { clientId: 'invalid', onQosOneMessage() {}, receiveMaximum };
  // @ts-expect-error The invalid values are not numbers from 1 to 65535, and some are not numbers.
  const connecting = connectPortable(broker.transport, options);
  await expect(connecting).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT receiveMaximum must be an integer from 1 to 65535',
  });
  expect(broker.listen).not.toHaveBeenCalled();
});

type Handlers = 'none' | 'message' | 'one' | 'two';

function handlers(kind: Handlers): Partial<PortableOptions> {
  if (kind === 'message') return { onMessage() {} };
  if (kind === 'one') return { onQosOneMessage() {} };
  if (kind === 'two') return { onQosOneMessage() {}, onQosTwoMessage() {} };
  return {};
}

const mismatches: ReadonlyArray<readonly [Handlers, number, string]> = [
  ['none', 1, 'MQTT receiveMaximum needs onQosOneMessage'],
  ['message', 10, 'MQTT receiveMaximum needs onQosOneMessage'],
  ['two', 2, 'MQTT receiveMaximum above 1 does not support onQosTwoMessage'],
  ['two', 65_535, 'MQTT receiveMaximum above 1 does not support onQosTwoMessage'],
];

test.each(mismatches)(
  'rejects %s handlers with receiveMaximum %i before the packet transport listens',
  async (kind, receiveMaximum, message) => {
    const broker = scripted();
    await expect(
      connectPortable(broker.transport, { clientId: 'invalid', ...handlers(kind), receiveMaximum }),
    ).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message,
    });
    expect(broker.listen).not.toHaveBeenCalled();
  },
);

const byteMismatches: ReadonlyArray<readonly [Handlers, number, string]> = [
  ['one', 0, 'MQTT receiveMaximum must be an integer from 1 to 65535'],
  ['one', 65_536, 'MQTT receiveMaximum must be an integer from 1 to 65535'],
  ['none', 3, 'MQTT receiveMaximum needs onQosOneMessage'],
  ['two', 3, 'MQTT receiveMaximum above 1 does not support onQosTwoMessage'],
];

test.each(byteMismatches)(
  'a byte client with %s handlers rejects receiveMaximum %i before the transport opens',
  async (kind, receiveMaximum, message) => {
    const open = vi.fn<ByteTransport['open']>(async () => {
      await Promise.resolve();
      throw new Error('The transport must not open');
    });
    const client = createTransportClient({ name: 'fixture', open }, { clientId: 'invalid', ...handlers(kind), receiveMaximum });
    await expect(client.connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message,
    });
    expect(open).not.toHaveBeenCalled();
  },
);

const advertisements: ReadonlyArray<readonly [Handlers, number | undefined, number]> = [
  ['one', undefined, 1],
  ['one', 1, 1],
  ['one', 7, 7],
  ['one', 65_535, 65_535],
  ['two', undefined, 1],
  ['two', 1, 1],
];

test.each(advertisements)(
  '%s handlers with receiveMaximum %s advertise %i in CONNECT',
  async (kind, receiveMaximum, advertised) => {
    const broker = scripted();
    const client = await connectPortable(broker.transport, {
      clientId: 'advertise',
      ...handlers(kind),
      receiveMaximum,
    });
    expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: advertised });
    await client.disconnect();
  },
);

test('a client without inbound handlers still advertises no Receive Maximum', async () => {
  const broker = scripted();
  const client = await connectPortable(broker.transport, {
    clientId: 'advertise',
    receiveMaximum: undefined,
  });
  expect(broker.sent[0]).not.toHaveProperty('receiveMaximum');
  await client.disconnect();
});

test('fills the window with one handler at a time and PUBACKs in arrival order', async () => {
  const handler = heldHandler();
  const broker = scripted();
  const client = await connectPortable(broker.transport, {
    clientId: 'window',
    receiveMaximum: 3,
    onQosOneMessage: handler.onQosOneMessage,
  });
  try {
    broker.receive(5);
    broker.receive(2);
    broker.receive(9);
    await client.ping();
    expect(handler.delivered).toEqual([5]);
    expect(broker.pubacks()).toEqual([]);
    for (let index = 0; index < 3; index++) {
      handler.releaseNext();
      await setImmediate();
    }
    expect(handler.delivered).toEqual([5, 2, 9]);
    expect(handler.maxRunning).toBe(1);
    expect(broker.pubacks()).toEqual([5, 2, 9]);
    await client.ping();
    await client.disconnect();
  } finally {
    handler.releaseAll();
  }
});

test('accepts a full window that arrives with CONNACK while CONNECT settles', async () => {
  const connectWrite = gate();
  const handler = heldHandler();
  const broker = scripted({ opening: [1, 2, 3], connectWrite: connectWrite.promise });
  const opening = connectPortable(broker.transport, {
    clientId: 'coalesced',
    receiveMaximum: 3,
    onQosOneMessage: handler.onQosOneMessage,
  });
  try {
    await setImmediate();
    expect(handler.delivered).toEqual([]);
    connectWrite.release();
    const client = await opening;
    expect(handler.delivered).toEqual([1]);
    handler.releaseNext();
    await setImmediate();
    handler.releaseNext();
    await setImmediate();
    handler.releaseNext();
    await setImmediate();
    expect(handler.delivered).toEqual([1, 2, 3]);
    expect(handler.maxRunning).toBe(1);
    expect(broker.pubacks()).toEqual([1, 2, 3]);
    await client.disconnect();
  } finally {
    connectWrite.release();
    handler.releaseAll();
  }
});

test('ends the attempt with 0x93 when the publications with CONNACK exceed the window', async () => {
  const connectWrite = gate();
  const handler = heldHandler();
  const broker = scripted({
    opening: [1, 2, 3],
    connectWrite: connectWrite.promise,
  });
  const opening = connectPortable(broker.transport, {
    clientId: 'coalesced',
    receiveMaximum: 2,
    onQosOneMessage: handler.onQosOneMessage,
  });
  connectWrite.release();
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(broker.sent.map((packet) => packet.cmd)).toEqual(['connect', 'disconnect']);
  expect(broker.sent[1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  await setImmediate();
  expect(handler.delivered).toEqual([]);
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const acknowledgment = gate();
  const handler = heldHandler();
  const broker = scripted({ acknowledgment: acknowledgment.promise });
  const client = await connectPortable(broker.transport, {
    clientId: 'pending-write',
    receiveMaximum: 2,
    onQosOneMessage: handler.onQosOneMessage,
  });
  try {
    broker.receive(1);
    broker.receive(2);
    handler.releaseNext();
    await setImmediate();
    // PUBACK 1 is submitted and its write holds, so 2 waits and 3 fills the freed slot.
    expect(broker.pubacks()).toEqual([1]);
    broker.receive(3);
    await expect(client.ping()).resolves.toBeUndefined();
    acknowledgment.release();
    await setImmediate();
    handler.releaseNext();
    await setImmediate();
    handler.releaseNext();
    await setImmediate();
    expect(handler.delivered).toEqual([1, 2, 3]);
    expect(broker.pubacks()).toEqual([1, 2, 3]);
    await client.disconnect();
  } finally {
    acknowledgment.release();
    handler.releaseAll();
  }
});

test('a broker that exceeds the window gets DISCONNECT 0x93 and no further delivery or PUBACK', async () => {
  const handler = heldHandler();
  const broker = scripted();
  const client = await connectPortable(broker.transport, {
    clientId: 'overflow',
    receiveMaximum: 3,
    onQosOneMessage: handler.onQosOneMessage,
  });
  broker.receive(1);
  broker.receive(2);
  broker.receive(3);
  broker.receive(4);
  await expect(client.ping()).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    reasonCode: 0x93,
  });
  expect(broker.sent[broker.sent.length - 1]).toMatchObject({
    cmd: 'disconnect',
    reasonCode: 0x93,
  });
  expect(broker.closes).toEqual([true]);
  handler.releaseAll();
  await setImmediate();
  handler.releaseAll();
  await setImmediate();
  expect(handler.delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

test('counts publications that wait behind a pending PUBACK write against the window', async () => {
  const acknowledgment = gate();
  const handler = heldHandler();
  const broker = scripted({ acknowledgment: acknowledgment.promise });
  const client = await connectPortable(broker.transport, {
    clientId: 'overflow-pending',
    receiveMaximum: 2,
    onQosOneMessage: handler.onQosOneMessage,
  });
  try {
    broker.receive(1);
    handler.releaseNext();
    await setImmediate();
    expect(broker.pubacks()).toEqual([1]);
    broker.receive(2);
    broker.receive(3);
    broker.receive(4);
    await expect(client.ping()).rejects.toMatchObject({
      code: 'ERR_MQTT_PROTOCOL',
      reasonCode: 0x93,
    });
    acknowledgment.release();
    await setImmediate();
    handler.releaseAll();
    await setImmediate();
    expect(handler.delivered).toEqual([1]);
    expect(broker.pubacks()).toEqual([1]);
  } finally {
    acknowledgment.release();
    handler.releaseAll();
  }
});

test('graceful disconnect discards waiting publications and fences late PUBACKs', async () => {
  const handler = heldHandler();
  const broker = scripted();
  const client = await connectPortable(broker.transport, {
    clientId: 'graceful',
    receiveMaximum: 4,
    onQosOneMessage: handler.onQosOneMessage,
  });
  broker.receive(1);
  broker.receive(2);
  broker.receive(3);
  await client.disconnect();
  handler.releaseAll();
  await setImmediate();
  handler.releaseAll();
  await setImmediate();
  expect(handler.delivered).toEqual([1]);
  expect(broker.pubacks()).toEqual([]);
});

test('omitting receiveMaximum keeps the one-slot window', async () => {
  const handler = heldHandler();
  const broker = scripted();
  const client = await connectPortable(broker.transport, {
    clientId: 'default',
    onQosOneMessage: handler.onQosOneMessage,
  });
  try {
    broker.receive(1);
    broker.receive(2);
    await expect(client.ping()).rejects.toMatchObject({
      code: 'ERR_MQTT_PROTOCOL',
      reasonCode: 0x93,
    });
    expect(handler.delivered).toEqual([1]);
  } finally {
    handler.releaseAll();
  }
});

test('a byte client advertises the window and takes a full window in the CONNACK chunk', async () => {
  const handler = heldHandler();
  const written: WirePacket[] = [];
  const pubacks: number[] = [];
  const decoder = new PacketDecoder();
  let inbound: ByteInbound | undefined;
  const transport: ByteTransport = {
    name: 'fixture',
    async open(input: Readonly<ByteInbound>) {
      inbound = input;
      await Promise.resolve();
      return {
        bufferedBytes: 0,
        async write(chunk: ReadonlyBytes) {
          for (const packet of decoder.push(chunk)) {
            written.push(packet);
            if (packet.cmd === 'puback') pubacks.push(packet.messageId);
            if (packet.cmd === 'connect') {
              const reply = Buffer.concat([
                generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, { protocolVersion: 5 }),
                ...[1, 2, 3].map((messageId) =>
                  generate(
                    {
                      cmd: 'publish',
                      qos: 1,
                      messageId,
                      dup: false,
                      retain: false,
                      topic: 'a',
                      payload: Buffer.from('x'),
                    },
                    { protocolVersion: 5 },
                  ),
                ),
              ]);
              queueMicrotask(() => {
                inbound?.bytes(reply);
              });
            }
          }
          await Promise.resolve();
        },
        async close() {
          inbound?.end();
          await Promise.resolve();
        },
      };
    },
  };
  const client = await createTransportClient(transport, {
    clientId: 'bytes',
    receiveMaximum: 3,
    onQosOneMessage: handler.onQosOneMessage,
  }).connect();
  try {
    expect(written[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 3 });
    await setImmediate();
    for (let index = 0; index < 3; index++) {
      handler.releaseNext();
      await setImmediate();
    }
    expect(handler.delivered).toEqual([1, 2, 3]);
    expect(pubacks).toEqual([1, 2, 3]);
    await client.disconnect();
  } finally {
    handler.releaseAll();
  }
});

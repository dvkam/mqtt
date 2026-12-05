import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { PacketDecoder, type ClientPacket, type WirePacket } from '../src/codec.js';
import type { PublishMessage } from '../src/messageProperties.js';
import { nodePlatform } from '../src/nodePlatform.js';
import { connectPortable, type PacketTransport, type PortableOptions } from '../src/portable.js';
import type { QosOneMessage } from '../src/session.js';
import { createByteClient, type ByteClientOptions } from '../src/transportCore.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

function publication(messageId: number): QosOneMessage<PublishMessage> {
  return { cmd: 'publish', qos: 1, messageId, dup: false, retain: false, topic: 'a', payload: Buffer.from('hello') };
}

function commands(sent: readonly ReadonlyDeep<ClientPacket>[]): string[] {
  return sent.map((packet: Readonly<{ cmd: string }>) => packet.cmd);
}

function pubacks(sent: readonly ReadonlyDeep<ClientPacket | WirePacket>[]): number[] {
  const identifiers: number[] = [];
  for (const packet of sent) if (packet.cmd === 'puback') identifiers.push(packet.messageId);
  return identifiers;
}

/** A packet peer whose PUBACK writes settle when `acknowledgment` does. */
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
  const client = await connectPortable(transport, { clientId: 'receive-window', ...options });
  return { client, receive, sent, closes };
}

/** A handler that records its calls, fails if two calls overlap, and waits for its gate when `held` is true. */
function sequentialHandler(held: boolean) {
  const delivered: number[] = [];
  const gates: Array<() => void> = [];
  let running = 0;
  let overlapped = false;
  return {
    delivered,
    get overlapped() {
      return overlapped;
    },
    releaseNext() {
      gates.shift()?.();
    },
    releaseAll() {
      for (const release of gates.splice(0)) release();
    },
    onQosOneMessage: async (message: Readonly<{ messageId: number }>) => {
      running += 1;
      if (running > 1) overlapped = true;
      delivered.push(message.messageId);
      try {
        if (held) {
          const { promise, resolve } = Promise.withResolvers<void>();
          gates.push(resolve);
          await promise;
        }
      } finally {
        running -= 1;
      }
    },
  };
}

const invalidValues: readonly unknown[] = [0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY, '2', null, 2n];

test.each(invalidValues)('rejects receiveMaximum %s before the transport opens', async (receiveMaximum) => {
  let opened = 0;
  const transport: ByteTransport = {
    name: 'probe',
    async open() {
      opened += 1;
      await Promise.resolve();
      throw new Error('The transport must not open');
    },
  };
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Removing it would cost developer experience. The test hands the client a value that the declared type forbids, as an untyped caller can, and every other way to pass it is another assertion.
  const options = { clientId: 'invalid', onQosOneMessage() {}, receiveMaximum } as unknown as ByteClientOptions<Buffer>;
  await expect(createByteClient(transport, options, nodePlatform).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT receiveMaximum must be an integer from 1 to 65535',
  });
  expect(opened).toBe(0);
});

test.each([
  [{ receiveMaximum: 2 }, 'MQTT receiveMaximum needs onQosOneMessage'],
  [{ receiveMaximum: 1, onMessage() {} }, 'MQTT receiveMaximum needs onQosOneMessage'],
  [
    { receiveMaximum: 2, onQosOneMessage() {}, onQosTwoMessage() {} },
    'MQTT receiveMaximum above 1 does not support onQosTwoMessage',
  ],
] as const)('rejects %o before the transport opens', async (settings, message) => {
  let opened = 0;
  const transport: ByteTransport = {
    name: 'probe',
    async open() {
      opened += 1;
      await Promise.resolve();
      throw new Error('The transport must not open');
    },
  };
  await expect(createByteClient(transport, { clientId: 'invalid', ...settings }, nodePlatform).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message,
  });
  expect(opened).toBe(0);
  let sent = 0;
  await expect(
    connectPortable(
      {
        async send() {
          sent += 1;
          await Promise.resolve();
        },
        listen() {
          return () => {};
        },
        async close() {},
      },
      { clientId: 'invalid', ...settings },
    ),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message });
  expect(sent).toBe(0);
});

test.each([1, 2, 7, 65_535])('advertises receiveMaximum %i in CONNECT', async (receiveMaximum) => {
  const broker = await peer({ receiveMaximum, onQosOneMessage() {} });
  expect(broker.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
  await broker.client.disconnect();
});

test('keeps Receive Maximum 1 when the option is omitted and accepts 1 beside a QoS 2 handler', async () => {
  const omitted = await peer({ onQosOneMessage() {} });
  expect(omitted.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await omitted.client.disconnect();
  const withQosTwo = await peer({ receiveMaximum: 1, onQosOneMessage() {}, onQosTwoMessage() {} });
  expect(withQosTwo.sent[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await withQosTwo.client.disconnect();
  const without = await peer({ onMessage() {} });
  expect(without.sent[0]).not.toHaveProperty('receiveMaximum');
  await without.client.disconnect();
});

test('lets the broker fill the window and runs one handler at a time with PUBACKs in arrival order', async () => {
  const handler = sequentialHandler(true);
  const broker = await peer({ receiveMaximum: 3, onQosOneMessage: handler.onQosOneMessage });
  for (const messageId of [5, 3, 9]) broker.receive(publication(messageId));
  await broker.client.ping();
  expect(handler.delivered).toEqual([5]);
  expect(pubacks(broker.sent)).toEqual([]);
  handler.releaseNext();
  await setImmediate();
  expect(handler.delivered).toEqual([5, 3]);
  expect(pubacks(broker.sent)).toEqual([5]);
  broker.receive(publication(11));
  handler.releaseNext();
  await setImmediate();
  handler.releaseNext();
  await setImmediate();
  handler.releaseNext();
  await setImmediate();
  expect(handler.delivered).toEqual([5, 3, 9, 11]);
  expect(pubacks(broker.sent)).toEqual([5, 3, 9, 11]);
  expect(handler.overlapped).toBe(false);
  await broker.client.ping();
  await broker.client.disconnect();
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const write = gate();
  const handler = sequentialHandler(false);
  const broker = await peer({ receiveMaximum: 2, onQosOneMessage: handler.onQosOneMessage }, write.promise);
  try {
    broker.receive(publication(1));
    await setImmediate();
    expect(pubacks(broker.sent)).toEqual([1]);
    broker.receive(publication(2));
    broker.receive(publication(3));
    await broker.client.ping();
    expect(handler.delivered).toEqual([1]);
    write.release();
    await setImmediate();
    expect(handler.delivered).toEqual([1, 2, 3]);
    expect(pubacks(broker.sent)).toEqual([1, 2, 3]);
    expect(handler.overlapped).toBe(false);
    await broker.client.disconnect();
  } finally {
    write.release();
  }
});

test('a PUBLISH beyond the window gets DISCONNECT 0x93 even while a PUBACK write is pending', async () => {
  const write = gate();
  const handler = sequentialHandler(false);
  const broker = await peer({ receiveMaximum: 2, onQosOneMessage: handler.onQosOneMessage }, write.promise);
  try {
    broker.receive(publication(1));
    await setImmediate();
    for (const messageId of [2, 3, 4]) broker.receive(publication(messageId));
    await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
    expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
    expect(broker.closes).toEqual([true]);
  } finally {
    write.release();
  }
  await setImmediate();
  expect(handler.delivered).toEqual([1]);
  expect(pubacks(broker.sent)).toEqual([1]);
});

test('termination by an excess PUBLISH drops the queue and the late handler outcome', async () => {
  const handler = sequentialHandler(true);
  const broker = await peer({ receiveMaximum: 3, onQosOneMessage: handler.onQosOneMessage });
  for (const messageId of [1, 2, 3, 4]) broker.receive(publication(messageId));
  await expect(broker.client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(broker.sent[broker.sent.length - 1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x93 });
  expect(broker.closes).toEqual([true]);
  const written = broker.sent.length;
  handler.releaseAll();
  await setImmediate();
  await setImmediate();
  expect(handler.delivered).toEqual([1]);
  expect(broker.sent).toHaveLength(written);
  expect(pubacks(broker.sent)).toEqual([]);
});

test('disconnect drops the queue, and a handler that settles later sends no PUBACK', async () => {
  const handler = sequentialHandler(true);
  const broker = await peer({ receiveMaximum: 3, onQosOneMessage: handler.onQosOneMessage });
  for (const messageId of [1, 2, 3]) broker.receive(publication(messageId));
  await setImmediate();
  await broker.client.disconnect();
  handler.releaseAll();
  await setImmediate();
  await setImmediate();
  expect(handler.delivered).toEqual([1]);
  expect(commands(broker.sent)).toEqual(['connect', 'disconnect']);
});

test('a failing handler ends the session without delivering the queue', async () => {
  const failure = new Error('handler failed');
  const delivered: number[] = [];
  const broker = await peer({
    receiveMaximum: 3,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      throw failure;
    },
  });
  for (const messageId of [1, 2, 3]) broker.receive(publication(messageId));
  await setImmediate();
  await expect(broker.client.ping()).rejects.toBe(failure);
  expect(delivered).toEqual([1]);
  expect(pubacks(broker.sent)).toEqual([]);
});

function wire(packet: Readonly<Record<string, unknown>>): Buffer {
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Removing it would cost developer experience. mqtt-packet declares a union of packet shapes that a plain broker fixture literal does not narrow to, and the alternative is one typed literal per packet kind.
  return generate(packet as unknown as Parameters<typeof generate>[0], { protocolVersion: 5 });
}

test('takes a full window that arrives in the same chunk as CONNACK', async () => {
  const handler = sequentialHandler(false);
  const written: WirePacket[] = [];
  const decoder = new PacketDecoder();
  let inbound: ByteInbound | undefined;
  const transport: ByteTransport = {
    name: 'memory',
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture keeps `peer` and calls `bytes` on it, which hands input to the session. A read-only parameter type would be false.
    async open(peer: ByteInbound) {
      inbound = peer;
      await Promise.resolve();
      return {
        bufferedBytes: 0,
        async write(chunk: ReadonlyBytes) {
          for (const packet of decoder.push(chunk)) {
            written.push(packet);
            if (packet.cmd === 'connect')
              inbound?.bytes(
                Buffer.concat([
                  wire({ cmd: 'connack', reasonCode: 0, sessionPresent: false }),
                  ...[4, 5, 6, 7].map((messageId) =>
                    wire({ cmd: 'publish', topic: 'a', payload: Buffer.from('x'), qos: 1, messageId, dup: false, retain: false }),
                  ),
                ]),
              );
          }
          await Promise.resolve();
        },
        async close() {},
      };
    },
  };
  const client = await createByteClient(
    transport,
    { clientId: 'same-chunk', receiveMaximum: 4, onQosOneMessage: handler.onQosOneMessage },
    nodePlatform,
  ).connect();
  expect(written[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 4 });
  await setImmediate();
  await setImmediate();
  expect(handler.delivered).toEqual([4, 5, 6, 7]);
  expect(pubacks(written)).toEqual([4, 5, 6, 7]);
  expect(handler.overlapped).toBe(false);
  await client.disconnect();
});

import { expect, test } from 'vitest';
import type { ByteTransport } from '../src/byteTransport.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { createTransportClient, type SessionEnd } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import type { ClientPacket } from '../src/wireCodec.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';

const noop = (): void => {};

function publication(messageId: number): Delivery {
  return { cmd: 'publish', topic: 'a', payload: String(messageId), qos: 1, messageId };
}

function gate() {
  const { promise, resolve: release } = Promise.withResolvers<void>();
  return { release, promise };
}

/** A client whose QoS 1 handler records each delivery and waits for `hold` when one is set. */
async function open(
  options: Readonly<{ receiveMaximum?: number; onQosTwoMessage?: () => void }>,
  script: Readonly<ExchangeScript> = {},
  hold?: Readonly<Promise<void>>,
) {
  const peer = exchangeBroker(script);
  const delivered: number[] = [];
  const ends: SessionEnd[] = [];
  let running = 0;
  let mostRunning = 0;
  const session = await createTransportClient(peer.transport, {
    clientId: 'window',
    onSessionEnd(event) {
      ends.push(event);
    },
    async onQosOneMessage(message: Readonly<{ messageId: number }>) {
      running += 1;
      mostRunning = Math.max(mostRunning, running);
      delivered.push(message.messageId);
      try {
        await hold;
      } finally {
        running -= 1;
      }
    },
    ...options,
  }).connect();
  return { peer, session, connection: peer.connection(0), delivered, ends, mostRunning: () => mostRunning };
}

function pubacks(peer: Readonly<{ sent: (index: number) => string[] }>): string[] {
  return peer.sent(0).filter((line) => line.startsWith('puback'));
}

const invalid = [
  { name: 'zero', options: { receiveMaximum: 0, onQosOneMessage: noop } },
  { name: 'above 65,535', options: { receiveMaximum: 65_536, onQosOneMessage: noop } },
  { name: 'a fraction', options: { receiveMaximum: 1.5, onQosOneMessage: noop } },
  { name: 'NaN', options: { receiveMaximum: Number.NaN, onQosOneMessage: noop } },
  { name: 'a string', options: { receiveMaximum: '2', onQosOneMessage: noop } },
  { name: 'no onQosOneMessage', options: { receiveMaximum: 1 } },
  { name: 'no onQosOneMessage and a large value', options: { receiveMaximum: 10, onMessage: noop } },
  { name: 'onQosTwoMessage above 1', options: { receiveMaximum: 2, onQosOneMessage: noop, onQosTwoMessage: noop } },
] as const;

test.each(invalid)(
  'rejects receiveMaximum with $name before the transport opens',
  async ({ options }: Readonly<{ options: Readonly<Record<string, unknown>> }>) => {
    let opens = 0;
    const transport: ByteTransport = {
      name: 'Unopened',
      async open() {
        opens += 1;
        await Promise.resolve();
        throw new Error('The transport must not open');
      },
    };
    const client = createTransportClient(transport, { clientId: 'invalid', ...options });
    await expect(client.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    expect(opens).toBe(0);
  },
);

test('the portable client rejects an invalid receiveMaximum before it listens or writes CONNECT', async () => {
  const calls: string[] = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      calls.push(packet.cmd);
      await Promise.resolve();
    },
    listen() {
      calls.push('listen');
      return () => {};
    },
    async close() {
      calls.push('close');
      await Promise.resolve();
    },
  };
  await expect(
    connectPortable(transport, { clientId: 'invalid', receiveMaximum: 3, onQosOneMessage: noop, onQosTwoMessage: noop }),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(calls).not.toContain('listen');
  expect(calls).not.toContain('connect');
});

test.each([1, 2, 65_535])('advertises receiveMaximum %i exactly in CONNECT', async (receiveMaximum) => {
  const { connection, session } = await open({ receiveMaximum });
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum });
  await session.disconnect();
});

test('a receiveMaximum of 1 still works with onQosTwoMessage', async () => {
  const { connection, session } = await open({ receiveMaximum: 1, onQosTwoMessage: noop });
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await session.disconnect();
});

test('omitting receiveMaximum keeps the advertised window of one and its overflow check', async () => {
  const held = gate();
  const { connection, session, delivered } = await open({}, {}, held.promise);
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  connection.deliver(publication(1));
  connection.deliver(publication(2));
  await settle();
  await expect(session.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(delivered).toEqual([1]);
  held.release();
});

test('fills the window from the CONNACK chunk and acknowledges in arrival order with one handler at a time', async () => {
  const held = gate();
  const { peer, session, delivered, mostRunning } = await open(
    { receiveMaximum: 3 },
    { answer: (packet) => (packet.cmd === 'connect' ? [publication(5), publication(3), publication(9)] : undefined) },
    held.promise,
  );
  await settle();
  expect(delivered).toEqual([5]);
  expect(pubacks(peer)).toEqual([]);
  held.release();
  await settle();
  expect(delivered).toEqual([5, 3, 9]);
  expect(pubacks(peer)).toEqual(['puback 5', 'puback 3', 'puback 9']);
  expect(mostRunning()).toBe(1);
  await session.ping();
  await session.disconnect();
});

test('a window publication that overflows the CONNACK chunk fails connect with DISCONNECT 0x93', async () => {
  const peer = exchangeBroker({
    answer: (packet) => (packet.cmd === 'connect' ? [publication(1), publication(2), publication(3)] : undefined),
  });
  const delivered: number[] = [];
  const connecting = createTransportClient(peer.transport, {
    clientId: 'window',
    receiveMaximum: 2,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
    },
  }).connect();
  await expect(connecting).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await settle();
  expect(peer.connection(0).frames).toEqual([[0xe0, 1, 0x93]]);
  expect(delivered).toEqual([]);
  expect(pubacks(peer)).toEqual([]);
});

test('a submitted PUBACK frees its slot while its write is still pending', async () => {
  const { peer, session, connection, delivered } = await open(
    { receiveMaximum: 2 },
    { hold: (packet) => packet.cmd === 'puback' && packet.messageId === 1 },
  );
  connection.deliver(publication(1));
  await settle();
  expect(pubacks(peer)).toEqual(['puback 1']);
  connection.deliver(publication(2));
  connection.deliver(publication(3));
  await settle();
  await expect(session.ping()).resolves.toBeUndefined();
  peer.releaseWrites();
  await settle();
  expect(delivered).toEqual([1, 2, 3]);
  expect(pubacks(peer)).toEqual(['puback 1', 'puback 2', 'puback 3']);
  await session.disconnect();
});

test('exceeding the window ends the session, and neither the queue nor the settling handler delivers or acknowledges', async () => {
  const held = gate();
  const { peer, session, connection, delivered, ends } = await open({ receiveMaximum: 3 }, {}, held.promise);
  for (const messageId of [1, 2, 3, 4]) connection.deliver(publication(messageId));
  await settle();
  const failure = await session.ping().catch((error: unknown) => error);
  expect(failure).toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(connection.frames).toEqual([[0xe0, 1, 0x93]]);
  expect(connection.closes).toEqual([true]);
  held.release();
  await settle();
  expect(delivered).toEqual([1]);
  expect(pubacks(peer)).toEqual([]);
  expect(ends).toEqual([{ kind: 'error', error: failure }]);
});

test('the window counts the publication in the handler until its PUBACK is submitted', async () => {
  const held = gate();
  const { session, connection, delivered } = await open({ receiveMaximum: 2 }, {}, held.promise);
  connection.deliver(publication(1));
  connection.deliver(publication(2));
  await settle();
  await expect(session.ping()).resolves.toBeUndefined();
  connection.deliver(publication(3));
  await settle();
  await expect(session.ping()).rejects.toMatchObject({ reasonCode: 0x93 });
  held.release();
  await settle();
  expect(delivered).toEqual([1]);
});

test('disconnect stops the queued publications and the handler that settles after it', async () => {
  const held = gate();
  const { peer, session, connection, delivered } = await open({ receiveMaximum: 4 }, {}, held.promise);
  for (const messageId of [1, 2, 3]) connection.deliver(publication(messageId));
  await settle();
  await session.disconnect();
  held.release();
  await settle();
  expect(delivered).toEqual([1]);
  expect(pubacks(peer)).toEqual([]);
  expect(connection.closes).toEqual([false]);
});

test('a failed handler ends the session without delivering the queued publications', async () => {
  const failure = new Error('handler failed');
  const peer = exchangeBroker();
  const delivered: number[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'window',
    receiveMaximum: 3,
    onQosOneMessage(message: Readonly<{ messageId: number }>) {
      delivered.push(message.messageId);
      throw failure;
    },
  }).connect();
  const connection = peer.connection(0);
  for (const messageId of [1, 2, 3]) connection.deliver(publication(messageId));
  await settle();
  await expect(session.ping()).rejects.toBe(failure);
  expect(delivered).toEqual([1]);
  expect(pubacks(peer)).toEqual([]);
});

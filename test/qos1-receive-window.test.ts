import { expect, test } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import type { ClientPacket } from '../src/codec.js';
import { createTcpClient } from '../src/index.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { createTransportClient, type ClientSession } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';

const noop = (): void => {};

function publication(messageId: number): Delivery {
  return { cmd: 'publish', topic: 'a', payload: 'm' + String(messageId), qos: 1, messageId };
}

/** Connect a client from `factory`, whose open would reach the returned broker or nothing that listens. */
function connectWith(factory: string, options: Readonly<Record<string, unknown>>) {
  const peer = exchangeBroker();
  const all = { ...options, clientId: 'window' };
  const create: unknown =
    factory === 'createTransportClient'
      ? Reflect.apply(createTransportClient, undefined, [peer.transport, all])
      : factory === 'createTcpClient'
        ? Reflect.apply(createTcpClient, undefined, [{ host: '127.0.0.1', port: 9, ...all }])
        : factory === 'createWebSocketClient'
          ? Reflect.apply(createWebSocketClient, undefined, [{ url: 'ws://127.0.0.1:9', ...all }])
          : Reflect.apply(createBrowserClient, undefined, [{ url: 'ws://127.0.0.1:9', ...all }]);
  if (typeof create !== 'object' || create === null || !('connect' in create) || typeof create.connect !== 'function')
    throw new Error('Expected a client factory');
  const connecting: unknown = Reflect.apply(create.connect, create, []);
  return { peer, connecting };
}

const factories = ['createTransportClient', 'createTcpClient', 'createWebSocketClient', 'createBrowserClient'] as const;

const invalid = [
  { name: '0', value: 0, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: '65536', value: 65_536, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: '1.5', value: 1.5, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: '-1', value: -1, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'NaN', value: Number.NaN, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'Infinity', value: Number.POSITIVE_INFINITY, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'a string', value: '2', message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
  { name: 'null', value: null, message: 'MQTT receiveMaximum must be an integer from 1 to 65535' },
] as const;

test.each(factories.flatMap((factory) => invalid.map((entry) => ({ factory, ...entry }))))(
  '$factory rejects receiveMaximum $name before the transport opens',
  async ({ factory, value, message }: Readonly<{ factory: string; value: unknown; message: string }>) => {
    const { peer, connecting } = connectWith(factory, { onQosOneMessage: noop, receiveMaximum: value });
    // Port 9 is the discard service, which nothing here listens on. A connection attempt would fail with another error.
    await expect(connecting).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message,
    });
    expect(peer.connections).toEqual([]);
  },
);

const unsupported = [
  { name: 'without a handler', handlers: {}, value: 1, message: 'MQTT receiveMaximum needs onQosOneMessage' },
  { name: 'with only onMessage', handlers: { onMessage: noop }, value: 5, message: 'MQTT receiveMaximum needs onQosOneMessage' },
  {
    name: 'above 1 with onQosTwoMessage',
    handlers: { onQosOneMessage: noop, onQosTwoMessage: noop },
    value: 2,
    message: 'MQTT receiveMaximum above 1 does not support onQosTwoMessage',
  },
] as const;

test.each(factories.flatMap((factory) => unsupported.map((entry) => ({ factory, ...entry }))))(
  '$factory rejects receiveMaximum $name before the transport opens',
  async ({
    factory,
    handlers,
    value,
    message,
  }: Readonly<{ factory: string; handlers: Readonly<Record<string, unknown>>; value: number; message: string }>) => {
    const { peer, connecting } = connectWith(factory, { ...handlers, receiveMaximum: value });
    await expect(connecting).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message,
    });
    expect(peer.connections).toEqual([]);
  },
);

test('connectPortable rejects an invalid receiveMaximum before it listens or sends', async () => {
  const calls: string[] = [];
  const transport: PacketTransport = {
    listen() {
      calls.push('listen');
      return noop;
    },
    async send() {
      calls.push('send');
      await Promise.resolve();
    },
    async close() {
      calls.push('close');
      await Promise.resolve();
    },
  };
  await expect(connectPortable(transport, { clientId: 'window', onQosOneMessage: noop, receiveMaximum: 0 })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  await expect(connectPortable(transport, { clientId: 'window', receiveMaximum: 2 })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(calls).toEqual([]);
});

test.each([
  { name: 'omitted with onQosOneMessage', one: true, two: false, value: undefined, advertised: 1 },
  { name: 'omitted with both handlers', one: true, two: true, value: undefined, advertised: 1 },
  { name: 'omitted without a handler', one: false, two: false, value: undefined, advertised: undefined },
  { name: '1 with onQosTwoMessage', one: true, two: true, value: 1, advertised: 1 },
  { name: '1', one: true, two: false, value: 1, advertised: 1 },
  { name: '3', one: true, two: false, value: 3, advertised: 3 },
  { name: '65535', one: true, two: false, value: 65_535, advertised: 65_535 },
] as const)(
  'CONNECT advertises Receive Maximum $advertised when receiveMaximum is $name',
  async ({
    one,
    two,
    value,
    advertised,
  }: Readonly<{ one: boolean; two: boolean; value: number | undefined; advertised: number | undefined }>) => {
    const peer = exchangeBroker();
    const session = await createTransportClient(peer.transport, {
      clientId: 'window',
      ...(one ? { onQosOneMessage: noop } : {}),
      ...(two ? { onQosTwoMessage: noop } : {}),
      ...(value === undefined ? {} : { receiveMaximum: value }),
    }).connect();
    const [connect] = peer.connection(0).packets;
    expect(connect).toMatchObject({ cmd: 'connect' });
    expect(connect !== undefined && 'receiveMaximum' in connect ? connect.receiveMaximum : undefined).toBe(advertised);
    await session.disconnect();
  },
);

/**
 * A client with `receiveMaximum` whose handler calls stay pending until the test settles them, oldest first. `calls`
 * lists the Packet Identifier of each call, and `active` the most calls that ran at once.
 */
function windowed(receiveMaximum: number, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const calls: number[] = [];
  const pending: Readonly<{ resolve: () => void; reject: (reason: Readonly<Error>) => void }>[] = [];
  let running = 0;
  let active = 0;
  const connect = async (): Promise<ClientSession> =>
    createTransportClient(peer.transport, {
      clientId: 'window',
      receiveMaximum,
      async onQosOneMessage({ messageId }: Readonly<{ messageId: number }>) {
        calls.push(messageId);
        active = Math.max(active, ++running);
        try {
          await new Promise<void>((resolve, reject) => {
            pending.push({ resolve, reject });
          });
        } finally {
          running--;
        }
      },
    }).connect();
  const next = () => {
    const call = pending.shift();
    if (call === undefined) throw new Error('No pending handler call');
    return call;
  };
  const pubacks = () => peer.sent(0).filter((packet) => packet.startsWith('puback'));
  const disconnects = () => peer.connection(0).packets.filter((packet: ReadonlyDeep<ClientPacket>) => packet.cmd === 'disconnect');
  return {
    peer,
    calls,
    connect,
    pubacks,
    disconnects,
    fulfill: () => {
      next().resolve();
    },
    fail: () => {
      next().reject(new Error('handler failed'));
    },
    get active() {
      return active;
    },
    get waiting() {
      return pending.length;
    },
  };
}

test('the broker fills the window in the CONNACK chunk and the handlers run one at a time with ordered PUBACKs', async () => {
  const client = windowed(3, {
    answer: (packet) => (packet.cmd === 'connect' ? [publication(1), publication(2), publication(3)] : undefined),
  });
  const session = await client.connect();
  await settle();
  expect(client.calls).toEqual([1]);
  for (const expected of [
    [1, 2],
    [1, 2, 3],
    [1, 2, 3],
  ]) {
    client.fulfill();
    await settle();
    expect(client.calls).toEqual(expected);
  }
  expect(client.pubacks()).toEqual(['puback 1', 'puback 2', 'puback 3']);
  expect(client.active).toBe(1);
  expect(client.disconnects()).toEqual([]);
  await session.disconnect();
});

test('a broker that exceeds the window in the CONNACK chunk gets DISCONNECT 0x93 and no delivery', async () => {
  const client = windowed(2, {
    answer: (packet) => (packet.cmd === 'connect' ? [publication(1), publication(2), publication(3)] : undefined),
  });
  await expect(client.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  await settle();
  expect(client.disconnects()).toEqual([{ cmd: 'disconnect', reasonCode: 0x93 }]);
  expect(client.peer.connection(0).closes).toEqual([true]);
  expect(client.calls).toEqual([]);
  expect(client.pubacks()).toEqual([]);
});

test('a broker may fill the window while one handler runs and the rest wait in arrival order', async () => {
  const client = windowed(4);
  const session = await client.connect();
  const broker = client.peer.connection(0);
  for (const messageId of [9, 4, 7, 1]) broker.deliver(publication(messageId));
  await settle();
  expect(client.calls).toEqual([9]);
  for (let index = 0; index < 4; index++) {
    client.fulfill();
    await settle();
  }
  expect(client.calls).toEqual([9, 4, 7, 1]);
  expect(client.pubacks()).toEqual(['puback 9', 'puback 4', 'puback 7', 'puback 1']);
  expect(client.active).toBe(1);
  await session.ping();
  await session.disconnect();
});

test('a submitted PUBACK frees its slot while its write is pending', async () => {
  const client = windowed(2, { hold: (packet) => packet.cmd === 'puback' });
  const session = await client.connect();
  const broker = client.peer.connection(0);
  broker.deliver(publication(1));
  broker.deliver(publication(2));
  await settle();
  client.fulfill();
  await settle();
  // PUBACK 1 is written but its write is pending, so the handler for 2 runs and the window has room for 3.
  expect(client.pubacks()).toEqual(['puback 1']);
  expect(client.calls).toEqual([1, 2]);
  broker.deliver(publication(3));
  await settle();
  client.fulfill();
  await settle();
  expect(client.pubacks()).toEqual(['puback 1', 'puback 2']);
  expect(client.calls).toEqual([1, 2, 3]);
  client.fulfill();
  await settle();
  expect(client.pubacks()).toEqual(['puback 1', 'puback 2', 'puback 3']);
  expect(client.disconnects()).toEqual([]);
  client.peer.releaseWrites();
  await settle();
  expect(client.active).toBe(1);
  await session.ping();
  await session.disconnect();
});

test('a PUBLISH beyond the window while a PUBACK write is pending gets DISCONNECT 0x93', async () => {
  const client = windowed(2, { hold: (packet) => packet.cmd === 'puback' });
  const session = await client.connect();
  const broker = client.peer.connection(0);
  for (const messageId of [1, 2]) broker.deliver(publication(messageId));
  await settle();
  client.fulfill();
  await settle();
  for (const messageId of [3, 4]) broker.deliver(publication(messageId));
  await settle();
  await expect(session.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(client.disconnects()).toEqual([{ cmd: 'disconnect', reasonCode: 0x93 }]);
  client.fulfill();
  client.peer.releaseWrites();
  await settle();
  expect(client.calls).toEqual([1, 2]);
  expect(client.pubacks()).toEqual(['puback 1']);
});

test('an overflow fences the running handler and the waiting publications', async () => {
  const client = windowed(3);
  const session = await client.connect();
  const broker = client.peer.connection(0);
  for (const messageId of [1, 2, 3, 4]) broker.deliver(publication(messageId));
  await settle();
  await expect(session.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
  expect(client.disconnects()).toEqual([{ cmd: 'disconnect', reasonCode: 0x93 }]);
  expect(client.peer.connection(0).closes).toEqual([true]);
  // The handler that settles after the end sends no PUBACK, and no waiting publication reaches a handler.
  client.fulfill();
  await settle();
  expect(client.calls).toEqual([1]);
  expect(client.pubacks()).toEqual([]);
  expect(client.waiting).toBe(0);
});

test.each(['transport end', 'handler rejection'] as const)('a %s fences the waiting publications of the window', async (end) => {
  const client = windowed(3);
  const session = await client.connect();
  const broker = client.peer.connection(0);
  for (const messageId of [1, 2, 3]) broker.deliver(publication(messageId));
  await settle();
  if (end === 'transport end') {
    broker.end();
    await settle();
    client.fulfill();
  } else client.fail();
  await settle();
  await expect(session.ping()).rejects.toBeInstanceOf(Error);
  expect(client.calls).toEqual([1]);
  expect(client.pubacks()).toEqual([]);
  expect(client.waiting).toBe(0);
});

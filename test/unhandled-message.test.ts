import { expect, test } from 'vitest';
import {
  createSessionState,
  createTransportClient,
  type ByteClientOptions,
  type ClientDiagnostic,
  type SessionEnd,
  type ReceivedMessage,
} from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';

const noop = (): void => {};

function publication(qos: 1 | 2, messageId: number, topic = 'a', dup = false): Delivery {
  return { cmd: 'publish', topic, payload: 'x', qos, messageId, dup };
}

async function open(options: ReadonlyDeep<Partial<ByteClientOptions>>, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const ends: SessionEnd[] = [];
  const unhandled: ClientDiagnostic[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    onSessionEnd(event) {
      ends.push(event);
    },
    onDiagnostic(event) {
      if (event.kind === 'refused' || event.kind === 'dropped') unhandled.push(event);
    },
    ...options,
  }).connect();
  return { peer, session, connection: peer.connection(0), ends, unhandled };
}

test('onMessage receives every QoS, and the client can subscribe at QoS 2', async () => {
  const messages: string[] = [];
  const { session, connection, unhandled } = await open({
    onMessage(message: Readonly<Pick<ReceivedMessage, 'topic' | 'qos'>>) {
      messages.push(message.topic + String(message.qos));
    },
  });
  await session.subscribe('a', { qos: 2 });
  connection.deliver({ cmd: 'publish', topic: 'a', payload: 'x' });
  connection.deliver(publication(1, 3));
  connection.deliver(publication(2, 4));
  await settle();
  expect(messages).toEqual(['a0', 'a1', 'a2']);
  expect(connection.frames.slice(1)).toEqual([
    [0x40, 2, 0, 3],
    [0x50, 2, 0, 4],
  ]);
  expect(unhandled).toEqual([]);
  await session.disconnect();
});

test('onMessage in the options gets only what no subscription handler takes', async () => {
  const calls: string[] = [];
  const record =
    (name: string) =>
    ({ topic, qos }: Readonly<Pick<ReceivedMessage, 'topic' | 'qos'>>): void => {
      calls.push(`${name} ${topic}${String(qos)}`);
    };
  const { session, connection } = await open({ onMessage: record('options') });
  await session.subscribe('sub', { qos: 2, onMessage: record('subscription') });
  for (const topic of ['sub', 'other']) {
    connection.deliver({ cmd: 'publish', topic, payload: 'x' });
    connection.deliver(publication(1, 1, topic));
    await settle();
    connection.deliver(publication(2, 2, topic));
    await settle();
    connection.deliver({ cmd: 'pubrel', messageId: 2, reasonCode: 0 });
    await settle();
  }
  expect(calls).toEqual([
    ...['subscription sub0', 'subscription sub1', 'subscription sub2'],
    ...['options other0', 'options other1', 'options other2'],
  ]);
  await session.disconnect();
});

test.each([0, 1, 2] as const)('a rejecting onMessage ends the session at QoS %i without an acknowledgment', async (qos) => {
  const failure = new Error('not stored');
  const { connection, ends } = await open({
    async onMessage() {
      await Promise.reject(failure);
    },
  });
  connection.deliver(qos === 0 ? { cmd: 'publish', topic: 'a', payload: 'x' } : publication(qos, 5));
  await settle();
  expect(connection.frames).toEqual([]);
  expect(ends).toEqual([{ kind: 'error', error: failure }]);
});

test('a subscription handler takes messages above the handlers in the options', async () => {
  const topics: string[] = [];
  const { session, connection, unhandled } = await open({});
  await session.subscribe('a', {
    onMessage({ topic }: Readonly<{ topic: string }>) {
      topics.push(topic);
    },
  });
  connection.deliver(publication(1, 6));
  connection.deliver(publication(2, 7));
  await settle();
  expect(topics).toEqual(['a', 'a']);
  expect(connection.frames.slice(-2)).toEqual([
    [0x40, 2, 0, 6],
    [0x50, 2, 0, 7],
  ]);
  expect(unhandled).toEqual([]);
  await session.disconnect();
});

test('the answer to a message without a handler waits for the handler of an earlier message and leaves in arrival order', async () => {
  let finish = noop;
  const { session, connection } = await open({
    async onMessage({ messageId }: Readonly<{ messageId?: number }>) {
      if (messageId !== 1) return;
      await new Promise<void>((resolve) => {
        finish = resolve;
      });
    },
  });
  for (const [qos, messageId] of [
    [1, 1],
    [2, 2],
    [1, 3],
    [2, 4],
  ] as const)
    connection.deliver(publication(qos, messageId));
  await settle();
  expect(connection.frames).toEqual([]);
  finish();
  await settle();
  await settle();
  // MQTT-4.6.0-2 and MQTT-4.6.0-3.
  expect(connection.frames).toEqual([
    [0x40, 2, 0, 1],
    [0x50, 2, 0, 2],
    [0x40, 2, 0, 3],
    [0x50, 2, 0, 4],
  ]);
  await session.disconnect();
});

test('a refused QoS 1 message and a dropped QoS 2 message free their Packet Identifier and their place', async () => {
  const { session, connection, unhandled } = await open({ receiveMaximum: 1 });
  for (const qos of [2, 1, 2] as const) {
    connection.deliver(publication(qos, 9));
    await settle();
    if (qos === 2) connection.deliver({ cmd: 'pubrel', messageId: 9, reasonCode: 0 });
    await settle();
  }
  const accepted = [
    [0x50, 2, 0, 9],
    [0x70, 2, 0, 9],
  ];
  expect(connection.frames).toEqual([...accepted, [0x40, 3, 0, 9, 0x83], ...accepted]);
  expect(unhandled).toEqual([
    { kind: 'dropped', qos: 2 },
    { kind: 'refused', qos: 1 },
    { kind: 'dropped', qos: 2 },
  ]);
  await session.disconnect();
});

test('a duplicate of a dropped message is answered and not reported again', async () => {
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
  const events: ClientDiagnostic[] = [];
  const options: ByteClientOptions = {
    clientId: 'receiver',
    sessionExpiryInterval: 60,
    sessionState: createSessionState(),
    onDiagnostic(event) {
      if (event.kind === 'dropped') events.push(event);
    },
  };
  await createTransportClient(peer.transport, options).connect();
  peer.connection(0).deliver(publication(2, 7));
  await settle();
  peer.connection(0).deliver(publication(2, 7, 'a', true));
  await settle();
  peer.connection(0).end();
  await settle();
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  peer.connection(1).deliver(publication(2, 7, 'a', true));
  await settle();
  const pubrec = [0x50, 2, 0, 7];
  expect(peer.connection(0).frames).toEqual([pubrec, pubrec]);
  expect(peer.connection(1).frames).toEqual([pubrec]);
  expect(events).toEqual([{ kind: 'dropped', qos: 2 }]);
  await second.disconnect();
});

test('a dropped message is reported when its PUBREC cannot be written', async () => {
  const { connection, ends, unhandled } = await open(
    {},
    { fail: ({ cmd }) => (cmd === 'pubrec' ? new Error('write failed') : undefined) },
  );
  connection.deliver(publication(2, 1));
  await settle();
  expect(ends).toMatchObject([{ kind: 'error' }]);
  expect(unhandled).toEqual([{ kind: 'dropped', qos: 2 }]);
});

test('a client that refuses sends its Receive Maximum and enforces it', async () => {
  const { connection, session } = await open({ receiveMaximum: 2 }, { hold: ({ cmd }) => cmd === 'puback' });
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 2 });
  connection.deliver(publication(1, 1));
  await settle();
  // The write of the first PUBACK is pending. The peer has it, so two more fit, and they wait for the write.
  for (const messageId of [2, 3]) connection.deliver(publication(1, messageId));
  await settle();
  expect(connection.frames).toEqual([[0x40, 3, 0, 1, 0x83]]);
  connection.deliver(publication(1, 4));
  await settle();
  await expect(session.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
});

test('a dropped message replaces the record of an earlier message with the same Packet Identifier', async () => {
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
  const dropped: ClientDiagnostic[] = [];
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState: createSessionState() };
  await createTransportClient(peer.transport, { ...options, onMessage: noop }).connect();
  peer.connection(0).deliver(publication(2, 7));
  await settle();
  peer.connection(0).end();
  await settle();
  const second = await createTransportClient(peer.transport, {
    ...options,
    cleanStart: false,
    onDiagnostic(event) {
      if (event.kind === 'dropped') dropped.push(event);
    },
  }).connect();
  // Without DUP it is a new message (MQTT-3.3.1-1).
  peer.connection(1).deliver(publication(2, 7, 'new'));
  await settle();
  expect(peer.connection(1).frames).toEqual([[0x50, 2, 0, 7]]);
  expect(dropped).toHaveLength(1);
  await second.disconnect();
});

test('a client without a handler answers the duplicate of a message that an earlier connection delivered', async () => {
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState: createSessionState() };
  await createTransportClient(peer.transport, { ...options, onMessage: noop }).connect();
  peer.connection(0).deliver(publication(2, 7));
  await settle();
  peer.connection(0).end();
  await settle();
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  // The same message again, because the broker did not read the PUBREC.
  peer.connection(1).deliver(publication(2, 7, 'a', true));
  await settle();
  expect(peer.connection(1).frames).toEqual([[0x50, 2, 0, 7]]);
  await second.disconnect();
});

test('a refusal whose write fails ends the session and is not reported', async () => {
  const failure = new Error('write failed');
  const { connection, ends, unhandled } = await open({}, { fail: ({ cmd }) => (cmd === 'puback' ? failure : undefined) });
  connection.deliver(publication(1, 1));
  await settle();
  expect(ends).toMatchObject([{ kind: 'error' }]);
  expect(unhandled).toEqual([]);
});

test('a message dropped before disconnect() still gets its PUBREC', async () => {
  const { session, connection } = await open({});
  connection.deliver(publication(2, 1));
  await session.disconnect();
  expect(connection.frames).toEqual([
    [0x50, 2, 0, 1],
    [0xe0, 0],
  ]);
});

test('a client without onMessage declines a broker that cannot receive the 5 bytes of a refusal', async () => {
  const connack = { connack: () => ({ maximumPacketSize: 4 }) };
  await expect(open({}, connack)).rejects.toMatchObject({ message: 'Unsupported broker Maximum Packet Size' });
  // This client never refuses a message, and its answers take 4 bytes.
  const { session, connection } = await open({ onMessage: noop }, connack);
  connection.deliver(publication(1, 1));
  await settle();
  connection.deliver(publication(2, 2));
  await settle();
  expect(connection.frames).toEqual([
    [0x40, 2, 0, 1],
    [0x50, 2, 0, 2],
  ]);
  await session.disconnect();
});

test.each([
  { maximumQoS: 0, handlers: {} },
  { maximumQoS: 1, handlers: { onMessage: noop } },
] as const)('a broker with Maximum QoS $maximumQoS and a 4-byte limit is fine for a client that never refuses', async (row) => {
  const { session } = await open(row.handlers, { connack: () => ({ maximumQoS: row.maximumQoS, maximumPacketSize: 4 }) });
  expect(session.connection).toMatchObject({ maximumQos: row.maximumQoS, maximumPacketSize: 4 });
  await session.disconnect();
});

test('the client checks the handler that it uses, also when an option is a getter that changes', async () => {
  let reads = 0;
  const peer = exchangeBroker();
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const earlier = await createTransportClient(peer.transport, { ...options, onMessage: noop }).connect();
  await earlier.subscribe('a', { qos: 1 });
  await earlier.disconnect();
  const client = createTransportClient(peer.transport, {
    ...options,
    cleanStart: false,
    get onMessage() {
      reads += 1;
      return reads === 1 ? undefined : noop;
    },
  });
  await expect(client.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(peer.connections).toHaveLength(1);
});

// MQTT 5 section 3.3.4: "it uses a DISCONNECT packet with Reason Code 0x9B (QoS not supported)".
test.each([
  { maximumQoS: 0, qos: 1 },
  { maximumQoS: 0, qos: 2 },
  { maximumQoS: 1, qos: 2 },
] as const)(
  'a QoS $qos PUBLISH from a broker with Maximum QoS $maximumQoS ends the session with 0x9B',
  async ({ maximumQoS, qos }) => {
    let calls = 0;
    const { connection, ends } = await open(
      {
        onMessage() {
          calls += 1;
        },
      },
      { connack: () => ({ maximumQoS }) },
    );
    connection.deliver(publication(qos, 1));
    await settle();
    expect(connection.frames).toEqual([[0xe0, 1, 0x9b]]);
    expect(calls).toBe(0);
    expect(ends).toMatchObject([
      {
        kind: 'error',
        error: { code: 'ERR_MQTT_PROTOCOL', message: `Inbound QoS ${String(qos)} PUBLISH exceeds the broker Maximum QoS` },
      },
    ]);
  },
);

test('the Maximum QoS counts for a PUBLISH in the same read as the CONNACK', async () => {
  const connecting = open(
    { onMessage: noop },
    { connack: () => ({ maximumQoS: 1 }), answer: ({ cmd }) => (cmd === 'connect' ? [publication(2, 1)] : undefined) },
  );
  await expect(connecting).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x9b });
});

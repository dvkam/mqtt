import { expect, test } from 'vitest';
import {
  createSessionState,
  createTransportClient,
  type ByteClientOptions,
  type ClientDiagnostic,
  type SessionEnd,
  type SubscriptionMessage,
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
  const refused: ClientDiagnostic[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    onSessionEnd(event) {
      ends.push(event);
    },
    onDiagnostic(event) {
      if (event.kind === 'refused') refused.push(event);
    },
    ...options,
  }).connect();
  return { peer, session, connection: peer.connection(0), ends, refused };
}

test('onUnhandledMessage alone receives every QoS, and the client can subscribe at QoS 2', async () => {
  const messages: string[] = [];
  const { session, connection, refused } = await open({
    onUnhandledMessage(message: Readonly<Pick<SubscriptionMessage, 'topic' | 'qos'>>) {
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
  expect(refused).toEqual([]);
  await session.disconnect();
});

test('onUnhandledMessage gets only what no other handler takes', async () => {
  const calls: string[] = [];
  const record =
    (name: string) =>
    ({ topic, qos }: Readonly<Pick<SubscriptionMessage, 'topic' | 'qos'>>): void => {
      calls.push(`${name} ${topic}${String(qos)}`);
    };
  const { session, connection } = await open({ onQosOneMessage: record('one'), onUnhandledMessage: record('unhandled') });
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
    ...['unhandled other0', 'one other1', 'unhandled other2'],
  ]);
  await session.disconnect();
});

test.each([0, 1, 2] as const)(
  'a rejecting onUnhandledMessage ends the session at QoS %i without an acknowledgment',
  async (qos) => {
    const failure = new Error('not stored');
    const { connection, ends } = await open({
      async onUnhandledMessage() {
        await Promise.reject(failure);
      },
    });
    connection.deliver(qos === 0 ? { cmd: 'publish', topic: 'a', payload: 'x' } : publication(qos, 5));
    await settle();
    expect(connection.frames).toEqual([]);
    expect(ends).toEqual([{ kind: 'error', error: failure }]);
  },
);

test('a subscription handler takes a message above the handlers in the options', async () => {
  const topics: string[] = [];
  const { session, connection, refused } = await open({});
  await session.subscribe('a', {
    onMessage({ topic }: Readonly<{ topic: string }>) {
      topics.push(topic);
    },
  });
  connection.deliver(publication(1, 6));
  await settle();
  expect(topics).toEqual(['a']);
  expect(connection.frames.at(-1)).toEqual([0x40, 2, 0, 6]);
  expect(refused).toEqual([]);
  await session.disconnect();
});

test('a refusal waits for the handler of an earlier message and leaves in arrival order', async () => {
  let finish = noop;
  const { session, connection } = await open({
    async onQosOneMessage({ messageId }: Readonly<{ messageId: number }>) {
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
  // MQTT-4.6.0-2 and MQTT-4.6.0-3.
  expect(connection.frames).toEqual([
    [0x40, 2, 0, 1],
    [0x50, 3, 0, 2, 0x83],
    [0x40, 2, 0, 3],
    [0x50, 3, 0, 4, 0x83],
  ]);
  await session.disconnect();
});

test('a refused PUBREC frees the Packet Identifier and its place in the Receive Maximum', async () => {
  const { session, connection, refused } = await open({ receiveMaximum: 1 });
  for (const qos of [2, 2, 1, 2] as const) {
    connection.deliver(publication(qos, 9));
    await settle();
  }
  const negative = [0x50, 3, 0, 9, 0x83];
  expect(connection.frames).toEqual([negative, negative, [0x40, 3, 0, 9, 0x83], negative]);
  expect(refused.map((event) => 'qos' in event && event.qos)).toEqual([2, 2, 1, 2]);
  // The exchange ended with the PUBREC, so a PUBREL names nothing (MQTT 5 section 3.7.2.1).
  connection.deliver({ cmd: 'pubrel', messageId: 9, reasonCode: 0 });
  await settle();
  expect(connection.frames.at(-1)).toEqual([0x70, 3, 0, 9, 0x92]);
  await session.disconnect();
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

test('a refusal replaces the record of an earlier message with the same Packet Identifier', async () => {
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = createTransportClient(peer.transport, { ...options, onUnhandledMessage: noop });
  await first.connect();
  peer.connection(0).deliver(publication(2, 7));
  await settle();
  expect(peer.connection(0).frames).toEqual([[0x50, 2, 0, 7]]);
  peer.connection(0).end();
  await settle();
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  // Without DUP it is a new message (MQTT-3.3.1-1). The second PUBLISH is another new one whose first copy was lost.
  peer.connection(1).deliver(publication(2, 7, 'new'));
  await settle();
  peer.connection(1).deliver(publication(2, 7, 'newer', true));
  await settle();
  expect(peer.connection(1).frames).toEqual([
    [0x50, 3, 0, 7, 0x83],
    [0x50, 3, 0, 7, 0x83],
  ]);
  await second.disconnect();
});

test('a refusal keeps the success of a message that an earlier connection delivered', async () => {
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState: createSessionState() };
  await createTransportClient(peer.transport, { ...options, onUnhandledMessage: noop }).connect();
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
  const { connection, ends, refused } = await open({}, { fail: ({ cmd }) => (cmd === 'puback' ? failure : undefined) });
  connection.deliver(publication(1, 1));
  await settle();
  expect(ends).toMatchObject([{ kind: 'error' }]);
  expect(refused).toEqual([]);
});

test('disconnect() refuses nothing more', async () => {
  const { session, connection } = await open({});
  connection.deliver(publication(2, 1));
  await session.disconnect();
  expect(connection.frames).toEqual([[0xe0, 0]]);
});

test.each([
  ['no handler', {}],
  ['onQosOneMessage', { onQosOneMessage: noop }],
])(
  'a client with %s declines a broker that cannot receive the 5 bytes of a refusal',
  async (_name, handlers: Readonly<Pick<ByteClientOptions, 'onQosOneMessage'>>) => {
    const connack = { connack: () => ({ maximumPacketSize: 4 }) };
    await expect(open(handlers, connack)).rejects.toMatchObject({ message: 'Unsupported broker Maximum Packet Size' });
    // This client never refuses a message, and its answers take 4 bytes.
    const { session, connection } = await open({ ...handlers, onUnhandledMessage: noop }, connack);
    connection.deliver(publication(1, 1));
    await settle();
    expect(connection.frames).toEqual([[0x40, 2, 0, 1]]);
    await session.disconnect();
  },
);

test.each([
  { maximumQoS: 0, handlers: {} },
  { maximumQoS: 1, handlers: { onQosOneMessage: noop } },
] as const)('a broker with Maximum QoS $maximumQoS and a 4-byte limit is fine with handlers up to that QoS', async (row) => {
  const { session } = await open(row.handlers, { connack: () => ({ maximumQoS: row.maximumQoS, maximumPacketSize: 4 }) });
  expect(session.connection).toMatchObject({ maximumQos: row.maximumQoS, maximumPacketSize: 4 });
  await session.disconnect();
});

test('the client checks the handler that it uses, also when an option is a getter that changes', async () => {
  let reads = 0;
  const peer = exchangeBroker();
  const client = createTransportClient(peer.transport, {
    clientId: 'receiver',
    cleanStart: false,
    sessionState: createSessionState(),
    adoptBrokerSession: true,
    get onUnhandledMessage() {
      reads += 1;
      return reads === 1 ? undefined : noop;
    },
  });
  await expect(client.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(peer.connections).toHaveLength(0);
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
        onUnhandledMessage() {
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
    { onUnhandledMessage: noop },
    { connack: () => ({ maximumQoS: 1 }), answer: ({ cmd }) => (cmd === 'connect' ? [publication(2, 1)] : undefined) },
  );
  await expect(connecting).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x9b });
});

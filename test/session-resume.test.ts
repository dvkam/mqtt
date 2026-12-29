import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { MqttError } from '../src/mqttError.js';
import { encodePacket, PacketDecoder, type BrokerPacket, type ClientPacket } from '../src/codec.js';
import {
  createSessionState,
  createTransportClient,
  type ByteClientOptions,
  type SessionOptions,
  type SessionState,
} from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent, type ReconnectOptions } from '../src/reconnect.js';
import type { PublishMessage } from '../src/messageProperties.js';
import type { QosOneMessage } from '../src/session.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

type Connack = Extract<BrokerPacket, { cmd: 'connack' }>;
type Publish = Extract<ClientPacket, { cmd: 'publish' }>;

interface Connection {
  readonly packets: ClientPacket[];
  /** The size of each PUBLISH the broker read, in bytes. */
  readonly publishBytes: number[];
  deliver(packet: ReadonlyDeep<BrokerPacket>): void;
  /** Sends bytes the codec cannot encode, such as a PUBLISH with a Topic Alias. */
  deliverBytes(bytes: readonly number[]): void;
  end(): void;
}

interface Script {
  /** The CONNACK fields for the nth connection, starting at 1, besides the cmd and a reason code of 0. */
  connack?: (connection: number) => Partial<Omit<Connack, 'cmd'>>;
  /** Whether the broker answers a QoS 1 PUBLISH on the nth connection with PUBACK. Defaults to true. */
  puback?: (connection: number) => boolean;
  /**
   * The writer's `bufferedBytes` on the nth connection, given the PUBLISH bytes written on it so far and the bytes of the
   * writes that have not settled. Defaults to 0. Each write settles one microtask after it starts.
   */
  buffered?: (connection: number, publishBytes: number, pendingBytes: number) => number;
  /** Whether a write of this many bytes on the nth connection never settles and never reaches the broker. */
  hold?: (connection: number, bytes: number) => boolean;
  /**
   * How many milliseconds a write of a packet type other than CONNECT takes to settle on the nth connection. The type is
   * the high nibble of the first byte, 3 for PUBLISH and 14 for DISCONNECT. Defaults to one microtask.
   */
  settleMs?: (connection: number, type: number) => number | undefined;
  /** How many milliseconds the broker waits before it sends a PUBACK on the nth connection. Defaults to none. */
  pubackDelayMs?: (connection: number) => number;
}

// A broker over the byte transport. It answers CONNECT, SUBSCRIBE and, when the script says so, QoS 1 PUBLISH. It records
// every packet it reads.
function broker(script: Readonly<Script> = {}) {
  const connections: Connection[] = [];
  const transport: ByteTransport = {
    name: 'Session broker',
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This fixture calls `end` on `inbound`, which ends the session's input, as the transport it scripts would. The rule accepts only a read-only type, and that would be false for this parameter.
    async open(inbound: ByteInbound) {
      const decoder = new PacketDecoder();
      const index = connections.length + 1;
      const reply = (packet: ReadonlyDeep<BrokerPacket>): void => {
        queueMicrotask(() => {
          inbound.bytes(encodePacket(packet));
        });
      };
      const connection: Connection = {
        packets: [],
        publishBytes: [],
        deliver(packet: ReadonlyDeep<BrokerPacket>) {
          inbound.bytes(encodePacket(packet));
        },
        deliverBytes(bytes) {
          inbound.bytes(Uint8Array.from(bytes));
        },
        end() {
          inbound.end();
        },
      };
      connections.push(connection);
      let pending = 0;
      return Promise.resolve({
        get bufferedBytes() {
          let written = 0;
          for (const bytes of connection.publishBytes) written += bytes;
          return script.buffered?.(index, written, pending) ?? 0;
        },
        async write(bytes: ReadonlyBytes) {
          if (script.hold?.(index, bytes.byteLength) === true) await new Promise<void>(() => {});
          pending += bytes.byteLength;
          for (const packet of decoder.push(bytes)) {
            if (packet.cmd === 'connack' || packet.cmd === 'suback' || packet.cmd === 'unsuback' || packet.cmd === 'pingresp')
              continue;
            connection.packets.push(packet);
            if (packet.cmd === 'connect')
              reply({ cmd: 'connack', sessionPresent: false, reasonCode: 0, ...script.connack?.(index) });
            if (packet.cmd === 'subscribe') reply({ cmd: 'suback', messageId: packet.messageId, granted: [0] });
            if (packet.cmd === 'publish') connection.publishBytes.push(bytes.byteLength);
            if (packet.cmd === 'publish' && packet.qos === 1 && (script.puback?.(index) ?? true)) {
              const puback: BrokerPacket = { cmd: 'puback', messageId: packet.messageId, reasonCode: 0 };
              const delay = script.pubackDelayMs?.(index);
              if (delay === undefined) reply(puback);
              else
                setTimeout(() => {
                  inbound.bytes(encodePacket(puback));
                }, delay);
            }
          }
          const type = (bytes[0] ?? 0) >> 4;
          const settleMs = type === 1 ? undefined : script.settleMs?.(index, type);
          await (settleMs === undefined
            ? Promise.resolve()
            : new Promise<void>((resolve) => {
                setTimeout(resolve, settleMs);
              }));
          pending -= bytes.byteLength;
        },
        async close() {},
      });
    },
  };
  const publishes = (index: number): Publish[] => {
    const list: Publish[] = [];
    for (const packet of connections[index]?.packets ?? []) if (packet.cmd === 'publish') list.push(packet);
    return list;
  };
  const commands = (index: number): string[] => {
    const list: string[] = [];
    for (const packet of connections[index]?.packets ?? []) list.push(packet.cmd);
    return list;
  };
  /** The topic, Packet Identifier and DUP flag of each PUBLISH on the nth connection, counted from 0. */
  const sent = (index: number): [string, number | undefined, boolean | undefined][] => {
    const list: [string, number | undefined, boolean | undefined][] = [];
    for (const packet of publishes(index)) list.push([packet.topic, packet.messageId, packet.dup]);
    return list;
  };
  /** The Packet Identifier of each SUBSCRIBE on the nth connection, counted from 0. */
  const subscribed = (index: number): number[] => {
    const list: number[] = [];
    for (const packet of connections[index]?.packets ?? []) if (packet.cmd === 'subscribe') list.push(packet.messageId);
    return list;
  };
  /** The CONNECT of the nth connection, counted from 0. */
  const connect = (index: number) => {
    const packet = connections[index]?.packets[0];
    if (packet?.cmd !== 'connect') throw new Error('Expected CONNECT');
    return packet;
  };
  return { transport, connections, publishes, commands, sent, subscribed, connect };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const client = (
  transport: Readonly<ByteTransport>,
  options: Readonly<SessionOptions & Pick<ByteClientOptions, 'timeoutMs' | 'onQosTwoMessage' | 'maxPendingPublishBytes'>> = {},
) => createTransportClient(transport, { clientId: 'resume', onQosOneMessage() {}, ...options });

test('CONNECT carries Clean Start false and the Session Expiry Interval, and CONNACK may lower the interval', async () => {
  const peer = broker({
    connack: (index) => (index === 1 ? { sessionPresent: true } : index === 2 ? { sessionExpiryInterval: 30 } : {}),
  });
  const first = await client(peer.transport, {
    cleanStart: false,
    sessionExpiryInterval: 600,
    sessionState: createSessionState(),
    adoptBrokerSession: true,
    onQosTwoMessage() {},
  }).connect();
  expect(peer.connect(0)).toMatchObject({ cleanStart: false, sessionExpiryInterval: 600 });
  expect(first.connection).toMatchObject({ sessionPresent: true, sessionExpiryInterval: 600 });
  await first.disconnect();
  const second = await client(peer.transport, { sessionExpiryInterval: 600 }).connect();
  expect(peer.connect(1)).toMatchObject({ cleanStart: true, sessionExpiryInterval: 600 });
  expect(second.connection).toMatchObject({ sessionPresent: false, sessionExpiryInterval: 30 });
  await second.disconnect();
  const third = await client(peer.transport).connect();
  expect(peer.connect(2)).not.toHaveProperty('sessionExpiryInterval');
  expect(third.connection.sessionExpiryInterval).toBe(0);
  await third.disconnect();
});

test.each([
  ['Clean Start true and a successful CONNACK', true, 0, 'Unexpected MQTT Session Present'],
  ['Clean Start false and a refused CONNACK', false, 0x87, 'Invalid CONNACK'],
])('rejects Session Present true after %s', async (_name, cleanStart, reasonCode, message) => {
  const factory = createTransportClient(
    {
      name: 'Raw broker',
      async open(inbound: Readonly<ByteInbound>) {
        return Promise.resolve({
          bufferedBytes: 0,
          async write() {
            await Promise.resolve();
            inbound.bytes(Uint8Array.of(0x20, 3, 1, reasonCode, 0));
          },
          async close() {},
        });
      },
    },
    { clientId: 'resume', cleanStart, sessionExpiryInterval: 60, sessionState: createSessionState() },
  );
  await expect(factory.connect()).rejects.toMatchObject({ message });
});

test.each([
  ['a cleanStart that is not a boolean', { cleanStart: 'no' }, 'MQTT cleanStart must be a boolean'],
  [
    'a negative sessionExpiryInterval',
    { sessionExpiryInterval: -1 },
    'MQTT sessionExpiryInterval must be an integer from 0 to 4294967295',
  ],
  [
    'a fractional sessionExpiryInterval',
    { sessionExpiryInterval: 1.5 },
    'MQTT sessionExpiryInterval must be an integer from 0 to 4294967295',
  ],
  [
    'a sessionExpiryInterval over 32 bits',
    { sessionExpiryInterval: 2 ** 32 },
    'MQTT sessionExpiryInterval must be an integer from 0 to 4294967295',
  ],
  ['a sessionState from elsewhere', { sessionState: { inFlight: [] } }, 'MQTT sessionState must come from createSessionState()'],
  ['Clean Start false without a sessionState', { cleanStart: false }, 'MQTT cleanStart false needs a sessionState'],
  ['an adoptBrokerSession that is not a boolean', { adoptBrokerSession: 1 }, 'MQTT adoptBrokerSession must be a boolean'],
])('rejects %s before the transport opens', async (_name, invalid: Readonly<Record<string, unknown>>, message) => {
  const peer = broker();
  // The test passes values the types exclude, as a JavaScript caller could.
  const options: unknown = { clientId: 'resume', ...invalid };
  const factory: unknown = Reflect.apply(createTransportClient, undefined, [peer.transport, options]);
  if (typeof factory !== 'object' || factory === null || !('connect' in factory) || typeof factory.connect !== 'function')
    throw new Error('Expected a factory');
  const connecting: unknown = Reflect.apply(factory.connect, factory, []);
  await expect(connecting).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false, message });
  expect(peer.connections).toHaveLength(0);
});

test('one session state serves one connection at a time, and a second one opens no transport', async () => {
  const peer = broker();
  const sessionState = createSessionState();
  const first = await client(peer.transport, { sessionState }).connect();
  await expect(client(peer.transport, { sessionState }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT session state is in use by another connection',
  });
  expect(peer.connections).toHaveLength(1);
  await first.disconnect();
  const third = await client(peer.transport, { sessionState }).connect();
  await third.disconnect();
});

test('a resumed session sends the stored publications again with DUP and their identifiers, in order, before new ones', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? { receiveMaximum: 3 } : { sessionPresent: true, receiveMaximum: 1 }),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = ['a', 'b', 'c'].map(async (topic) => first.publish(topic, topic, { qos: 1 }));
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  for (const publication of lost) await expect(publication).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(sessionState.inFlight).toEqual([
    { topic: 'a', messageId: 1, qos: 1, acknowledged: false },
    { topic: 'b', messageId: 2, qos: 1, acknowledged: false },
    { topic: 'c', messageId: 3, qos: 1, acknowledged: false },
  ]);

  const second = await client(peer.transport, options).connect();
  const fresh = second.publish('d', 'd', { qos: 1 });
  await second.subscribe('x');
  expect(peer.subscribed(1)).toEqual([4]);
  await expect(fresh).resolves.toEqual({ reasonCode: 0 });
  // With Receive Maximum 1, each resend waits for the PUBACK of the one before, and the new publication waits for all.
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['b', 2, true],
    ['c', 3, true],
    ['d', 5, false],
  ]);
  expect(peer.publishes(1)[0]?.payload).toEqual(new TextEncoder().encode('a'));
  expect(sessionState.inFlight).toEqual([]);
  await second.disconnect();
});

test('the stored payload is a copy, so a caller may reuse its bytes once the publish rejects', async () => {
  const peer = broker({ puback: (index) => index !== 1, connack: (index) => ({ sessionPresent: index !== 1 }) });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const payload = Uint8Array.of(1, 2, 3);
  const correlationData = Uint8Array.of(9);
  const lost = first.publish('bytes', payload, { qos: 1, correlationData });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  payload.fill(0);
  correlationData.fill(0);
  const second = await client(peer.transport, options).connect();
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.publishes(1)).toMatchObject([
    { topic: 'bytes', messageId: 1, dup: true, payload: Uint8Array.of(1, 2, 3), correlationData: Uint8Array.of(9) },
  ]);
  await second.disconnect();
});

test('Session Present false drops the stored publications without sending them', async () => {
  const peer = broker({ puback: (index) => index !== 1 });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('a', 'a', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const second = await client(peer.transport, options).connect();
  expect(second.connection.sessionPresent).toBe(false);
  expect(sessionState.inFlight).toEqual([]);
  await second.publish('b', 'b', { qos: 1 });
  expect(peer.sent(1)).toEqual([['b', 1, false]]);
  await second.disconnect();
});

test('MQTT-3.2.2-4: Session Present true for a session state that holds no session closes the connection', async () => {
  const peer = broker({ connack: (index) => (index === 3 ? {} : { sessionPresent: true }) });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  for (const index of [0, 1]) {
    await expect(client(peer.transport, options).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_SESSION_MISSING',
      fatal: true,
      reasonCode: 0,
      message:
        'MQTT broker resumed a session that the session state does not hold. Set adoptBrokerSession to continue it, or cleanStart: true to replace it',
    });
    // After DISCONNECT with reason 0 the broker keeps its session for the Session Expiry Interval of this CONNECT.
    expect(peer.commands(index)).toEqual(['connect', 'disconnect']);
    expect(peer.connections[index]?.packets[1]).toEqual({ cmd: 'disconnect' });
  }
  // A CONNACK with Session Present false starts a session, which the state then holds.
  const third = await client(peer.transport, options).connect();
  expect(third.connection.sessionPresent).toBe(false);
  await third.disconnect();
  const fourth = await client(peer.transport, options).connect();
  expect(fourth.connection.sessionPresent).toBe(true);
  expect(peer.commands(3)).toEqual(['connect']);
  await fourth.disconnect();
});

test('a session state holds a session from its first CONNACK on, also when it stores no exchange', async () => {
  const peer = broker({ connack: (index) => (index === 1 ? {} : { sessionPresent: true }) });
  const sessionState = createSessionState();
  const first = await client(peer.transport, { sessionExpiryInterval: 600, sessionState }).connect();
  expect(peer.connect(0)).toMatchObject({ cleanStart: true });
  await first.disconnect();
  expect(sessionState.inFlight).toEqual([]);
  const second = await client(peer.transport, { cleanStart: false, sessionExpiryInterval: 600, sessionState }).connect();
  expect(second.connection.sessionPresent).toBe(true);
  expect(peer.commands(1)).toEqual(['connect']);
  await second.disconnect();
});

test('adoptBrokerSession continues a session that the broker kept and the session state does not hold', async () => {
  const peer = broker({ connack: () => ({ sessionPresent: true }) });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState, onQosTwoMessage() {} };
  const first = await client(peer.transport, { ...options, adoptBrokerSession: true }).connect();
  expect(first.connection.sessionPresent).toBe(true);
  expect(peer.commands(0)).toEqual(['connect']);
  await first.publish('a', 'a', { qos: 1 });
  await first.disconnect();
  // The state holds the session from then on, so a later connection needs no option.
  const second = await client(peer.transport, options).connect();
  expect(second.connection.sessionPresent).toBe(true);
  await second.disconnect();
  // The option changes nothing for a state that holds a session, and nothing after Clean Start true.
  const third = await client(peer.transport, { ...options, adoptBrokerSession: true }).connect();
  await third.disconnect();
  await expect(
    client(peer.transport, { sessionState: createSessionState(), adoptBrokerSession: true }).connect(),
  ).rejects.toMatchObject({ message: 'Unexpected MQTT Session Present' });
});

test('MQTT-3.1.3-2: a session state belongs to the Client Identifier of its session', async () => {
  const peer = broker({ connack: (index) => (index === 1 ? { reasonCode: 0x87 } : {}) });
  const sessionState = createSessionState();
  const as = (clientId: string, options: Readonly<SessionOptions> = {}) =>
    createTransportClient(peer.transport, { clientId, sessionExpiryInterval: 600, sessionState, ...options });
  // A CONNACK that refuses the connection starts no session, so the state belongs to no one yet. The two identifiers
  // have the same length, so a check of less than the whole identifier does not tell them apart.
  await expect(as('one').connect()).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED' });
  const second = await as('two').connect();
  await second.disconnect();
  for (const options of [{}, { cleanStart: false }, { cleanStart: false, adoptBrokerSession: true }])
    await expect(as('one', options).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message: 'MQTT session state holds the session of another Client Identifier',
    });
  expect(peer.connections).toHaveLength(2);
  const third = await as('two', { cleanStart: false }).connect();
  await third.disconnect();
  expect(peer.connections).toHaveLength(3);
});

test('a session state needs a Client Identifier, because a later connection with the same options could not name the session', async () => {
  const peer = broker();
  await expect(
    createTransportClient(peer.transport, { clientId: '', sessionState: createSessionState() }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false, message: 'MQTT sessionState needs a clientId' });
  expect(peer.connections).toHaveLength(0);
});

test.each([
  ['no Session Expiry Interval', {}],
  ['a Session Expiry Interval of 0', { sessionExpiryInterval: 0 }],
])(
  'Clean Start false with a state that holds no session and %s opens no transport',
  async (_name, expiry: Readonly<SessionOptions>) => {
    // MQTT 5 section 3.1.2.11.2: the broker would end the session when this connection closes. The client would refuse to
    // continue a session that its state does not hold, and the broker would discard that session all the same.
    const peer = broker({ connack: (index) => ({ sessionPresent: index > 1 }) });
    const sessionState = createSessionState();
    await expect(client(peer.transport, { cleanStart: false, sessionState, ...expiry }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message:
        'MQTT cleanStart: false with a sessionState that holds no session needs a sessionExpiryInterval above 0 or adoptBrokerSession. Use cleanStart: true otherwise',
    });
    expect(peer.connections).toHaveLength(0);
    // An empty Client Identifier is the first thing to report.
    await expect(
      createTransportClient(peer.transport, { clientId: '', cleanStart: false, sessionState, ...expiry }).connect(),
    ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: 'MQTT sessionState needs a clientId' });
    expect(peer.connections).toHaveLength(0);
    // A caller that adopts the broker's session may end it with the connection.
    const adopting = await client(peer.transport, {
      cleanStart: false,
      adoptBrokerSession: true,
      onQosTwoMessage() {},
      sessionState,
      ...expiry,
    }).connect();
    await adopting.disconnect();
    // So may a caller whose state holds the session.
    const holding = await client(peer.transport, {
      cleanStart: false,
      sessionState,
      onQosTwoMessage() {},
      ...expiry,
    }).connect();
    expect(holding.connection.sessionPresent).toBe(true);
    await holding.disconnect();
    expect(peer.connections).toHaveLength(2);
  },
);

// Remaining Length is 127 without properties and 128 with Content Type, so the second packet needs another length byte.
test.each([
  { payloadBytes: 117, properties: {}, packetBytes: 129 },
  { payloadBytes: 105, properties: { contentType: 'text/plain' }, packetBytes: 131 },
] as const)(
  'a stored $packetBytes-byte PUBLISH resumes at the exact limit but not one byte below it',
  async ({ payloadBytes, properties, packetBytes }) => {
    const peer = broker({
      puback: (index) => index !== 1,
      connack: (index) =>
        index === 1 ? {} : { sessionPresent: true, maximumPacketSize: index === 2 ? packetBytes - 1 : packetBytes },
    });
    const sessionState = createSessionState();
    const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
    const first = await client(peer.transport, options).connect();
    const lost = first.publish('large', 'x'.repeat(payloadBytes), { qos: 1, ...properties });
    await vi.advanceTimersByTimeAsync(0);
    expect(peer.connections[0]?.publishBytes).toEqual([packetBytes]);
    peer.connections[0]?.end();
    await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    await expect(client(peer.transport, options).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_SESSION_CONFLICT',
      fatal: true,
      reasonCode: 0,
      message: 'Stored MQTT publication exceeds the Maximum Packet Size',
    });
    expect(peer.commands(1)).toEqual(['connect', 'disconnect']);
    expect(peer.connections[1]?.packets[1]).toEqual({ cmd: 'disconnect' });
    expect(sessionState.inFlight).toEqual([{ topic: 'large', messageId: 1, qos: 1, acknowledged: false }]);
    const third = await client(peer.transport, options).connect();
    await vi.advanceTimersByTimeAsync(0);
    expect(peer.sent(2)).toEqual([['large', 1, true]]);
    expect(peer.connections[2]?.publishBytes).toEqual([packetBytes]);
    expect(peer.publishes(2)[0]).toMatchObject(properties);
    expect(sessionState.inFlight).toEqual([]);
    await third.disconnect();
  },
);

test('a failed open releases the session state', async () => {
  const sessionState = createSessionState();
  const refused: ByteTransport = {
    name: 'Refusing transport',
    async open() {
      return Promise.reject(new Error('connect ECONNREFUSED'));
    },
  };
  await expect(createTransportClient(refused, { clientId: 'resume', sessionState }).connect()).rejects.toThrow(
    'connect ECONNREFUSED',
  );
  const peer = broker();
  const session = await client(peer.transport, { sessionState }).connect();
  await session.disconnect();
});

test('a retained stored publication conflicts after CONNACK Retain Available 0', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? {} : { sessionPresent: true, retainAvailable: index !== 2 }),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('kept', 'k', { qos: 1, retain: true });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_SESSION_CONFLICT',
    reasonCode: 0,
    message: 'Stored MQTT publication is retained, and the broker no longer allows retained messages',
  });
  expect(peer.commands(1)).toEqual(['connect', 'disconnect']);
  const third = await client(peer.transport, options).connect();
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.publishes(2)).toMatchObject([{ topic: 'kept', messageId: 1, dup: true, retain: true }]);
  await third.disconnect();
});

const budgetConflict = {
  code: 'ERR_MQTT_SESSION_CONFLICT',
  fatal: true,
  reasonCode: 0,
  message: 'Stored MQTT publication does not fit the write budget',
  cause: { code: 'ERR_MQTT_CAPACITY', fatal: false, message: 'Session broker write budget exceeded' },
};

test('a resend that the write budget refuses ends the connection with a conflict and stays stored', async () => {
  const peer = broker({ puback: (index) => index === 3, connack: (index) => ({ sessionPresent: index !== 1 }) });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('a', new Uint8Array(1000), { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const ends: unknown[] = [];
  const second = await createTransportClient(peer.transport, {
    clientId: 'resume',
    onQosOneMessage() {},
    ...options,
    maxBufferedBytes: 600,
    reservedControlBytes: 0,
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  await vi.advanceTimersByTimeAsync(0);
  await expect(second.publish('b', 'b', { qos: 1 })).rejects.toMatchObject(budgetConflict);
  expect(peer.commands(1)).toEqual(['connect', 'disconnect']);
  expect(ends).toMatchObject([{ kind: 'error', error: budgetConflict, uncertain: [{ topic: 'a', messageId: 1 }] }]);
  expect(sessionState.inFlight).toEqual([{ topic: 'a', messageId: 1, qos: 1, acknowledged: false }]);
  const third = await client(peer.transport, options).connect();
  await third.publish('c', 'c', { qos: 1 });
  expect(peer.sent(2)).toEqual([
    ['a', 1, true],
    ['c', 2, false],
  ]);
  expect(sessionState.inFlight).toEqual([]);
  await third.disconnect();
});

test('resends wait for the earlier resend writes, so a writer that drains on settle takes all of them', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    buffered: (index, _written, pending) => (index === 2 ? pending : 0),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost: Promise<unknown>[] = [];
  for (const topic of ['a', 'b', 'c']) {
    lost.push(first.publish(topic, new Uint8Array(300_000), { qos: 1 }).catch((reason: unknown) => reason));
    await vi.advanceTimersByTimeAsync(0);
  }
  peer.connections[0]?.end();
  await Promise.all(lost);
  expect(sessionState.inFlight).toHaveLength(3);
  // Three 300,000-byte resends written back to back would exceed this 700,000-byte budget.
  const second = await createTransportClient(peer.transport, {
    clientId: 'resume',
    onQosOneMessage() {},
    ...options,
    maxBufferedBytes: 700_000,
    reservedControlBytes: 0,
  }).connect();
  await second.publish('d', 'd', { qos: 1 });
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['b', 2, true],
    ['c', 3, true],
    ['d', 1, false],
  ]);
  expect(sessionState.inFlight).toEqual([]);
  await second.disconnect();
});

test('a resend refused by a writer that never drains ends with a conflict before a new publication takes its identifier', async () => {
  const peer = broker({
    puback: () => false,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    buffered: (index, written) => (index === 2 ? written : 0),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = ['a', 'b', 'c'].map(async (topic) => first.publish(topic, new Uint8Array(320_000), { qos: 1 }));
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  for (const publication of lost) await expect(publication).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const second = await client(peer.transport, options).connect();
  await vi.advanceTimersByTimeAsync(0);
  await expect(second.publish('d', 'd', { qos: 1 })).rejects.toMatchObject(budgetConflict);
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['b', 2, true],
  ]);
  expect(sessionState.inFlight).toEqual([
    { topic: 'a', messageId: 1, qos: 1, acknowledged: false },
    { topic: 'b', messageId: 2, qos: 1, acknowledged: false },
    { topic: 'c', messageId: 3, qos: 1, acknowledged: false },
  ]);
});

test('the reconnecting client retries a budget conflict, sends the earlier resends again on each attempt, and stops', async () => {
  const peer = broker({
    puback: () => false,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    buffered: (index, written) => (index === 1 ? 0 : written),
  });
  const { client: reconnecting, events } = supervise(peer.transport, { maxAttempts: 3, subscriptions: [] });
  const first = await reconnecting.session();
  for (const topic of ['a', 'b', 'c']) {
    first.publish(topic, new Uint8Array(320_000), { qos: 1 }).catch(() => {});
    await vi.advanceTimersByTimeAsync(0);
  }
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(5000);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'exhausted', error: budgetConflict });
  expect(peer.connections).toHaveLength(3);
  for (const index of [1, 2]) {
    expect(peer.sent(index)).toEqual([
      ['a', 1, true],
      ['b', 2, true],
    ]);
  }
});

test('a new QoS 1 publication waits in the queue, cancelable and unstored, until every resend was written', async () => {
  let held = false;
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    hold: (index, bytes) => {
      if (index !== 2 || bytes < 1000 || held) return false;
      held = true;
      return true;
    },
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, { ...options, timeoutMs: 200 }).connect();
  for (const topic of ['a', 'b', 'c']) {
    first.publish(topic, new Uint8Array(2000), { qos: 1 }).catch(() => {});
    await vi.advanceTimersByTimeAsync(0);
  }
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const ends: unknown[] = [];
  const second = await createTransportClient(peer.transport, {
    clientId: 'resume',
    onQosOneMessage() {},
    ...options,
    timeoutMs: 200,
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  const controller = new AbortController();
  const withdrawn = second.publish('n', 'n', { qos: 1, signal: controller.signal });
  // The publication rejects while the timers advance, so the handler is attached at once.
  const waiting = second.publish('m', 'm', { qos: 1 }).catch((reason: unknown) => reason);
  controller.abort('stop');
  await expect(withdrawn).rejects.toBe('stop');
  await vi.advanceTimersByTimeAsync(200);
  expect(await waiting).toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  expect(peer.commands(1)).toEqual(['connect']);
  expect(ends).toMatchObject([
    {
      kind: 'error',
      error: { code: 'ERR_MQTT_TIMEOUT' },
      uncertain: [
        { topic: 'a', messageId: 1 },
        { topic: 'b', messageId: 2 },
        { topic: 'c', messageId: 3 },
      ],
    },
  ]);
  expect(sessionState.inFlight.map(({ topic }) => topic)).toEqual(['a', 'b', 'c']);
});

test('a QoS 0 publication waits for the resends, so its write does not share the budget with them', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    buffered: (index, _written, pending) => (index === 2 ? pending : 0),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  for (const size of [100_000, 500_000]) {
    first.publish(size === 100_000 ? 'a' : 'b', new Uint8Array(size), { qos: 1 }).catch(() => {});
    await vi.advanceTimersByTimeAsync(0);
  }
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(sessionState.inFlight).toHaveLength(2);
  // The stored publications count toward the pending bytes. This test is about the native write budget.
  const second = await client(peer.transport, { ...options, maxPendingPublishBytes: 2 * 1024 * 1024 }).connect();
  await Promise.all([second.publish('z', new Uint8Array(700_000)), second.publish('n', 'n', { qos: 1 })]);
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['b', 2, true],
    ['z', undefined, undefined],
    // Both PUBACK packets have arrived. The identifier is 1 if the client has released it by now, and 3 otherwise.
    ['n', expect.toBeOneOf([1, 3]), false],
  ]);
  expect(sessionState.inFlight).toEqual([]);
  await second.disconnect();
});

// Stores three QoS 1 publications through a first connection that gets no PUBACK, then ends it.
async function storeThree(transport: Readonly<ByteTransport>, end: () => void, sessionState: SessionState): Promise<void> {
  const first = await client(transport, { cleanStart: false, sessionExpiryInterval: 600, sessionState }).connect();
  for (const topic of ['a', 'b', 'c']) {
    first.publish(topic, topic, { qos: 1 }).catch(() => {});
    await vi.advanceTimersByTimeAsync(0);
  }
  end();
  await vi.advanceTimersByTimeAsync(0);
}

test('a QoS 0 publication waits through PUBACK round trips without its write deadline expiring', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? {} : { sessionPresent: true, receiveMaximum: 1 }),
    pubackDelayMs: () => 150,
  });
  const sessionState = createSessionState();
  await storeThree(
    peer.transport,
    () => {
      peer.connections[0]?.end();
    },
    sessionState,
  );
  const second = await client(peer.transport, {
    cleanStart: false,
    sessionExpiryInterval: 600,
    sessionState,
    timeoutMs: 200,
  }).connect();
  const published = second.publish('z', 'z').catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(600);
  expect(await published).toBeUndefined();
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['b', 2, true],
    ['c', 3, true],
    ['z', undefined, undefined],
  ]);
  await second.disconnect();
});

test('disconnect() during the resend phase still writes a QoS 0 publication it accepted before', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? {} : { sessionPresent: true, receiveMaximum: 1 }),
    pubackDelayMs: () => 150,
  });
  const sessionState = createSessionState();
  await storeThree(
    peer.transport,
    () => {
      peer.connections[0]?.end();
    },
    sessionState,
  );
  const second = await client(peer.transport, { cleanStart: false, sessionExpiryInterval: 600, sessionState }).connect();
  const published = second.publish('z', 'z').catch((reason: unknown) => reason);
  const disconnected = second.disconnect({ drainTimeoutMs: 1000 });
  await vi.advanceTimersByTimeAsync(200);
  await disconnected;
  expect(await published).toBeUndefined();
  expect(peer.commands(1)).toEqual(['connect', 'publish', 'publish', 'disconnect']);
  expect(peer.sent(1)).toEqual([
    ['a', 1, true],
    ['z', undefined, undefined],
  ]);
  expect(sessionState.inFlight.map(({ topic }) => topic)).toEqual(['b', 'c']);
});

test.each([
  ['drain false', { drain: false }],
  ['an expired drain deadline', { drainTimeoutMs: 100 }],
] as const)('after disconnect() with %s, no resend or waiting QoS 0 write follows DISCONNECT', async (_name, disconnect) => {
  let held = 0;
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => ({ sessionPresent: index !== 1 }),
    // DISCONNECT settles after the resends would have, as on a socket that flushes it later.
    settleMs: (index, type) => (index !== 2 ? undefined : type === 14 ? 50 : 10),
    // After CONNECT and the first resend, the second resend write never settles, so a drain waits until its deadline.
    hold: (index, bytes) => index === 2 && 'drainTimeoutMs' in disconnect && bytes > 4 && ++held === 3,
  });
  const sessionState = createSessionState();
  await storeThree(
    peer.transport,
    () => {
      peer.connections[0]?.end();
    },
    sessionState,
  );
  const second = await client(peer.transport, { cleanStart: false, sessionExpiryInterval: 600, sessionState }).connect();
  const published = second.publish('z', 'z').catch((reason: unknown) => reason);
  const disconnected = second.disconnect(disconnect);
  await vi.advanceTimersByTimeAsync(500);
  await disconnected;
  expect(await published).toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(peer.commands(1)).toEqual(['connect', 'publish', 'disconnect']);
  expect(peer.sent(1)).toEqual([['a', 1, true]]);
  expect(sessionState.inFlight.map(({ topic }) => topic)).toEqual(['b', 'c']);
});

test('after the resends, waiting QoS 0 writes go first and queued QoS 1 publications follow in call order', async () => {
  const peer = broker({ puback: (index) => index !== 1, connack: (index) => ({ sessionPresent: index !== 1 }) });
  const sessionState = createSessionState();
  await storeThree(
    peer.transport,
    () => {
      peer.connections[0]?.end();
    },
    sessionState,
  );
  const second = await client(peer.transport, { cleanStart: false, sessionExpiryInterval: 600, sessionState }).connect();
  await Promise.all([
    second.publish('A', 'x', { qos: 1 }),
    second.publish('B', 'x'),
    second.publish('C', 'x', { qos: 1 }),
    second.publish('D', 'x'),
  ]);
  const topics: string[] = [];
  for (const [topic] of peer.sent(1)) topics.push(topic);
  expect(topics).toEqual(['a', 'b', 'c', 'B', 'D', 'A', 'C']);
  await second.disconnect();
});

test('a resumed session whose broker no longer allows QoS 1 ends before any PUBLISH', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? {} : { sessionPresent: true, maximumQoS: 0 }),
  });
  const sessionState = createSessionState();
  const options = { cleanStart: false, sessionExpiryInterval: 600, sessionState };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('a', 'a', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_CONFLICT' });
  expect(peer.commands(1)).toEqual(['connect', 'disconnect']);
  expect(sessionState.inFlight).toHaveLength(1);
});

interface Supervised {
  readonly events: ReconnectEvent[];
  readonly messages: { topic: string; dup: boolean }[];
  readonly client: ReturnType<typeof createReconnectingClient>;
}

function supervise(
  transport: Readonly<ByteTransport>,
  reconnect: Readonly<ReconnectOptions> = {},
  factory: Readonly<SessionOptions & Pick<ByteClientOptions, 'onQosOneMessage' | 'onQosTwoMessage'>> = {
    sessionExpiryInterval: 600,
  },
): Supervised {
  const events: ReconnectEvent[] = [];
  const messages: { topic: string; dup: boolean }[] = [];
  const reconnecting = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(transport, options),
    {
      clientId: 'resume',
      onQosOneMessage(message: ReadonlyDeep<QosOneMessage<PublishMessage>>) {
        messages.push({ topic: message.topic, dup: message.dup });
      },
      ...factory,
    },
    {
      random: () => 0,
      resume: true,
      subscriptions: [{ topic: 'commands/#', qos: 1 }],
      ...reconnect,
      async onReconnect(event) {
        events.push(event);
        await reconnect.onReconnect?.(event);
      },
    },
  );
  return { events, messages, client: reconnecting };
}

test('the reconnecting client resumes the session, keeps the subscriptions and reports the resent PUBACK', async () => {
  const peer = broker({ puback: (index) => index !== 1, connack: (index) => ({ sessionPresent: index !== 1 }) });
  const { client: reconnecting, events } = supervise(peer.transport);
  const first = await reconnecting.session();
  expect(peer.connect(0)).toMatchObject({ cleanStart: true, sessionExpiryInterval: 600 });
  expect(peer.commands(0)).toEqual(['connect', 'subscribe']);
  const lost = first.publish('sensor/1', 'reading', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(500);
  await reconnecting.session();
  expect(peer.connect(1)).toMatchObject({ cleanStart: false, sessionExpiryInterval: 600 });
  expect(peer.sent(1)).toEqual([['sensor/1', 2, true]]);
  expect(peer.commands(1)).toEqual(['connect', 'publish']);
  const uncertain = [{ topic: 'sensor/1', messageId: 2, qos: 1, acknowledged: false }];
  expect(events.slice(1)).toMatchObject([
    { kind: 'retrying', attempt: 2 },
    {
      kind: 'connected',
      generation: 2,
      resumed: true,
      subscriptions: [],
      resent: uncertain,
      previous: { kind: 'error', uncertain },
    },
    { kind: 'puback', topic: 'sensor/1', messageId: 2, reasonCode: 0 },
  ]);
  expect(events[0]).toMatchObject({ kind: 'connected', resumed: false });
  expect(events[2]).not.toHaveProperty('dropped');
  await reconnecting.disconnect();
});

test('the reconnecting client makes the subscriptions again and reports dropped publications after Session Present false', async () => {
  const peer = broker({ puback: (index) => index !== 1 });
  const { client: reconnecting, events } = supervise(peer.transport);
  const first = await reconnecting.session();
  const lost = first.publish('sensor/1', 'reading', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(500);
  await reconnecting.session();
  expect(peer.connect(1)).toMatchObject({ cleanStart: false });
  expect(peer.commands(1)).toEqual(['connect', 'subscribe']);
  expect(events.at(-1)).toMatchObject({
    kind: 'connected',
    resumed: false,
    subscriptions: [{ topic: 'commands/#', qos: 1, result: { reasonCode: 0 } }],
    dropped: [{ topic: 'sensor/1', messageId: 2, qos: 1, acknowledged: false }],
  });
  expect(events.at(-1)).not.toHaveProperty('resent');
  await reconnecting.disconnect();
});

test('a reconnect reports publications dropped by a CONNACK coalesced with Server Shutting Down', async () => {
  const peer = exchangeBroker({
    connack: (connection) => ({ sessionPresent: connection === 3 }),
    answer: ({ cmd }, connection) =>
      cmd === 'connect' && connection === 2 ? [{ cmd: 'disconnect', reasonCode: 0x8b }] : undefined,
  });
  const { client: reconnecting, events } = supervise(peer.transport);
  const first = await reconnecting.session();
  const lost = first.publish('sensor/1', 'reading', { qos: 1 });
  await settle();
  expect(peer.sent(0)).toContain('publish sensor/1 qos 1 id 2');
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });

  await vi.advanceTimersByTimeAsync(5000);
  await reconnecting.session();
  expect(events.slice(1)).toMatchObject([
    { kind: 'retrying', attempt: 2 },
    { kind: 'retrying', attempt: 3, error: { code: 'ERR_MQTT_BROKER_DISCONNECT', reasonCode: 0x8b } },
    {
      kind: 'connected',
      generation: 2,
      resumed: true,
      dropped: [{ topic: 'sensor/1', messageId: 2, qos: 1, acknowledged: false }],
    },
  ]);
  expect(peer.sent(1)).toEqual([]);
  expect(peer.sent(2)).toEqual(['subscribe']);
  await reconnecting.disconnect();
});

test('a packet limit conflict retries within maxAttempts, keeps the publication and never sends it oversized or renumbered', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) => (index === 1 ? {} : { sessionPresent: true, maximumPacketSize: 32 }),
  });
  const { client: reconnecting, events } = supervise(peer.transport, { maxAttempts: 3 });
  const first = await reconnecting.session();
  const lost = first.publish('large', 'x'.repeat(64), { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(5000);
  expect(events.map((event) => event.kind)).toEqual(['connected', 'retrying', 'retrying', 'stopped']);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'exhausted', error: { code: 'ERR_MQTT_SESSION_CONFLICT' } });
  expect(events[2]).toMatchObject({ kind: 'retrying', attempt: 3, error: { code: 'ERR_MQTT_SESSION_CONFLICT' } });
  expect(peer.connections).toHaveLength(3);
  for (const index of [1, 2]) expect(peer.commands(index)).toEqual(['connect', 'disconnect']);
});

test('resetSession() after a packet limit conflict starts a clean session and reports the publication as dropped', async () => {
  const peer = broker({
    puback: (index) => index !== 1,
    connack: (index) =>
      index === 2 ? { sessionPresent: true, maximumPacketSize: 32 } : { maximumPacketSize: index === 1 ? 1024 : 32 },
  });
  const { client: reconnecting, events } = supervise(peer.transport, {
    onReconnect(event) {
      if (event.kind === 'retrying' && event.error instanceof Error && 'code' in event.error) {
        if (event.error.code === 'ERR_MQTT_SESSION_CONFLICT') reconnecting.resetSession();
      }
    },
  });
  const first = await reconnecting.session();
  const lost = first.publish('large', 'x'.repeat(64), { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(1500);
  const third = await reconnecting.session();
  expect(peer.connect(2)).toMatchObject({ cleanStart: true });
  expect(peer.commands(2)).toEqual(['connect', 'subscribe']);
  expect(events.at(-1)).toMatchObject({
    kind: 'connected',
    generation: 2,
    resumed: false,
    dropped: [{ topic: 'large', messageId: 2, qos: 1, acknowledged: false }],
  });
  await third.publish('small', 's', { qos: 1 });
  for (const index of [1, 2]) {
    for (const bytes of peer.connections[index]?.publishBytes ?? []) expect(bytes).toBeLessThanOrEqual(32);
    for (const [topic] of peer.sent(index)) expect(topic).not.toBe('large');
  }
  expect(peer.sent(2)).toEqual([['small', 2, false]]);
  await reconnecting.disconnect();
});

test('a redelivered inbound QoS 1 message after a resume reaches the handler and is acknowledged', async () => {
  const peer = broker({ connack: (index) => ({ sessionPresent: index !== 1 }) });
  const { client: reconnecting, messages } = supervise(peer.transport);
  await reconnecting.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await reconnecting.session();
  peer.connections[1]?.deliver({ cmd: 'publish', topic: 'commands/1', payload: Uint8Array.of(1), qos: 1, messageId: 9, dup: true });
  await vi.advanceTimersByTimeAsync(0);
  expect(messages).toEqual([{ topic: 'commands/1', dup: true }]);
  expect(peer.connections[1]?.packets.at(-1)).toEqual({ cmd: 'puback', messageId: 9, reasonCode: 0 });
  await reconnecting.disconnect();
});

test('a Topic Alias after a resume is still a protocol error, because the client allows no aliases', async () => {
  const peer = broker({ connack: (index) => ({ sessionPresent: index !== 1, topicAliasMaximum: 10 }) });
  const { client: reconnecting, events } = supervise(peer.transport);
  await reconnecting.session();
  expect(peer.connect(0)).not.toHaveProperty('topicAliasMaximum');
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  const resumed = await reconnecting.session();
  expect(resumed.connection.sessionPresent).toBe(true);
  // A QoS 0 PUBLISH with an empty topic, Topic Alias 1 and the payload "x".
  peer.connections[1]?.deliverBytes([0x30, 7, 0, 0, 3, 0x23, 0, 1, 0x78]);
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.connections[1]?.packets.at(-1)).toEqual({ cmd: 'disconnect', reasonCode: 0x94 });
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x94 } });
});

test('resume needs a Session Expiry Interval above 0', () => {
  const peer = broker();
  const invalidExpiry = new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'resume needs a sessionExpiryInterval from 1 to 4294967295');
  expect(() => supervise(peer.transport, {}, {})).toThrow(invalidExpiry);
  expect(() => supervise(peer.transport, {}, { sessionExpiryInterval: 0 })).toThrow(invalidExpiry);
  expect(() => supervise(peer.transport, {}, { sessionExpiryInterval: 2 ** 32 })).toThrow(invalidExpiry);
  expect(peer.connections).toHaveLength(0);
});

test('without resume, resetSession() changes nothing and every attempt sends the factory Clean Start flag', async () => {
  const peer = broker();
  const { client: reconnecting } = supervise(peer.transport, { resume: false }, { sessionExpiryInterval: 600 });
  await reconnecting.session();
  reconnecting.resetSession();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await reconnecting.session();
  expect(peer.connect(1)).toMatchObject({ cleanStart: true });
  expect(peer.commands(1)).toEqual(['connect', 'subscribe']);
  await reconnecting.disconnect();
});

test('the attempt after a reset sends Clean Start true, so it cannot continue a session that the state does not hold', async () => {
  const peer = broker({ connack: (index) => (index === 2 ? { sessionPresent: true } : {}) });
  const { client: reconnecting, events } = supervise(peer.transport, { subscriptions: [] });
  await reconnecting.session();
  reconnecting.resetSession();
  peer.connections[0]?.end();
  // The attempt after a reset sends Clean Start true, and a broker that answers Session Present true breaks the protocol.
  await vi.advanceTimersByTimeAsync(1000);
  expect(peer.connect(1)).toMatchObject({ cleanStart: true });
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'fatal', error: { message: 'Unexpected MQTT Session Present' } });
});

test('the reconnecting client stops when it asked to continue a session and the broker keeps one that its state does not hold', async () => {
  const peer = broker({ connack: () => ({ sessionPresent: true }) });
  const { client: reconnecting, events } = supervise(peer.transport, {}, { cleanStart: false, sessionExpiryInterval: 600 });
  await expect(reconnecting.session()).rejects.toMatchObject({
    code: 'ERR_MQTT_SESSION_MISSING',
    message:
      'MQTT broker resumed a session that the session state does not hold. Set adoptBrokerSession to continue it, or cleanStart: true to replace it',
  });
  await vi.advanceTimersByTimeAsync(60_000);
  // The application asked for Clean Start false, so the client never sends Clean Start true, which would make the broker
  // discard the session and everything it queued.
  expect(peer.connections).toHaveLength(1);
  expect(peer.connect(0)).toMatchObject({ cleanStart: false });
  expect(peer.commands(0)).toEqual(['connect', 'disconnect']);
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_SESSION_MISSING' } }]);
});

test('an error with the code ERR_MQTT_SESSION_MISSING from a handler stops the client and leaves its session alone', async () => {
  // Another client of the application met a broker session that its state does not hold.
  const other = broker({ connack: () => ({ sessionPresent: true }) });
  const foreign: unknown = await client(other.transport, {
    cleanStart: false,
    sessionExpiryInterval: 600,
    sessionState: createSessionState(),
  })
    .connect()
    .catch((error: unknown) => error);
  if (!(foreign instanceof Error)) throw new Error('The other client connected');
  expect(foreign).toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING' });

  const peer = broker({ puback: () => false });
  const { client: reconnecting, events } = supervise(
    peer.transport,
    {},
    {
      sessionExpiryInterval: 600,
      // The handler passes the message on to that client and lets its error escape.
      onQosOneMessage() {
        throw foreign;
      },
    },
  );
  const session = await reconnecting.session();
  const stored = session.publish('stored', 'x', { qos: 1 });
  stored.catch(() => {});
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.deliver({
    cmd: 'publish',
    topic: 'commands/1',
    payload: Uint8Array.of(1),
    qos: 1,
    messageId: 9,
    dup: false,
  });
  await expect(stored).rejects.toBe(foreign);
  await vi.advanceTimersByTimeAsync(60_000);
  // The session of this client had connected, so the error says nothing about it. A second attempt with Clean Start true
  // would discard that session and the stored publication.
  expect(peer.connections).toHaveLength(1);
  expect(events).toMatchObject([
    { kind: 'connected', resumed: false },
    { kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_SESSION_MISSING' } },
  ]);
});

test('the reconnecting client continues a session of an earlier process when adoptBrokerSession is set', async () => {
  const peer = broker({ connack: () => ({ sessionPresent: true }) });
  const { client: reconnecting, events } = supervise(
    peer.transport,
    {},
    { cleanStart: false, sessionExpiryInterval: 600, adoptBrokerSession: true, onQosTwoMessage() {} },
  );
  const session = await reconnecting.session();
  expect(session.connection.sessionPresent).toBe(true);
  expect(peer.connect(0)).toMatchObject({ cleanStart: false });
  // The client has not seen a SUBACK of that session, so it makes its subscriptions.
  expect(peer.commands(0)).toEqual(['connect', 'subscribe']);
  expect(events).toMatchObject([{ kind: 'connected', resumed: true, attempt: 1 }]);
  await reconnecting.disconnect();
});

test('without resume, the reconnecting client stops when the broker resumed a session that the state does not hold', async () => {
  const peer = broker({ connack: () => ({ sessionPresent: true }) });
  const { client: reconnecting, events } = supervise(
    peer.transport,
    { resume: false },
    { cleanStart: false, sessionExpiryInterval: 600, sessionState: createSessionState() },
  );
  await expect(reconnecting.session()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING' });
  expect(peer.connections).toHaveLength(1);
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_SESSION_MISSING' } }]);
});

test.each(['flush', 'timeout'])(
  'a reconnecting client lets the missing-session DISCONNECT %s before force-closing',
  async (end) => {
    const peer = exchangeBroker({
      connack: () => ({ sessionPresent: true }),
      hold: ({ cmd }) => cmd === 'disconnect',
    });
    const { client: reconnecting, events } = supervise(peer.transport, {}, { cleanStart: false, sessionExpiryInterval: 600 });
    await expect(reconnecting.session()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING', reasonCode: 0 });
    await settle();
    expect(peer.connection(0).frames).toEqual([[0xe0, 0]]);
    expect(peer.connection(0).closes).toEqual([]);
    if (end === 'flush') peer.releaseWrites();
    else await vi.advanceTimersToNextTimerAsync();
    await settle();
    expect(peer.connection(0).closes).toEqual([true]);
    peer.releaseWrites();
    expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_SESSION_MISSING' } }]);
  },
);

test.each([true, false])('a lost CONNACK after Clean Start prevents replay with immediate transport end %s', async (immediate) => {
  const peer = exchangeBroker({
    immediate,
    connack: (index) => {
      const connect = peer.connection(index - 1).packets[0];
      if (index === 3 && connect?.cmd === 'connect' && connect.cleanStart === true) return { reasonCode: 0x87 };
      return { sessionPresent: index === 3 || index === 5 };
    },
    answer(packet, index) {
      // The broker accepted the second CONNECT and replaced the session. Its CONNACK never arrived.
      if (index === 2 && packet.cmd === 'connect') {
        const close = () => {
          peer.connection(1).end();
        };
        if (immediate) close();
        else queueMicrotask(close);
      }
      return undefined;
    },
  });
  const sessionState = createSessionState();
  const options = { sessionState, sessionExpiryInterval: 60 };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('old', 'x', { qos: 2 });
  await settle();
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(peer.connection(1).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: true });
  const resume = async () => client(peer.transport, { ...options, cleanStart: false }).connect();
  const blocked = {
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'Unconfirmed MQTT Clean Start. Retry with cleanStart: true',
  };
  await expect(resume()).rejects.toMatchObject(blocked);
  await expect(
    client(peer.transport, { ...options, cleanStart: false, adoptBrokerSession: true, onQosTwoMessage() {} }).connect(),
  ).rejects.toMatchObject(blocked);
  expect(peer.connections).toHaveLength(2);
  // A refusal says nothing about the previous CONNECT.
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED' });
  await expect(resume()).rejects.toMatchObject(blocked);
  expect(peer.connections).toHaveLength(3);
  expect(sessionState.inFlight).toEqual([{ topic: 'old', messageId: 1, qos: 2, acknowledged: false }]);
  const fresh = await client(peer.transport, options).connect();
  expect(sessionState.inFlight).toEqual([]);
  await fresh.disconnect();
  const resumed = await resume();
  expect(peer.sent(4)).toEqual([]);
  await resumed.disconnect();
});

test.each(['open', 'budget', 'refusal'])('a Clean Start stopped by %s leaves the earlier session usable', async (failure) => {
  const peer = broker({
    connack: (index) => (index === 2 && failure === 'refusal' ? { reasonCode: 0x87 } : { sessionPresent: index !== 1 }),
    puback: (index) => index !== 1,
  });
  const sessionState = createSessionState();
  const options = { sessionState, sessionExpiryInterval: 60 };
  const first = await client(peer.transport, options).connect();
  const lost = first.publish('held', 'x', { qos: 1 });
  await settle();
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  if (failure === 'open') vi.spyOn(peer.transport, 'open').mockRejectedValueOnce(new Error('open failed'));
  const attempt = createTransportClient(peer.transport, {
    ...options,
    clientId: 'resume',
    ...(failure === 'budget' ? { maxBufferedBytes: 1 } : {}),
  });
  const expected =
    failure === 'open' ? { message: 'open failed' } : { code: failure === 'refusal' ? 'ERR_MQTT_REFUSED' : 'ERR_MQTT_TRANSPORT' };
  await expect(attempt.connect()).rejects.toMatchObject(expected);
  const resumed = await client(peer.transport, { ...options, cleanStart: false }).connect();
  await settle();
  expect(peer.sent(peer.connections.length - 1)).toEqual([['held', 1, true]]);
  await resumed.disconnect();
});

test.each([false, true])('the reconnecting client retries a lost Clean Start with resetSession %s', async (reset) => {
  const lostAt = reset ? 2 : 1;
  const peer = exchangeBroker({
    answer(packet, index) {
      if (index === lostAt && packet.cmd === 'connect')
        queueMicrotask(() => {
          peer.connection(index - 1).end();
        });
      return undefined;
    },
    connack: (index) => ({ sessionPresent: index === lostAt + 2 }),
  });
  const { client: reconnecting, events } = supervise(peer.transport, { subscriptions: [] });
  if (reset) {
    const first = await reconnecting.session();
    const lost = first.publish('old', 'x', { qos: 1 });
    await settle();
    reconnecting.resetSession();
    peer.connection(0).end();
    await Promise.allSettled([lost]);
  }
  await vi.advanceTimersByTimeAsync(1500);
  await reconnecting.session();
  expect(peer.connection(lostAt - 1).packets[0]).toMatchObject({ cleanStart: true });
  expect(peer.connection(lostAt).packets[0]).toMatchObject({ cleanStart: true });
  const last = events.at(-1);
  expect(last?.kind === 'connected' ? last.dropped : undefined).toEqual(
    reset ? [{ topic: 'old', messageId: 1, qos: 1, acknowledged: false }] : undefined,
  );
  peer.connection(lostAt).end();
  await vi.advanceTimersByTimeAsync(2000);
  await reconnecting.session();
  expect(peer.connection(lostAt + 1).packets[0]).toMatchObject({ cleanStart: false });
  expect(events.at(-1)).toMatchObject({ kind: 'connected', resumed: true });
  expect(events.at(-1)).not.toHaveProperty('dropped');
  await reconnecting.disconnect();
});

test('a lost first Clean Start leaves a new state free to refuse or adopt a session', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1 }),
    answer(packet, index) {
      if (index === 1 && packet.cmd === 'connect') peer.connection(0).end();
      return undefined;
    },
  });
  const options = { sessionState: createSessionState(), sessionExpiryInterval: 60 };
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await expect(client(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_SESSION_MISSING',
  });
  expect(peer.sent(1)).toEqual(['disconnect']);
  const adopted = await client(peer.transport, {
    ...options,
    cleanStart: false,
    adoptBrokerSession: true,
    onQosTwoMessage() {},
  }).connect();
  expect(adopted.connection.sessionPresent).toBe(true);
  await adopted.disconnect();
});

test('a successful Clean Start with an invalid Authentication Method prevents a resume', async () => {
  const peer = exchangeBroker({ connack: (index) => (index === 2 ? { authenticationMethod: 'unsolicited' } : {}) });
  const options = { sessionState: createSessionState(), sessionExpiryInterval: 60 };
  const first = await client(peer.transport, options).connect();
  await first.disconnect();
  await expect(client(peer.transport, options).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    message: 'Unexpected MQTT authentication properties',
  });
  await expect(client(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(peer.connections).toHaveLength(2);
});

test('only a positive effective interval creates state, and an explicit state takes precedence', async () => {
  const peer = broker({ connack: (index) => ({ sessionExpiryInterval: index === 1 ? 0 : 60 }) });
  const first = client(peer.transport, { sessionExpiryInterval: 60 });
  expect((await first.connect()).sessionState).toBeUndefined();
  expect(first.sessionState).toBeUndefined();
  await (await first.connect()).disconnect();
  const second = client(peer.transport);
  expect(second.sessionState).toBeUndefined();
  const session = await second.connect();
  expect(session.sessionState?.clientId).toBe('resume');
  expect(second.sessionState).toBe(session.sessionState);
  await session.disconnect();
  const supplied = createSessionState();
  const third = client(peer.transport, { sessionState: supplied });
  const explicit = await third.connect();
  expect(explicit.sessionState).toBe(supplied);
  expect(third.sessionState).toBe(supplied);
  await explicit.disconnect();
});

test('the factory keeps the assigned identifier and unfinished publication for a manual resume', async () => {
  const peer = broker({
    connack: (index) => (index === 1 ? { assignedClientIdentifier: 'assigned' } : { sessionPresent: true }),
    puback: (index) => index === 2,
  });
  const first = createTransportClient(peer.transport, { clientId: '', sessionExpiryInterval: 60 });
  const session = await first.connect();
  const publishing = session.publish('reading', 'value', { qos: 1 });
  await settle();
  peer.connections[0]?.end();
  await expect(publishing).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const { sessionState } = first;
  if (sessionState?.clientId === undefined) throw new Error('Expected the assigned identifier');
  expect(sessionState.clientId).toBe('assigned');
  expect(sessionState.inFlight).toMatchObject([{ topic: 'reading', messageId: 1 }]);
  await expect(client(peer.transport, { sessionState, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  const resumed = await createTransportClient(peer.transport, {
    clientId: sessionState.clientId,
    sessionState,
    cleanStart: false,
  }).connect();
  await settle();
  expect(peer.sent(1)).toEqual([['reading', 1, true]]);
  expect(sessionState.inFlight).toEqual([]);
  await resumed.disconnect();
});

test('a disconnect in the CONNACK chunk leaves the accepted state available even though connect rejects', async () => {
  const peer = exchangeBroker({
    connack: (index) =>
      index === 1 ? { assignedClientIdentifier: 'assigned', sessionExpiryInterval: 60 } : { sessionPresent: true },
    answer: (packet, index) => (index === 1 && packet.cmd === 'connect' ? [{ cmd: 'disconnect', reasonCode: 0x80 }] : undefined),
  });
  const first = createTransportClient(peer.transport, { clientId: '' });
  await expect(first.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_BROKER_DISCONNECT' });
  expect(first.sessionState?.clientId).toBe('assigned');
  const second = await createTransportClient(peer.transport, {
    clientId: 'assigned',
    sessionState: first.sessionState,
    cleanStart: false,
  }).connect();
  await second.disconnect();
});

test('resuming an automatic state needs handlers for its subscriptions before the transport opens', async () => {
  const peer = exchangeBroker();
  const first = await client(peer.transport, { sessionExpiryInterval: 60, onQosTwoMessage() {} }).connect();
  await first.subscribe('reading', { qos: 2 });
  await first.disconnect();
  await expect(client(peer.transport, { sessionState: first.sessionState, cleanStart: false }).connect()).rejects.toThrow(
    'onQosTwoMessage',
  );
  expect(peer.connections).toHaveLength(1);
});

test.each([true, false])('the reconnecting client exposes the last state with resume %s', async (resume) => {
  const peer = broker({
    connack: (index) =>
      index === 1 ? { assignedClientIdentifier: 'a' } : resume ? { sessionPresent: true } : { assignedClientIdentifier: 'b' },
  });
  const supervisor = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: '', sessionExpiryInterval: 60 },
    { resume },
  );
  const first = await supervisor.session();
  expect(first.sessionState?.clientId).toBe('a');
  peer.connections[0]?.end();
  await settle();
  expect(supervisor.sessionState).toBe(first.sessionState);
  expect(supervisor.retryNow()).toBe(true);
  const second = await supervisor.session();
  expect(peer.connect(1)).toMatchObject({ clientId: resume ? 'a' : '', cleanStart: !resume });
  expect(second.sessionState === first.sessionState).toBe(resume);
  await supervisor.disconnect();
  expect(supervisor.sessionState).toBe(second.sessionState);
});

test('resetting a reconnecting session replaces the session under its assigned identifier', async () => {
  const peer = broker({ connack: (index) => (index === 1 ? { assignedClientIdentifier: 'a' } : {}) });
  const supervisor = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: '', sessionExpiryInterval: 60 },
    { resume: true },
  );
  await supervisor.session();
  supervisor.resetSession();
  peer.connections[0]?.end();
  await settle();
  supervisor.retryNow();
  await settle();
  expect(peer.connect(1)).toMatchObject({ clientId: 'a', cleanStart: true });
  await supervisor.disconnect();
});

test('a later manual resume reports no acknowledgments to the stopped reconnecting client', async () => {
  const peer = broker({ connack: (index) => ({ sessionPresent: index === 2 }), puback: (index) => index === 2 });
  const { client: supervisor, events } = supervise(peer.transport, { maxAttempts: 1, subscriptions: [] });
  const first = await supervisor.session();
  const publishing = first.publish('reading', 'value', { qos: 1 });
  await settle();
  peer.connections[0]?.end();
  await expect(publishing).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await settle();
  expect(events.at(-1)?.kind).toBe('stopped');
  const second = await client(peer.transport, { sessionState: supervisor.sessionState, cleanStart: false }).connect();
  await settle();
  expect(peer.sent(1)).toEqual([['reading', 1, true]]);
  expect(events.at(-1)?.kind).toBe('stopped');
  await second.disconnect();
});

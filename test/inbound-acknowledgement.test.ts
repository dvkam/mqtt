import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { createTcpClient } from '../src/index.js';
import {
  createSessionState,
  createTransportClient,
  MqttError,
  ProtocolInputError,
  type ByteClientOptions,
  type ClientDiagnostic,
  type SessionEnd,
} from '../src/portableClient.js';
import { createWebSocketClient } from '../src/ws.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';
import { startTcpPacketPeer } from './experiments/tcp-packet-peer.js';
import { startWebSocketPacketPeer } from './experiments/websocket-packet-peer.js';

type Handlers = Readonly<
  Pick<ByteClientOptions, 'onMessage' | 'onQosOneMessage' | 'onQosTwoMessage' | 'onUnhandledMessage' | 'onDiagnostic'>
>;

const noop = (): void => {};
/** Each handler set a client can have, with the highest QoS it acknowledges. */
const configurations = [
  { name: 'no handler', handlers: {}, acknowledges: 0 },
  { name: 'onMessage', handlers: { onMessage: noop }, acknowledges: 0 },
  { name: 'onQosOneMessage', handlers: { onQosOneMessage: noop }, acknowledges: 1 },
  { name: 'onQosOneMessage and onQosTwoMessage', handlers: { onQosOneMessage: noop, onQosTwoMessage: noop }, acknowledges: 2 },
  { name: 'onUnhandledMessage', handlers: { onUnhandledMessage: noop }, acknowledges: 2 },
] as const;

function publication(qos: 0 | 1 | 2, messageId = 7): Delivery {
  return qos === 0 ? { cmd: 'publish', topic: 'a', payload: 'hi' } : { cmd: 'publish', topic: 'a', payload: 'hi', qos, messageId };
}

async function open(handlers: Handlers, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    onSessionEnd(event) {
      ends.push(event);
    },
    ...handlers,
  }).connect();
  return { session, connection: peer.connection(0), ends };
}

const aboveHandlers = configurations.flatMap(({ name, handlers, acknowledges }) =>
  ([1, 2] as const).filter((qos) => qos > acknowledges).map((qos) => ({ name, handlers, qos })),
);

// MQTT-4.5.0-2: the client acknowledges a PUBLISH also when it does not process the message. At QoS 1 reason 0x83 tells
// the broker that nothing took it.
test.each(aboveHandlers)(
  'a client with $name refuses or drops a QoS $qos PUBLISH, reports it and keeps the session',
  async ({ handlers, qos }: Readonly<{ handlers: Handlers; qos: 1 | 2 }>) => {
    const events: ClientDiagnostic[] = [];
    const { session, connection, ends } = await open({
      ...handlers,
      onDiagnostic(event) {
        if (event.kind === 'refused' || event.kind === 'dropped') events.push(event);
      },
    });
    connection.deliver(publication(qos));
    await settle();
    expect(connection.frames).toEqual([qos === 1 ? [0x40, 3, 0, 7, 0x83] : [0x50, 2, 0, 7]]);
    expect(events).toEqual([{ kind: qos === 1 ? 'refused' : 'dropped', qos }]);
    await session.ping();
    expect(ends).toEqual([]);
    await session.disconnect();
  },
);

test.each(configurations)(
  'a client with $name still receives each PUBLISH up to its QoS',
  async ({ handlers, acknowledges }: Readonly<{ handlers: Handlers; acknowledges: 0 | 1 | 2 }>) => {
    const { session, connection, ends } = await open(handlers);
    connection.deliver(publication(0));
    await settle();
    if (acknowledges >= 1) {
      connection.deliver(publication(1, 3));
      await settle();
    }
    if (acknowledges === 2) {
      connection.deliver(publication(2, 4));
      await settle();
    }
    expect(connection.frames).toEqual(
      [
        [0x40, 2, 0, 3],
        [0x50, 2, 0, 4],
      ].slice(0, acknowledges),
    );
    expect(ends).toEqual([]);
    await session.disconnect();
  },
);

test.each(['createTransportClient', 'createTcpClient', 'createWebSocketClient', 'createBrowserClient'] as const)(
  '%s rejects onQosTwoMessage without onQosOneMessage before the transport opens',
  async (factory) => {
    const peer = exchangeBroker();
    const options = { clientId: 'receiver', onQosTwoMessage: noop };
    // Port 9 is the discard service, which nothing here listens on. A connection attempt would fail with another error.
    const connecting =
      factory === 'createTransportClient'
        ? createTransportClient(peer.transport, options).connect()
        : factory === 'createTcpClient'
          ? createTcpClient({ host: '127.0.0.1', port: 9, ...options }).connect()
          : factory === 'createWebSocketClient'
            ? createWebSocketClient({ url: 'ws://127.0.0.1:9', ...options }).connect()
            : createBrowserClient({ url: 'ws://127.0.0.1:9', ...options }).connect();
    await expect(connecting).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message: 'MQTT onQosTwoMessage needs onQosOneMessage or onUnhandledMessage',
    });
    expect(peer.connections).toEqual([]);
  },
);

const invalidHandlers = [
  ['null', null],
  ['a string', 'handler'],
  ['an object', {}],
  ['false', false],
] as const;

// A handler that is not a function would let the client acknowledge a message that no code received.
test.each(
  (['onQosOneMessage', 'onQosTwoMessage', 'onUnhandledMessage'] as const).flatMap((option) =>
    invalidHandlers.map(([name, value]) => ({ option, name, value })),
  ),
)(
  'an $option that is $name rejects before the transport opens',
  async ({ option, value }: Readonly<{ option: string; value: unknown }>) => {
    const peer = exchangeBroker();
    const options: unknown = { clientId: 'receiver', onQosOneMessage: noop, onQosTwoMessage: noop, [option]: value };
    const factory: unknown = Reflect.apply(createTransportClient, undefined, [peer.transport, options]);
    if (typeof factory !== 'object' || factory === null || !('connect' in factory) || typeof factory.connect !== 'function')
      throw new Error('Expected a client factory');
    await expect(Reflect.apply(factory.connect, factory, [])).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message: `MQTT ${option} must be a function`,
    });
    expect(peer.connections).toEqual([]);
  },
);

const early = [
  { packet: 'a QoS 0 PUBLISH', command: 'PUBLISH', bytes: [0x30, 5, 0, 1, 0x61, 0, 0x68] },
  { packet: 'a QoS 1 PUBLISH', command: 'PUBLISH', bytes: [0x32, 7, 0, 1, 0x61, 0, 7, 0, 0x68] },
  { packet: 'a QoS 2 PUBLISH', command: 'PUBLISH', bytes: [0x34, 7, 0, 1, 0x61, 0, 7, 0, 0x68] },
  { packet: 'a PUBACK', command: 'PUBACK', bytes: [0x40, 2, 0, 1] },
  { packet: 'a PUBREC', command: 'PUBREC', bytes: [0x50, 2, 0, 1] },
  { packet: 'a PUBREC that refuses', command: 'PUBREC', bytes: [0x50, 3, 0, 1, 0x80] },
  { packet: 'a PUBREL', command: 'PUBREL', bytes: [0x62, 2, 0, 1] },
  { packet: 'a PUBCOMP', command: 'PUBCOMP', bytes: [0x70, 2, 0, 1] },
  { packet: 'a SUBACK', command: 'SUBACK', bytes: [0x90, 4, 0, 1, 0, 0] },
  { packet: 'an UNSUBACK', command: 'UNSUBACK', bytes: [0xb0, 4, 0, 1, 0, 0] },
  { packet: 'a PINGRESP', command: 'PINGRESP', bytes: [0xd0, 0] },
] as const;

// MQTT-3.2.0-1: the broker sends CONNACK before any packet other than AUTH.
test.each(configurations.flatMap(({ name, handlers }) => early.map((vector) => ({ name, handlers, ...vector }))))(
  '$packet before CONNACK ends the attempt of a client with $name without DISCONNECT',
  async ({ handlers, command, bytes }: Readonly<{ handlers: Handlers; command: string; bytes: readonly number[] }>) => {
    const peer = exchangeBroker({ early: bytes });
    const called = vi.fn<() => void>();
    const failure = await createTransportClient(peer.transport, {
      clientId: 'receiver',
      ...handlers,
      ...('onMessage' in handlers ? { onMessage: called } : {}),
      ...('onQosOneMessage' in handlers ? { onQosOneMessage: called } : {}),
      ...('onQosTwoMessage' in handlers ? { onQosTwoMessage: called } : {}),
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(failure).toBeInstanceOf(ProtocolInputError);
    expect(failure).toMatchObject({
      code: 'ERR_MQTT_PROTOCOL',
      fatal: true,
      reasonCode: 0x82,
      message: `MQTT ${command} arrived before CONNACK`,
    });
    await settle();
    expect(called).not.toHaveBeenCalled();
    expect(peer.connection(0).frames).toEqual([]);
    expect(peer.connection(0).closes).toEqual([true]);
  },
);

test.each([0, 1, 2] as const)('no handler runs for a coalesced QoS %i PUBLISH on an unheld session', async (qos) => {
  const peer = exchangeBroker({
    connack: () => ({ sessionPresent: true }),
    answer: ({ cmd }) => (cmd === 'connect' ? [publication(qos)] : undefined),
  });
  const received: string[] = [];
  const receive = ({ topic }: Readonly<{ topic: string }>): void => {
    received.push(topic);
  };
  await expect(
    createTransportClient(peer.transport, {
      clientId: 'receiver',
      cleanStart: false,
      sessionExpiryInterval: 60,
      sessionState: createSessionState(),
      onMessage: receive,
      onQosOneMessage: receive,
      onQosTwoMessage: receive,
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING', reasonCode: 0 });
  await settle();
  expect(received).toEqual([]);
  expect(peer.sent(0)).toEqual(['disconnect']);
  expect(peer.connection(0).frames).toEqual([[0xe0, 0]]);
});

test.each([
  ['PUBREL', { cmd: 'pubrel', messageId: 7, reasonCode: 0 }],
  ['PUBLISH without a handler', publication(2)],
] satisfies [string, Delivery][])('a coalesced %s does not change the missing-session refusal', async (_name, packet) => {
  const peer = exchangeBroker({
    connack: () => ({ sessionPresent: true }),
    answer: ({ cmd }) => (cmd === 'connect' ? [packet] : undefined),
  });
  await expect(
    createTransportClient(peer.transport, {
      clientId: 'receiver',
      cleanStart: false,
      sessionExpiryInterval: 60,
      sessionState: createSessionState(),
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING', reasonCode: 0 });
  expect(peer.connection(0).frames).toEqual([[0xe0, 0]]);
});

test('a held session delivers a coalesced QoS 0 PUBLISH once', async () => {
  const sessionState = createSessionState();
  const peer = exchangeBroker({
    connack: (connection) => ({ sessionPresent: connection === 2 }),
    answer: ({ cmd }, connection) => (cmd === 'connect' && connection === 2 ? [publication(0)] : undefined),
  });
  const onMessage = vi.fn<() => void>();
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState, onMessage };
  const first = await createTransportClient(peer.transport, options).connect();
  await first.disconnect();
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  expect(onMessage).toHaveBeenCalledTimes(1);
  await second.disconnect();
});

test('a coalesced QoS 0 PUBLISH does not reach the handler when stored exchanges conflict', async () => {
  const sessionState = createSessionState();
  const peer = exchangeBroker({
    connack: (connection) => (connection === 2 ? { sessionPresent: true, maximumQoS: 0 } : {}),
    answer: ({ cmd }, connection) => (cmd === 'connect' && connection === 2 ? [publication(0)] : undefined),
  });
  const onMessage = vi.fn<() => void>();
  const options = { clientId: 'receiver', sessionExpiryInterval: 60, sessionState, onMessage };
  const first = await createTransportClient(peer.transport, options).connect();
  const publishing = first.publish('stored', 'x', { qos: 1 }).catch((error: unknown) => error);
  await settle();
  peer.connection(0).end();
  await publishing;
  await expect(createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_SESSION_CONFLICT',
    reasonCode: 0,
  });
  expect(onMessage).not.toHaveBeenCalled();
  expect(peer.connection(1).frames).toEqual([[0xe0, 0]]);
});

test('a DISCONNECT before CONNACK ends the attempt with the reason code the broker sent', async () => {
  const peer = exchangeBroker({ early: [0xe0, 1, 0x89] });
  await expect(createTransportClient(peer.transport, { clientId: 'receiver' }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_BROKER_DISCONNECT',
    reasonCode: 0x89,
  });
  expect(peer.connection(0).frames).toEqual([]);
});

const adapters = ['tcp', 'node-websocket', 'browser'] as const;
type Adapter = (typeof adapters)[number];

// The reply to PINGREQ is the PUBLISH under test, a QoS 0 PUBLISH and PINGRESP.
test.each(
  adapters.flatMap((adapter) => aboveHandlers.map((vector: Readonly<(typeof aboveHandlers)[number]>) => ({ adapter, ...vector }))),
)(
  '$adapter refuses or drops a QoS $qos PUBLISH to a client with $name and delivers the next message',
  async ({ adapter, handlers, qos }: Readonly<{ adapter: Adapter; handlers: Handlers; qos: 1 | 2 }>) => {
    const reply = [qos === 1 ? 0x32 : 0x34, 7, 0, 1, 0x61, 0, 7, 0, 0x68, 0x30, 4, 0, 1, 0x62, 0, 0xd0, 0];
    const topics: string[] = [];
    const unhandled: ClientDiagnostic[] = [];
    const options = {
      clientId: 'receiver',
      timeoutMs: 1000,
      ...handlers,
      onMessage({ topic }: Readonly<{ topic: string }>) {
        topics.push(topic);
      },
      onDiagnostic(event: ClientDiagnostic) {
        if (event.kind === 'refused' || event.kind === 'dropped') unhandled.push(event);
      },
    };
    const peer =
      adapter === 'tcp' ? await startTcpPacketPeer('fixed-reply', reply) : await startWebSocketPacketPeer('fixed-reply', reply);
    try {
      const client = await (
        'host' in peer
          ? createTcpClient({ ...peer, ...options })
          : adapter === 'browser'
            ? createBrowserClient({ ...peer, ...options })
            : createWebSocketClient({ ...peer, ...options })
      ).connect();
      await client.ping();
      expect(topics).toEqual(['b']);
      // The event of a refusal follows the write of its PUBACK.
      await expect.poll(() => unhandled).toEqual([{ kind: qos === 1 ? 'refused' : 'dropped', qos }]);
      await client.disconnect();
      // The peer can read the DISCONNECT after the client closed its side.
      await expect.poll(() => peer.disconnectReasons).toEqual([0]);
    } finally {
      await peer.close();
    }
  },
);

const both: Handlers = { onQosOneMessage: noop, onQosTwoMessage: noop };

/**
 * Connect with a new session state, subscribe at QoS 2 with both handlers and disconnect. The broker grants `granted`, and
 * it answers Session Present true to every later connection that sends Clean Start false.
 */
async function subscribed(granted: 0 | 1 | 2) {
  let sessionPresent = false;
  const peer = exchangeBroker({ connack: () => ({ sessionPresent }), suback: () => granted });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await first.subscribe('a', { qos: 2 });
  await first.disconnect();
  const resume = async (handlers: Handlers, cleanStart = false) => {
    sessionPresent = !cleanStart;
    return createTransportClient(peer.transport, { ...options, cleanStart, ...handlers }).connect();
  };
  return { peer, resume };
}

test.each([
  {
    granted: 2,
    handlers: { onQosOneMessage: noop },
    name: 'onQosOneMessage',
    needs: 'onQosTwoMessage and onQosOneMessage, or onUnhandledMessage',
  },
  { granted: 2, handlers: {}, name: 'no handler', needs: 'onQosTwoMessage and onQosOneMessage, or onUnhandledMessage' },
  { granted: 1, handlers: {}, name: 'no handler', needs: 'onQosOneMessage or onUnhandledMessage' },
] as const)(
  'a session state that was granted QoS $granted rejects a resuming client with $name before the transport opens',
  async ({ granted, handlers, needs }: Readonly<{ granted: 1 | 2; handlers: Handlers; needs: string }>) => {
    const { peer, resume } = await subscribed(granted);
    await expect(resume(handlers)).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
      message: `MQTT session can hold a QoS ${String(granted)} subscription, which needs ${needs}`,
    });
    expect(peer.connections).toHaveLength(1);
    // The rejected attempt did not claim the state.
    const resumed = await resume(both);
    expect(resumed.connection.sessionPresent).toBe(true);
    await resumed.disconnect();
  },
);

test.each([
  { granted: 1, handlers: { onQosOneMessage: noop }, name: 'onQosOneMessage' },
  { granted: 0, handlers: {}, name: 'no handler' },
] as const)(
  'a session state that was granted QoS $granted lets a client with $name resume',
  async ({ granted, handlers }: Readonly<{ granted: 0 | 1; handlers: Handlers }>) => {
    const { resume } = await subscribed(granted);
    const resumed = await resume(handlers);
    expect(resumed.connection.sessionPresent).toBe(true);
    await resumed.disconnect();
  },
);

test('Clean Start true ignores what the session state was granted, and the new session starts without a grant', async () => {
  const { peer, resume } = await subscribed(2);
  const clean = await resume({}, true);
  expect(clean.connection.sessionPresent).toBe(false);
  await clean.disconnect();
  // Session Present false on the clean connection dropped the grant, so a later resume needs no handler.
  const resumed = await resume({});
  await resumed.disconnect();
  expect(peer.connections).toHaveLength(3);
});

test('Session Present false drops what the session state was granted', async () => {
  const sessionState = createSessionState();
  const peer = exchangeBroker();
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState, cleanStart: false };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await first.subscribe('a', { qos: 2 });
  await first.disconnect();
  // The broker lost the session and answers Session Present false to a client that still has both handlers.
  const second = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await second.disconnect();
  const third = await createTransportClient(peer.transport, options).connect();
  await third.disconnect();
  expect(peer.connections).toHaveLength(3);
});

test('a later grant of a lower QoS does not lower what the session state was granted', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1 }),
    suback: (topic) => (topic === 'a' ? 2 : 0),
  });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await first.subscribe('a', { qos: 2 });
  await first.subscribe('b', { qos: 2 });
  await first.disconnect();
  await expect(createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT session can hold a QoS 2 subscription, which needs onQosTwoMessage and onQosOneMessage, or onUnhandledMessage',
  });
});

test('an unsubscribe does not lower what the session state was granted', async () => {
  const sessionState = createSessionState();
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1 }),
    answer: (packet) => (packet.cmd === 'unsubscribe' ? [] : undefined),
  });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await first.subscribe('a', { qos: 2 });
  const unsubscribing = first.unsubscribe('a');
  await settle();
  peer.connection(0).deliverBytes([0xb0, 4, 0, 2, 0, 0]);
  await unsubscribing;
  await first.disconnect();
  await expect(createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
});

test.each([
  ['no handler', {}],
  ['only onQosOneMessage', { onQosOneMessage: noop }],
])('a client with %s cannot adopt a broker session', async (_name, handlers: Handlers) => {
  // Another process can have subscribed at QoS 2 under this Client Identifier, and no packet says so.
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }) });
  const sessionState = createSessionState();
  const options = { clientId: 'resume', cleanStart: false, sessionExpiryInterval: 60, sessionState };
  const adopting = createTransportClient(peer.transport, { ...options, adoptBrokerSession: true, ...handlers }).connect();
  await expect(adopting).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    fatal: false,
    message:
      'MQTT adoptBrokerSession needs onQosTwoMessage and onQosOneMessage, or onUnhandledMessage, because the session can hold a subscription at any QoS',
  });
  expect(peer.connections).toHaveLength(0);
  // The option has no effect on a connection with Clean Start true.
  const clean = exchangeBroker();
  const started = createTransportClient(clean.transport, {
    ...options,
    ...handlers,
    cleanStart: true,
    adoptBrokerSession: true,
  });
  await (await started.connect()).disconnect();
  // The state holds that session, so the option has nothing to adopt and asks for no handler.
  const held = await createTransportClient(peer.transport, { ...options, ...handlers, adoptBrokerSession: true }).connect();
  await held.disconnect();
});

test('a client with both handlers takes the messages of an adopted session, and a later client needs both handlers too', async () => {
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }) });
  const delivered: number[] = [];
  const handle = ({ qos }: Readonly<{ qos: number }>) => {
    delivered.push(qos);
  };
  const options = { clientId: 'resume', cleanStart: false, sessionExpiryInterval: 60, sessionState: createSessionState() };
  const adopted = await createTransportClient(peer.transport, {
    ...options,
    adoptBrokerSession: true,
    onQosOneMessage: handle,
    onQosTwoMessage: handle,
  }).connect();
  peer.connection(0).deliver(publication(2));
  await settle();
  expect(delivered).toEqual([2]);
  await adopted.disconnect();
  await expect(createTransportClient(peer.transport, { ...options, onQosOneMessage: noop }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT session can hold a QoS 2 subscription, which needs onQosTwoMessage and onQosOneMessage, or onUnhandledMessage',
  });
  expect(peer.connections).toHaveLength(1);
});

test.each([1, 2] as const)('a SUBSCRIBE at QoS %i whose SUBACK never arrived counts for a later connection', async (qos) => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1 }),
    withholdSuback: () => true,
  });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  const subscribing = first.subscribe('a', { qos }).catch((reason: unknown) => reason);
  await settle();
  peer.connection(0).end();
  await expect(subscribing).resolves.toBeInstanceOf(Error);
  // The broker can hold the subscription, because it answered a SUBSCRIBE that it got (MQTT-3.8.4-1).
  await expect(createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: `MQTT session can hold a QoS ${String(qos)} subscription, which needs ${qos === 2 ? 'onQosTwoMessage and onQosOneMessage, or onUnhandledMessage' : 'onQosOneMessage or onUnhandledMessage'}`,
  });
  expect(peer.connections).toHaveLength(1);
});

test.each([
  ['the broker granted QoS 2', 2, 'ERR_MQTT_INVALID_ARGUMENT'],
  ['the broker sent no SUBACK', undefined, 'ERR_MQTT_INVALID_ARGUMENT'],
  ['the broker granted QoS 0', 0, 'connected'],
] as const)(
  'a write that fails with ERR_MQTT_CAPACITY after %s keeps what the broker can hold',
  async (_name, granted, outcome) => {
    const peer = exchangeBroker({
      suback: () => granted ?? 0,
      withholdSuback: () => granted === undefined,
      connack: (index) => ({ sessionPresent: index > 1 }),
      immediate: true,
      fail: ({ cmd }) => (cmd === 'subscribe' ? new MqttError('ERR_MQTT_CAPACITY', 'The transport has its own limit') : undefined),
    });
    const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
    const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
    await expect(first.subscribe('a', { qos: 2 })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    const resuming = createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
    await expect(
      resuming.then(
        () => 'connected',
        (reason: unknown) => (reason instanceof MqttError ? reason.code : reason),
      ),
    ).resolves.toBe(outcome);
  },
);

test('a SUBACK counts when the connection ends before the write of its SUBSCRIBE completes', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1 }),
    suback: () => 0,
    hold: ({ cmd }) => cmd === 'subscribe',
  });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  const subscribing = first.subscribe('a', { qos: 2 }).catch((reason: unknown) => reason);
  await settle();
  peer.connection(0).end();
  await expect(subscribing).resolves.toBeInstanceOf(Error);
  await (await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).disconnect();
});

test('a SUBSCRIBE that the write budget refused counts for no later connection', async () => {
  let buffered = 0;
  const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }), buffered: () => buffered });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState(), maxBufferedBytes: 64 };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  buffered = 64;
  await expect(first.subscribe('a', { qos: 2 })).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(peer.sent(0)).not.toContain('subscribe');
  buffered = 0;
  await (await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect()).disconnect();
});

test('a SUBSCRIBE that the broker refused, or that the client never wrote, counts for no later connection', async () => {
  const peer = exchangeBroker({
    connack: (index) => ({ sessionPresent: index > 1, maximumPacketSize: 32 }),
    suback: () => 0x87,
  });
  const options = { clientId: 'resume', sessionExpiryInterval: 60, sessionState: createSessionState() };
  const first = await createTransportClient(peer.transport, { ...options, ...both }).connect();
  await expect(first.subscribe('a', { qos: 2 })).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED' });
  await expect(first.subscribe('a'.repeat(40), { qos: 2 })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  await first.disconnect();
  const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  expect(second.connection.sessionPresent).toBe(true);
  await second.disconnect();
});

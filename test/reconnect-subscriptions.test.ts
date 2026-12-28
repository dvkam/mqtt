import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { MqttError } from '../src/mqttError.js';
import { createSessionState, createTransportClient, type ByteClientOptions } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent, type ReconnectOptions } from '../src/reconnect.js';
import type { ClientFactory } from '../src/session.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { broker, type Script } from './experiments/scripted-broker.js';

interface Mode {
  readonly reconnect: ReconnectOptions;
  readonly factory: Partial<ByteClientOptions>;
}

// The two ways a reconnecting client keeps one MQTT session across connections. With `resume` it shares its own session
// state and sends Clean Start true first. With a session state from the caller, every attempt sends Clean Start false.
const modes: readonly (readonly [string, () => Mode])[] = [
  ['resume', () => ({ reconnect: { resume: true }, factory: {} })],
  [
    'a sessionState in the factory options',
    () => ({ reconnect: {}, factory: { cleanStart: false, sessionState: createSessionState() } }),
  ],
];

function supervise(
  script: Readonly<Script>,
  mode: ReadonlyDeep<Mode>,
  reconnect: Readonly<ReconnectOptions> = {},
  /** Replaces the factory of the nth attempt, counted from 0. `end` ends the connection that the attempt opens. */
  wrap: (factory: Readonly<ClientFactory>, attempt: number, end: () => void) => ClientFactory = (factory) => factory,
) {
  const peer = broker(script);
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => {
      const attempt = peer.connections.length;
      return wrap(createTransportClient(peer.transport, options), attempt, () => {
        peer.connections[attempt]?.end();
      });
    },
    { clientId: 'intents', sessionExpiryInterval: 600, onMessage() {}, ...mode.factory },
    {
      // Every retry delay is 50 ms.
      random: () => 0,
      initialDelayMs: 100,
      maxDelayMs: 100,
      subscriptions: [{ topic: 'commands/#', qos: 1 }],
      ...mode.reconnect,
      ...reconnect,
      async onReconnect(event) {
        events.push(event);
        await reconnect.onReconnect?.(event);
      },
    },
  );
  /** Ends the nth connection, counted from 0, and waits until the next attempt has run. */
  const reconnectAfter = async (index: number): Promise<void> => {
    peer.connections[index]?.end();
    await vi.advanceTimersByTimeAsync(50);
  };
  return { peer, client, events, reconnectAfter };
}

const granted = { topic: 'commands/#', qos: 1, result: { grantedQos: 1 } };

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

test.each(modes)('subscribes on a resumed session whose SUBACK never arrived, with %s', async (_name, mode) => {
  const { peer, client, events, reconnectAfter } = supervise(
    { sessionPresent: (connection) => connection > 1, suback: (_topic, connection) => (connection === 1 ? undefined : 1) },
    mode(),
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.received(0).commands).toEqual(['connect', 'subscribe']);
  expect(events).toEqual([]);
  await reconnectAfter(0);
  await client.session();
  expect(peer.connections[1]?.packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  expect(peer.received(1).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 1, resumed: true, subscriptions: [granted] });
  await client.disconnect();
});

test.each(modes)('subscribes on a resumed session whose SUBSCRIBE was never written, with %s', async (_name, mode) => {
  const { peer, client, events } = supervise(
    { sessionPresent: (connection) => connection > 1, failSubscribeWrite: (connection) => connection === 1, suback: () => 1 },
    mode(),
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(events).toMatchObject([{ kind: 'retrying', error: { code: 'ERR_MQTT_TRANSPORT', message: 'write EPIPE' } }]);
  expect(peer.received(0).commands).toEqual(['connect']);
  await vi.advanceTimersByTimeAsync(50);
  await client.session();
  expect(peer.connections[1]?.packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  expect(peer.received(1).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 1, resumed: true, subscriptions: [granted] });
  await client.disconnect();
});

test.each(modes)('makes no SUBSCRIBE on a resumed session after a SUBACK for every intent, with %s', async (_name, mode) => {
  const { peer, client, events, reconnectAfter } = supervise(
    { sessionPresent: (connection) => connection > 1, suback: () => 1 },
    mode(),
  );
  await client.session();
  expect(events.at(-1)).toMatchObject({ kind: 'connected', resumed: false, subscriptions: [granted] });
  await reconnectAfter(0);
  await client.session();
  await reconnectAfter(1);
  await client.session();
  for (const index of [1, 2]) expect(peer.received(index).commands).toEqual(['connect']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 3, resumed: true, subscriptions: [] });
  await client.disconnect();
});

test.each(modes)(
  'subscribes again after Session Present false, and not on the resume that follows, with %s',
  async (_name, mode) => {
    const { peer, client, events, reconnectAfter } = supervise(
      { sessionPresent: (connection) => connection === 3, suback: () => 1 },
      mode(),
    );
    await client.session();
    await reconnectAfter(0);
    await client.session();
    expect(peer.received(1).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: false, subscriptions: [granted] });
    await reconnectAfter(1);
    await client.session();
    expect(peer.received(2).commands).toEqual(['connect']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 3, resumed: true, subscriptions: [] });
    await client.disconnect();
  },
);

test.each(modes)('Session Present false clears what an earlier SUBACK told the client, with %s', async (_name, mode) => {
  const { peer, client, events, reconnectAfter } = supervise(
    { sessionPresent: (connection) => connection === 3, suback: (_topic, connection) => (connection === 2 ? undefined : 1) },
    mode(),
  );
  await client.session();
  await reconnectAfter(0);
  expect(peer.received(1).commands).toEqual(['connect', 'subscribe']);
  await reconnectAfter(1);
  await client.session();
  expect(peer.received(2).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
  await client.disconnect();
});

test('after resetSession() the CONNACK says Session Present false, so a SUBACK from before the call no longer counts', async () => {
  const { peer, client, events, reconnectAfter } = supervise(
    { sessionPresent: (connection) => connection > 2, suback: (_topic, connection) => (connection === 2 ? undefined : 1) },
    { reconnect: { resume: true }, factory: {} },
  );
  await client.session();
  client.resetSession();
  await reconnectAfter(0);
  expect(peer.connections[1]?.packets[0]).toMatchObject({ cmd: 'connect', cleanStart: true });
  expect(peer.received(1).commands).toEqual(['connect', 'subscribe']);
  await reconnectAfter(1);
  await client.session();
  expect(peer.connections[2]?.packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  expect(peer.received(2).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
  await reconnectAfter(2);
  await client.session();
  expect(peer.received(3).commands).toEqual(['connect']);
  await client.disconnect();
});

test.each(modes)(
  'a refused SUBACK settles its intent, so a resumed session gets no second SUBSCRIBE, with %s',
  async (_name, mode) => {
    const { peer, client, events, reconnectAfter } = supervise(
      { sessionPresent: (connection) => connection > 1, suback: (topic) => (topic === 'denied/#' ? 0x87 : 1) },
      mode(),
      { subscriptions: [{ topic: 'commands/#', qos: 1 }, { topic: 'denied/#' }] },
    );
    await client.session();
    expect(events.at(-1)).toMatchObject({
      kind: 'connected',
      subscriptions: [granted, { topic: 'denied/#', qos: 0, error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false } }],
    });
    await reconnectAfter(0);
    await client.session();
    expect(peer.received(1).commands).toEqual(['connect']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', resumed: true, subscriptions: [] });
    await client.disconnect();
  },
);

test.each(modes)('makes every subscription again when one SUBACK is missing, with %s', async (_name, mode) => {
  const { peer, client, events, reconnectAfter } = supervise(
    {
      sessionPresent: (connection) => connection > 1,
      suback: (topic, connection) => (connection === 1 && topic === 'alerts' ? undefined : 1),
    },
    mode(),
    {
      subscriptions: [
        { topic: 'commands/#', qos: 1 },
        { topic: 'alerts', qos: 1 },
      ],
    },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.received(0).topics).toEqual(['commands/#', 'alerts']);
  await reconnectAfter(0);
  await client.session();
  expect(peer.received(1).topics).toEqual(['commands/#', 'alerts']);
  expect(events.at(-1)).toMatchObject({
    kind: 'connected',
    resumed: true,
    subscriptions: [granted, { topic: 'alerts', qos: 1, result: { grantedQos: 1 } }],
  });
  await client.disconnect();
});

test.each(modes)(
  'ERR_MQTT_INVALID_ARGUMENT settles its intent, so a resumed session gets no second SUBSCRIBE, with %s',
  async (_name, mode) => {
    const { peer, client, events, reconnectAfter } = supervise(
      { sessionPresent: (connection) => connection > 1, suback: () => 1, sharedSubscriptions: false },
      mode(),
      {
        // The broker allows no shared subscriptions, so the client rejects the second intent on every connection.
        subscriptions: [
          { topic: 'commands/#', qos: 1 },
          { topic: '$share/group/exact', qos: 1 },
        ],
      },
    );
    await client.session();
    expect(peer.received(0).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({
      kind: 'connected',
      resumed: false,
      subscriptions: [granted, { topic: '$share/group/exact', qos: 1, error: { code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false } }],
    });
    await reconnectAfter(0);
    await client.session();
    expect(peer.received(1).commands).toEqual(['connect']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', resumed: true, subscriptions: [] });
    await client.disconnect();
  },
);

test.each(modes)(
  'ERR_MQTT_CAPACITY does not settle its intent, so the next resume makes every subscription again, with %s',
  async (_name, mode) => {
    const long = 'alerts/building-7/floor-3';
    const { peer, client, events, reconnectAfter } = supervise(
      {
        // The broker loses the session before the second connection, whose Maximum Packet Size is too small for the long filter.
        sessionPresent: (connection) => connection > 2,
        // The SUBSCRIBE for the long filter has 33 bytes and the one for commands/# has 18.
        maximumPacketSize: (connection) => (connection === 2 ? 20 : undefined),
        suback: () => 1,
      },
      mode(),
      {
        subscriptions: [
          { topic: 'commands/#', qos: 1 },
          { topic: long, qos: 1 },
        ],
      },
    );
    const both = [granted, { topic: long, qos: 1, result: { grantedQos: 1 } }];
    await client.session();
    expect(events.at(-1)).toMatchObject({ kind: 'connected', subscriptions: both });
    await reconnectAfter(0);
    await client.session();
    expect(peer.received(1).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({
      kind: 'connected',
      resumed: false,
      subscriptions: [granted, { topic: long, qos: 1, error: { code: 'ERR_MQTT_CAPACITY', fatal: false } }],
    });
    await reconnectAfter(1);
    await client.session();
    expect(peer.received(2).topics).toEqual(['commands/#', long]);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', resumed: true, subscriptions: both });
    await reconnectAfter(2);
    await client.session();
    expect(peer.received(3).commands).toEqual(['connect']);
    await client.disconnect();
  },
);

test.each(modes)('subscribes on a session that it adopts from an earlier client, with %s', async (_name, mode) => {
  const { reconnect, factory } = mode();
  const { peer, client, events } = supervise(
    { sessionPresent: () => true, suback: () => 1 },
    { reconnect, factory: { ...factory, cleanStart: false, adoptBrokerSession: true, onMessage() {} } },
  );
  await client.session();
  expect(peer.received(0).topics).toEqual(['commands/#']);
  expect(events).toMatchObject([{ kind: 'connected', generation: 1, resumed: true, subscriptions: [granted] }]);
  await client.disconnect();
});

test.each(modes)('subscribes on a resumed session after an attempt whose CONNACK never arrived, with %s', async (_name, mode) => {
  // The broker lost the session. The second CONNECT starts a new one, and its CONNACK with Session Present false is lost.
  const { peer, client, events, reconnectAfter } = supervise(
    {
      connack: (connection) => (connection === 2 ? undefined : 0),
      sessionPresent: (connection) => connection === 3,
      suback: () => 1,
    },
    mode(),
  );
  await client.session();
  await reconnectAfter(0);
  expect(peer.received(1).commands).toEqual(['connect']);
  await reconnectAfter(1);
  await client.session();
  expect(peer.received(2).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
  await client.disconnect();
});

test.each(modes)(
  'keeps what it knows through a refused CONNACK, so the resume after it gets no SUBSCRIBE, with %s',
  async (_name, mode) => {
    const { peer, client, events, reconnectAfter } = supervise(
      { connack: (connection) => (connection === 2 ? 0x88 : 0), sessionPresent: (connection) => connection === 3, suback: () => 1 },
      mode(),
    );
    await client.session();
    await reconnectAfter(0);
    expect(events.at(-1)).toMatchObject({ kind: 'retrying', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x88 } });
    await vi.advanceTimersByTimeAsync(50);
    await client.session();
    expect(peer.received(2).commands).toEqual(['connect']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [] });
    await client.disconnect();
  },
);

test.each(modes)(
  'an attempt that retryNow() starts from the event of a refused CONNACK loses its own CONNACK, and the resume subscribes, with %s',
  async (_name, mode) => {
    let retryNow = (): boolean => false;
    // The broker loses the session after the refusal. The third CONNECT starts a new one, and its CONNACK is lost.
    const { peer, client, events } = supervise(
      {
        connack: (connection) => (connection === 2 ? 0x88 : connection === 3 ? undefined : 0),
        sessionPresent: (connection) => connection === 4,
        suback: () => 1,
      },
      mode(),
      {
        onReconnect(event) {
          if (event.kind === 'retrying' && event.error instanceof MqttError && event.error.code === 'ERR_MQTT_REFUSED') retryNow();
        },
      },
    );
    retryNow = () => client.retryNow();
    await client.session();
    peer.connections[0]?.end();
    await vi.advanceTimersByTimeAsync(50);
    expect(peer.connections).toHaveLength(3);
    expect(peer.received(2).commands).toEqual(['connect']);
    peer.connections[2]?.end();
    await vi.advanceTimersByTimeAsync(50);
    await client.session();
    expect(peer.received(3).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
    await client.disconnect();
  },
);

test.each(modes)(
  'a refused PUBACK that rejects connect() of a factory from create is no refused CONNACK, and the resume subscribes, with %s',
  async (_name, mode) => {
    // The broker loses the session before the second connection and refuses every QoS 1 PUBLISH with Quota exceeded.
    const { peer, client, events, reconnectAfter } = supervise(
      { sessionPresent: (connection) => connection === 3, suback: () => 1, pubackCode: 0x97 },
      mode(),
      {},
      (inner, attempt) => ({
        async connect() {
          const session = await inner.connect();
          // The second attempt publishes a birth message before it hands the session over.
          if (attempt === 1) await session.publish('status/intents', 'online', { qos: 1 });
          return session;
        },
      }),
    );
    await client.session();
    await reconnectAfter(0);
    expect(peer.received(1).commands).toEqual(['connect', 'publish']);
    expect(events.at(-1)).toMatchObject({ kind: 'retrying', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x97, fatal: false } });
    await reconnectAfter(1);
    await client.session();
    expect(peer.received(2).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
    await client.disconnect();
  },
);

test.each(modes)(
  'a refusal that a handler rethrows before connect() resolves is no refused CONNACK, and the resume subscribes, with %s',
  async (_name, mode) => {
    const { reconnect, factory } = mode();
    const { peer, client, events, reconnectAfter } = supervise(
      {
        sessionPresent: (connection) => connection === 3,
        // The second connection starts a new session, and a PUBLISH follows its CONNACK at once.
        afterConnack: (connection) =>
          connection === 2 ? [{ cmd: 'publish', topic: 'commands/1', payload: Uint8Array.of(1), qos: 0, retain: false }] : [],
        suback: () => 1,
      },
      {
        reconnect,
        factory: {
          ...factory,
          // A handler that passes on the refusal of a publish it made elsewhere, here Quota exceeded.
          onMessage() {
            throw new MqttError('ERR_MQTT_REFUSED', 'MQTT publication refused', { reasonCode: 0x97, fatal: false });
          },
        },
      },
    );
    await client.session();
    await reconnectAfter(0);
    expect(peer.received(1).commands).toEqual(['connect']);
    const retrying = events.at(-1);
    expect(retrying).toMatchObject({ kind: 'retrying', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x97, fatal: true } });
    expect(retrying?.kind === 'retrying' ? retrying.error.cause : undefined).toMatchObject({ fatal: false });
    await vi.advanceTimersByTimeAsync(50);
    await client.session();
    expect(peer.received(2).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
    await client.disconnect();
  },
);

test.each(modes)(
  'a fatal ERR_MQTT_REFUSED that ends a session after connect() resolved is no refused CONNACK, and the resume subscribes, with %s',
  async (_name, mode) => {
    const { reconnect, factory } = mode();
    const { peer, client, events, reconnectAfter } = supervise(
      { sessionPresent: (connection) => connection === 3, suback: (_topic, connection) => (connection === 2 ? undefined : 1) },
      {
        reconnect,
        factory: {
          ...factory,
          // An error that the application builds itself, with the fatal flag and without a cause, as a refused CONNACK has.
          onMessage() {
            throw new MqttError('ERR_MQTT_REFUSED', 'Quota exceeded elsewhere', { reasonCode: 0x97 });
          },
        },
      },
    );
    await client.session();
    await reconnectAfter(0);
    expect(peer.received(1).commands).toEqual(['connect', 'subscribe']);
    peer.connections[1]?.deliver({ cmd: 'publish', topic: 'commands/1', payload: Uint8Array.of(1), qos: 0, retain: true });
    await vi.advanceTimersByTimeAsync(0);
    const retrying = events.at(-1);
    expect(retrying).toMatchObject({ kind: 'retrying', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x97, fatal: true } });
    expect(retrying?.kind === 'retrying' ? retrying.error.cause : 'no event').toBeUndefined();
    await vi.advanceTimersByTimeAsync(50);
    await client.session();
    expect(peer.received(2).topics).toEqual(['commands/#']);
    expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
    await client.disconnect();
  },
);

test.each(modes)('subscribes again on the resume after a connection that never opened, with %s', async (_name, mode) => {
  // The client cannot tell an open that failed from a CONNECT whose CONNACK was lost, so it treats both alike.
  const { peer, client, events, reconnectAfter } = supervise(
    { refuse: (connection) => connection === 2, sessionPresent: (connection) => connection === 3, suback: () => 1 },
    mode(),
  );
  await client.session();
  await reconnectAfter(0);
  expect(peer.received(1).commands).toEqual([]);
  expect(events.at(-1)).toMatchObject({ kind: 'retrying', error: { message: 'connect ECONNREFUSED' } });
  await vi.advanceTimersByTimeAsync(50);
  await client.session();
  expect(peer.received(2).topics).toEqual(['commands/#']);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, resumed: true, subscriptions: [granted] });
  await client.disconnect();
});

test.each(modes)(
  'subscribes again when the session ended after its SUBACK and before the connected event, with %s',
  async (_name, mode) => {
    const { reconnect, factory } = mode();
    const ended = Promise.withResolvers<void>();
    const { peer, client, events } = supervise(
      { sessionPresent: (connection) => connection > 1, suback: () => 1 },
      {
        reconnect,
        factory: {
          ...factory,
          onSessionEnd() {
            ended.resolve();
          },
        },
      },
      {},
      (inner, attempt, end) => ({
        async connect() {
          const session = await inner.connect();
          if (attempt > 0) return session;
          return {
            ...session,
            // The SUBACK of the first connection arrives, and the session ends before the reconnecting client reads the result.
            async subscribe(topic, options) {
              const result = await session.subscribe(topic, options);
              end();
              await ended.promise;
              return result;
            },
          };
        },
      }),
    );
    await vi.advanceTimersByTimeAsync(50);
    await client.session();
    expect(peer.received(0).commands).toEqual(['connect', 'subscribe']);
    expect(peer.received(1).topics).toEqual(['commands/#']);
    expect(events).toMatchObject([
      { kind: 'retrying' },
      { kind: 'connected', generation: 1, resumed: true, subscriptions: [granted] },
    ]);
    await client.disconnect();
  },
);

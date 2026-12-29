import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteTransport } from '../src/byteTransport.js';
import { batch, parallel } from '../src/delivery.js';
import { respond } from '../src/request.js';
import { MqttError } from '../src/mqttError.js';
import { createTransportClient } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent, type ReconnectOptions, type SubscriptionIntent } from '../src/reconnect.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import type { ClientFactory, SessionEnd } from '../src/session.js';
import { broker } from './experiments/scripted-broker.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

/** A newly opened session holds one timer, for its Keep Alive. */
const sessionTimers = 1;

type FactoryOptions = Partial<Omit<ByteClientOptions, 'clientId'>>;

function reconnecting(
  transport: Readonly<ByteTransport>,
  reconnect: Readonly<ReconnectOptions> = {},
  factory: ReadonlyDeep<FactoryOptions> = {},
) {
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(transport, options),
    { clientId: 'reconnect', onMessage() {}, ...factory },
    {
      random: () => 0,
      ...reconnect,
      async onReconnect(event) {
        events.push(event);
        await reconnect.onReconnect?.(event);
      },
    },
  );
  return { client, events };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

test('opens a new session after the connection ends, once the jittered delay has passed', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport);
  const first = await client.session();
  expect(events).toMatchObject([{ kind: 'connected', generation: 1, attempt: 1 }]);
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  // With random() = 0, the first delay is half of initialDelayMs.
  expect(events[1]).toMatchObject({ kind: 'retrying', attempt: 2, delayMs: 500 });
  await vi.advanceTimersByTimeAsync(499);
  expect(peer.connections).toHaveLength(1);
  await vi.advanceTimersByTimeAsync(1);
  const second = await client.session();
  expect(second).not.toBe(first);
  expect(peer.connections[1]?.packets[0]?.cmd).toBe('connect');
  expect(events[2]).toMatchObject({ kind: 'connected', generation: 2, attempt: 2, resumed: false, previous: { kind: 'error' } });
  expect(peer.connections[1]?.packets[0]).toMatchObject({ cleanStart: true });
  await client.disconnect();
});

test('returns the same session promise until that session ends', async () => {
  const peer = broker();
  const { client } = reconnecting(peer.transport);
  const pending = client.session();
  expect(client.session()).toBe(pending);
  await pending;
  expect(client.session()).toBe(pending);
  // The client learns of the end one microtask later.
  peer.connections[0]?.end();
  const following = client.session();
  expect(following).not.toBe(pending);
  expect(client.session()).toBe(following);
  await vi.advanceTimersByTimeAsync(0);
  expect(client.session()).toBe(following);
  await client.disconnect();
  await expect(following).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
});

test('the options of a class keep its getters and methods in each attempt', async () => {
  let connections = 0;
  const received: string[] = [];
  class Defaults {
    get username(): string {
      return 'gateway';
    }

    get password(): string {
      return `token ${++connections}`;
    }
  }
  class Config extends Defaults {
    readonly clientId = 'class';

    onMessage(message: Readonly<{ topic: string }>): void {
      received.push(message.topic);
    }
  }
  const peer = broker();
  const seen: string[][] = [];
  const client = createReconnectingClient(
    // An application spreads the options again, for example to add a token.
    (options: ReadonlyDeep<ByteClientOptions>) => {
      seen.push(Object.keys(options).toSorted());
      return createTransportClient(peer.transport, { ...options });
    },
    new Config(),
    { random: () => 0, subscriptions: [{ topic: 'a', qos: 1 }] },
  );
  await client.session();
  peer.connections[0]?.deliver({ cmd: 'publish', topic: 'a', payload: Uint8Array.of(1), qos: 0 });
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(received).toEqual(['a']);
  expect(seen).toEqual(
    Array.from({ length: 2 }, () => ['clientId', 'onMessage', 'onSessionEnd', 'password', 'signal', 'username']),
  );
  expect(peer.connections.map(({ packets }) => packets[0])).toMatchObject([
    { cmd: 'connect', username: 'gateway', password: new TextEncoder().encode('token 1') },
    { cmd: 'connect', username: 'gateway', password: new TextEncoder().encode('token 2') },
  ]);
  await client.disconnect();
});

test.each([1, 2])('an option getter that throws in attempt %i stops the client', async (failing) => {
  const locked = new Error('keyring locked');
  let reads = 0;
  const peer = broker();
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    {
      clientId: 'getter',
      get password(): string {
        if (++reads === failing) throw locked;
        return 'token';
      },
    },
    {
      random: () => 0,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  if (failing === 2) {
    await client.session();
    peer.connections[0]?.end();
    await vi.advanceTimersByTimeAsync(0);
  }
  const caught = (error: unknown): unknown => error;
  const waiting = [client.session().catch(caught), ...(failing === 1 ? [client.currentSession().catch(caught)] : [])];
  await vi.advanceTimersByTimeAsync(500);
  waiting.push(client.currentSession().catch(caught));
  for (const outcome of await Promise.all(waiting)) expect(outcome).toBe(locked);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'fatal', error: locked });
  expect(client.status()).toMatchObject({ state: 'stopped', failure: { stage: 'create' } });
  expect(peer.connections).toHaveLength(failing - 1);
});

test('an option getter that disconnects and throws reports the disconnect', async () => {
  const peer = broker();
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    {
      clientId: 'getter',
      get password(): string {
        client.disconnect().catch(() => {});
        throw new Error('signed out');
      },
    },
    {
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'disconnect' }]);
  expect(peer.connections).toHaveLength(0);
});

test('currentSession belongs to one attempt', async () => {
  const peer = broker({ suback: () => undefined });
  const { client } = reconnecting(peer.transport, { subscriptions: [{ topic: 'lamp' }] });
  const first = client.currentSession();
  const settledSession = vi.fn<(session: unknown) => void>();
  client.session().then(settledSession, () => {});
  const session = await first;
  expect(session.connection.sessionPresent).toBe(false);
  await vi.advanceTimersByTimeAsync(0);
  expect(settledSession).not.toHaveBeenCalled();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(client.status().state).toBe('waiting');
  // Between two attempts it is still the session that ended, whose calls reject.
  expect(await client.currentSession()).toBe(session);
  await expect(session.publish('t', 'x')).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(500);
  expect(await client.currentSession()).not.toBe(session);
  await client.disconnect();
});

test('currentSession rejects when its attempt fails, and after a stop before the first attempt', async () => {
  const failing = createReconnectingClient(async () => Promise.reject(new Error('no token')), {}, { random: () => 0 });
  const first = failing.currentSession();
  await expect(first).rejects.toThrow('no token');
  expect(failing.status().state).toBe('waiting');
  await expect(failing.currentSession()).rejects.toThrow('no token');
  const pending = failing.session();
  await failing.disconnect();
  await expect(pending).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });

  const stopped = createReconnectingClient(async () => Promise.reject(new Error('no token')), {});
  const unopened = stopped.currentSession();
  await stopped.disconnect();
  await expect(unopened).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
});

test('doubles the delay up to maxDelayMs and spreads it with jitter', async () => {
  const peer = broker({ connack: (connection) => (connection === 1 ? 0 : 0x88) });
  const { client, events } = reconnecting(peer.transport, {
    initialDelayMs: 100,
    maxDelayMs: 300,
    maxAttempts: 5,
    random: () => 0.5,
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(5000);
  const delays = events.flatMap((event) => (event.kind === 'retrying' ? [event.delayMs] : []));
  // Ceilings of 100, 200, 300 and 300, each spread to three quarters by random() = 0.5.
  expect(delays).toEqual([75, 150, 225, 225]);
  expect(events.at(-1)).toMatchObject({
    kind: 'stopped',
    reason: 'exhausted',
    error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x88 },
  });
  expect(peer.connections).toHaveLength(5);
});

test('reports an in-flight QoS 1 publication as uncertain and never sends it again', async () => {
  const peer = broker({ puback: false, receiveMaximum: 1 });
  const { client, events } = reconnecting(peer.transport);
  const session = await client.session();
  const inFlight = session.publish('sensor/1', 'in flight', { qos: 1 });
  const queued = session.publish('sensor/2', 'queued', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(inFlight).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT', fatal: true });
  await expect(queued).rejects.toMatchObject({ fatal: true });
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  const connected = events.findLast((event) => event.kind === 'connected');
  expect(connected).toMatchObject({
    generation: 2,
    previous: { kind: 'error', uncertain: [{ topic: 'sensor/1', messageId: 1, acknowledged: false }] },
  });
  expect(peer.received(1).commands).toEqual(['connect']);
  await client.disconnect();
});

test('makes the subscriptions on every connection and reports a refused SUBACK without ending the session', async () => {
  const peer = broker({ suback: (topic) => (topic === 'denied/#' ? 0x87 : topic === 'alerts' ? 1 : 0) });
  const { client, events } = reconnecting(peer.transport, {
    subscriptions: [{ topic: 'sensor/+' }, { topic: 'denied/#' }, { topic: 'alerts', qos: 1 }],
  });
  const session = await client.session();
  expect(events[0]).toMatchObject({
    kind: 'connected',
    subscriptions: [
      { topic: 'sensor/+', qos: 0, result: { reasonCode: 0 } },
      { topic: 'denied/#', qos: 0, error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false } },
      { topic: 'alerts', qos: 1, result: { grantedQos: 1 } },
    ],
  });
  await session.ping();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(peer.received(1).topics).toEqual(['sensor/+', 'denied/#', 'alerts']);
  await client.disconnect();
});

test.each([
  ['Not authorized', 0x87, 'refused', 1],
  ['Bad user name or password', 0x86, 'refused', 1],
])('stops after a CONNACK that says %s', async (_name, reasonCode, reason, opens) => {
  const peer = broker({ connack: () => reasonCode });
  const { client, events } = reconnecting(peer.transport);
  await expect(client.session()).rejects.toMatchObject({
    code: 'ERR_MQTT_REFUSED',
    reasonCode,
    message: 'MQTT connection refused with reason code ' + String(reasonCode),
  });
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(opens);
  expect(events).toMatchObject([{ kind: 'stopped', reason }]);
  expect(vi.getTimerCount()).toBe(0);
});

test.each([0x86, 0x87, 0x8c] as const)('retryLogin retries a selected CONNACK refusal %i with fresh credentials', async (code) => {
  const peer = broker({ connack: (attempt) => (attempt === 1 ? code : 0) });
  const events: ReconnectEvent[] = [];
  const retryLogin = [code];
  let calls = 0;
  const client = createReconnectingClient<ByteClientOptions>(
    async (options) => {
      const password = await Promise.resolve(++calls === 1 ? 'old' : 'new');
      return createTransportClient(peer.transport, { ...options, password });
    },
    { clientId: 'rotating', username: 'gateway' },
    {
      retryLogin,
      maxAttempts: 2,
      random: () => 0,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  retryLogin.length = 0;
  const pending = client.session();
  pending.catch(() => {});
  await vi.advanceTimersByTimeAsync(499);
  expect(calls).toBe(1);
  expect(events).toMatchObject([
    { kind: 'retrying', delayMs: 500, attempt: 2, error: { code: 'ERR_MQTT_REFUSED', reasonCode: code } },
  ]);
  await vi.advanceTimersByTimeAsync(1);
  await pending;
  expect(peer.connections.map((connection) => connection.packets[0])).toMatchObject([
    { cmd: 'connect', password: new TextEncoder().encode('old') },
    { cmd: 'connect', password: new TextEncoder().encode('new') },
  ]);
  expect(events[1]).toMatchObject({ kind: 'connected', attempt: 2 });
  await client.disconnect();
});

test('retryLogin keeps the transient defaults and stops at maxAttempts', async () => {
  const peer = broker({ connack: (attempt) => (attempt === 1 ? 0x89 : 0x87) });
  const { client, events } = reconnecting(peer.transport, { retryLogin: [0x87, 0x87], maxAttempts: 3 });
  const pending = client.session().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(1500);
  expect(events).toMatchObject([
    { kind: 'retrying', delayMs: 500, attempt: 2 },
    { kind: 'retrying', delayMs: 1000, attempt: 3 },
    { kind: 'stopped', reason: 'exhausted' },
  ]);
  expect(await pending).toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 });
  expect(peer.connections).toHaveLength(3);
});

test('retryLogin preserves the subscriptions of a resumed session across a refused login', async () => {
  const peer = broker({
    connack: (attempt) => (attempt === 2 ? 0x86 : 0),
    sessionPresent: (attempt) => attempt === 3,
  });
  const { client, events } = reconnecting(
    peer.transport,
    { resume: true, retryLogin: [0x86], subscriptions: [{ topic: 'a', qos: 1 }] },
    { sessionExpiryInterval: 300 },
  );
  await client.session();
  expect(peer.received(0).topics).toEqual(['a']);
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(1500);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', attempt: 3, resumed: true, subscriptions: [] });
  expect(peer.received(2).commands).toEqual(['connect']);
  expect(peer.connections[2]?.packets[0]).toMatchObject({ cleanStart: false });
  await client.disconnect();
});

test('retryLogin leaves other refusals and a broker DISCONNECT with the selected code alone', async () => {
  const denied = broker({ connack: () => 0x86 });
  const first = reconnecting(denied.transport, { retryLogin: [0x87], maxAttempts: 1 });
  await expect(first.client.session()).rejects.toMatchObject({ reasonCode: 0x86 });
  expect(first.events).toMatchObject([{ kind: 'stopped', reason: 'refused' }]);
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, { retryLogin: [0x87] });
  await client.session();
  peer.connections[0]?.deliver({ cmd: 'disconnect', reasonCode: 0x87 });
  await vi.advanceTimersByTimeAsync(0);
  expect(events[1]).toMatchObject({
    kind: 'stopped',
    reason: 'fatal',
    error: { code: 'ERR_MQTT_BROKER_DISCONNECT', reasonCode: 0x87 },
  });
});

test.each([null, false, 0x86, '0x87', [0], [0x8b], [0x81], [0x86, 0x100], ['134'], [Number.NaN]].map((value) => ({ value })))(
  'retryLogin rejects invalid input $value before opening',
  ({ value }) => {
    const peer = broker();
    expect(() => {
      Reflect.apply(reconnecting, undefined, [peer.transport, { retryLogin: value }]);
    }).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
    expect(peer.connections).toHaveLength(0);
  },
);

test('retries after a CONNACK that says Server unavailable', async () => {
  const peer = broker({ connack: (connection) => (connection === 1 ? 0x88 : 0) });
  const { client, events } = reconnecting(peer.transport);
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(events).toMatchObject([
    { kind: 'retrying', attempt: 2, error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x88 } },
    { kind: 'connected', generation: 1, attempt: 2 },
  ]);
  expect(events[1]).not.toHaveProperty('previous');
  await client.disconnect();
});

test('disconnect() while connected sends DISCONNECT and leaves no timer', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport);
  await client.session();
  await client.disconnect();
  expect(peer.connections[0]?.packets.at(-1)?.cmd).toBe('disconnect');
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
  expect(events.at(-1)).toEqual({ kind: 'stopped', reason: 'disconnect' });
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(vi.getTimerCount()).toBe(0);
});

test('disconnect() while waiting clears the retry timer', async () => {
  const peer = broker();
  const { client } = reconnecting(peer.transport);
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const waiting = client.session();
  await client.disconnect();
  await expect(waiting).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
  expect(vi.getTimerCount()).toBe(0);
});

test('disconnect() while connecting abandons the attempt', async () => {
  const peer = broker({ connack: () => undefined });
  const { client } = reconnecting(peer.transport);
  await vi.advanceTimersByTimeAsync(0);
  const pending = client.session();
  await client.disconnect();
  await expect(pending).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
  expect(vi.getTimerCount()).toBe(0);
});

test('a disconnect() on the session itself stops reconnecting', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport);
  const session = await client.session();
  await session.disconnect();
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
  expect(events.at(-1)).toEqual({ kind: 'stopped', reason: 'disconnect' });
});

test('an aborted signal stops reconnecting and rejects with its reason', async () => {
  const peer = broker();
  const controller = new AbortController();
  const { client, events } = reconnecting(peer.transport, {}, { signal: controller.signal });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const reason = new Error('page hidden');
  controller.abort(reason);
  await expect(client.session()).rejects.toBe(reason);
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
  expect(events.at(-1)).toEqual({ kind: 'stopped', reason: 'aborted', error: reason });
  expect(vi.getTimerCount()).toBe(0);
});

test('a timeout during subscription restoration keeps the backoff and consumes an attempt', async () => {
  const peer = broker({ suback: () => undefined });
  const { client, events } = reconnecting(
    peer.transport,
    { subscriptions: [{ topic: 'a' }], initialDelayMs: 10, maxDelayMs: 20, maxAttempts: 3 },
    { timeoutMs: 30 },
  );
  const pending = client.session().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(120);
  expect(events).toMatchObject([
    { kind: 'retrying', attempt: 2, delayMs: 5 },
    { kind: 'retrying', attempt: 3, delayMs: 10 },
    { kind: 'stopped', reason: 'exhausted' },
  ]);
  expect(await pending).toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  expect(peer.connections).toHaveLength(3);
});

test('the stable interval starts at connected even after a slow SUBACK', async () => {
  const peer = broker({ suback: () => undefined });
  const { client, events } = reconnecting(
    peer.transport,
    { subscriptions: [{ topic: 'a' }], stableAfterMs: 20, maxAttempts: 1 },
    { timeoutMs: 100 },
  );
  await client.currentSession();
  await vi.advanceTimersByTimeAsync(30);
  peer.connections[0]?.deliver({ cmd: 'suback', messageId: 1, granted: [0] });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(events).toMatchObject([{ kind: 'connected' }, { kind: 'stopped', reason: 'exhausted' }]);
});

test('a session that stays up for stableAfterMs resets the attempt count', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, { initialDelayMs: 100, maxDelayMs: 1000, stableAfterMs: 5000 });
  await client.session();
  // A session that ends at once keeps counting, so the second delay doubles.
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(50);
  await client.session();
  peer.connections[1]?.end();
  await vi.advanceTimersByTimeAsync(100);
  await client.session();
  await vi.advanceTimersByTimeAsync(5000);
  peer.connections[2]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const retries = events.flatMap((event) => (event.kind === 'retrying' ? [[event.attempt, event.delayMs]] : []));
  expect(retries).toEqual([
    [2, 50],
    [3, 100],
    [1, 50],
  ]);
  await client.disconnect();
});

test('a ten-minute timer jump starts one attempt and leaves at most one timer', async () => {
  const peer = broker({ connack: (connection) => (connection === 2 ? undefined : 0) });
  // The longest timeout the factory accepts and no Keep Alive, so the open attempt waits for its CONNACK through both jumps.
  const { client } = reconnecting(peer.transport, {}, { connectTimeoutMs: 2_147_483_647, keepAlive: 0 });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(vi.getTimerCount()).toBe(1);
  // The jump while waiting fires the retry timer once, and the attempt it opens waits for a CONNACK.
  await vi.advanceTimersByTimeAsync(10 * 60_000);
  expect(peer.connections).toHaveLength(2);
  expect(vi.getTimerCount()).toBeLessThanOrEqual(1);
  // The jump while the attempt is open starts no other attempt.
  await vi.advanceTimersByTimeAsync(10 * 60_000);
  expect(peer.connections).toHaveLength(2);
  expect(vi.getTimerCount()).toBeLessThanOrEqual(1);
  await client.disconnect();
  await vi.advanceTimersByTimeAsync(0);
  expect(vi.getTimerCount()).toBe(0);
});

test('rejects invalid reconnect options at once', () => {
  const { transport } = broker();
  expect(() => reconnecting(transport, { initialDelayMs: -1 })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'initialDelayMs must be a finite number of 0 or more'),
  );
  expect(() => reconnecting(transport, { maxDelayMs: Number.NaN })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'maxDelayMs must be a finite number of 0 or more'),
  );
  expect(() => reconnecting(transport, { stableAfterMs: Number.POSITIVE_INFINITY })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'stableAfterMs must be a finite number of 0 or more'),
  );
  expect(() => reconnecting(transport, { maxAttempts: -1 })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'maxAttempts must be a number of 0 or more'),
  );
  expect(() => reconnecting(transport, { maxAttempts: Number.NaN })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'maxAttempts must be a number of 0 or more'),
  );
  expect(() => reconnecting(transport, { createTimeoutMs: 0 })).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT timeout must be a positive integer and fit in a timer'),
  );
});

test('passes the error from a failed connection to the retrying event', async () => {
  const { transport } = broker({ refuse: true });
  const { client, events } = reconnecting(transport, { maxAttempts: 2 });
  await vi.advanceTimersByTimeAsync(5000);
  expect(events).toMatchObject([
    { kind: 'retrying', attempt: 2, error: { message: 'connect ECONNREFUSED' } },
    { kind: 'stopped', reason: 'exhausted' },
  ]);
  await expect(client.session()).rejects.toMatchObject({ message: 'connect ECONNREFUSED' });
});

test('by default the first session can connect after more than ten failures and so can its replacement', async () => {
  const peer = broker({ refuse: (attempt) => attempt !== 12 && attempt !== 24 });
  const { client, events } = reconnecting(peer.transport);
  const first = client.session();
  await vi.advanceTimersByTimeAsync(120_000);
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 1, attempt: 12 });
  await first;
  peer.connections[11]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const second = client.session();
  await vi.advanceTimersByTimeAsync(180_000);
  expect(events.at(-2)).toMatchObject({ kind: 'retrying', attempt: 24, delayMs: 15_000 });
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2, attempt: 24 });
  expect(await second).not.toBe(await first);
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('a zero initial delay stays zero after the exponential factor overflows', async () => {
  const peer = broker({ refuse: true });
  const { client, events } = reconnecting(peer.transport, { initialDelayMs: 0 });
  await vi.advanceTimersByTimeAsync(1100);
  expect(events.length).toBeGreaterThan(1025);
  expect(events.at(-1)).toMatchObject({ kind: 'retrying', delayMs: 0 });
  await client.disconnect();
});

test('maxAttempts Infinity retries forever', async () => {
  const peer = broker({ refuse: true });
  const { client, events } = reconnecting(peer.transport, {
    initialDelayMs: 10,
    maxDelayMs: 10,
    maxAttempts: Number.POSITIVE_INFINITY,
  });
  await vi.advanceTimersByTimeAsync(1000);
  expect(peer.connections.length).toBeGreaterThan(100);
  expect(events.every((event) => event.kind === 'retrying')).toBe(true);
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('keeps the uncertain publications of the last session through a failed attempt', async () => {
  const peer = broker({ puback: false, connack: (connection) => (connection === 2 ? 0x88 : 0) });
  const { client, events } = reconnecting(peer.transport);
  const session = await client.session();
  const lost = session.publish('sensor/1', 'lost', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  // With random() = 0, the second attempt opens after 500 ms and the third 1,000 ms after the refusal.
  await vi.advanceTimersByTimeAsync(1500);
  await client.session();
  expect(events).toMatchObject([
    { kind: 'connected', generation: 1, attempt: 1 },
    { kind: 'retrying', attempt: 2, error: { code: 'ERR_MQTT_TRANSPORT' } },
    { kind: 'retrying', attempt: 3, error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x88 } },
    {
      kind: 'connected',
      generation: 2,
      attempt: 3,
      previous: {
        kind: 'error',
        error: { code: 'ERR_MQTT_TRANSPORT' },
        uncertain: [{ topic: 'sensor/1', messageId: 1, acknowledged: false }],
      },
    },
  ]);
  await client.disconnect();
});

test.each([
  ['accepted', 0, true],
  ['refused', 0x87, false],
])('reports a PUBACK that %s the publication before its write settled', async (_name, pubackCode, acknowledged) => {
  const peer = broker({ pubackCode, holdPublishWrite: true });
  const { client, events } = reconnecting(peer.transport);
  const session = await client.session();
  const publication = session.publish('sensor/1', 'held', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(publication).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(events.at(-1)).toMatchObject({
    kind: 'connected',
    previous: { uncertain: [{ topic: 'sensor/1', messageId: 1, acknowledged }] },
  });
  await client.disconnect();
});

test('a PUBACK on the connection of an ended session does not reach the next session', async () => {
  const peer = broker({ puback: false });
  const { client } = reconnecting(peer.transport);
  const first = await client.session();
  const lost = first.publish('sensor/1', 'lost', { qos: 1 });
  await vi.advanceTimersByTimeAsync(0);
  peer.connections[0]?.end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(500);
  const second = await client.session();
  const pending = second.publish('sensor/2', 'pending', { qos: 1 });
  const settled = vi.fn<(outcome: unknown) => void>();
  pending.then(settled, settled);
  await vi.advanceTimersByTimeAsync(0);
  // Each session numbers its packets from 1, so the stale PUBACK carries the identifier of the new publication.
  expect(peer.connections[1]?.packets.at(-1)).toMatchObject({ cmd: 'publish', topic: 'sensor/2', messageId: 1 });
  peer.connections[0]?.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await vi.advanceTimersByTimeAsync(0);
  expect(settled).not.toHaveBeenCalled();
  peer.connections[1]?.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await expect(pending).resolves.toEqual({ reasonCode: 0 });
  await client.disconnect();
});

test('disconnect() from the retrying callback leaves no timer', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, {
    async onReconnect(event) {
      if (event.kind === 'retrying') await client.disconnect();
    },
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(events.map((event) => event.kind)).toEqual(['connected', 'retrying', 'stopped']);
  expect(vi.getTimerCount()).toBe(0);
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(1);
});

test('an abort reason that is not an Error stops the client with an AbortError', async () => {
  const peer = broker();
  const controller = new AbortController();
  const { client, events } = reconnecting(peer.transport, {}, { signal: controller.signal });
  await client.session();
  controller.abort('page hidden');
  const expected = { name: 'AbortError', code: 'ERR_MQTT_ABORTED', cause: 'page hidden' };
  await expect(client.session()).rejects.toMatchObject(expected);
  await expect(client.session()).rejects.toBeInstanceOf(MqttError);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'aborted', error: expected });
});

test('a value that create throws stops the client with ERR_MQTT_TRANSPORT', async () => {
  const events: ReconnectEvent[] = [];
  const thrown: unknown = 'no factory';
  const client = createReconnectingClient(
    () => {
      throw thrown;
    },
    {},
    {
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  const expected = { name: 'MqttError', code: 'ERR_MQTT_TRANSPORT', fatal: true, cause: 'no factory' };
  await expect(client.session()).rejects.toMatchObject(expected);
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal', error: expected }]);
});

test('an invalid factory option stops the client before it opens a connection', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, {}, { timeoutMs: 0 });
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(0);
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal' }]);
  expect(vi.getTimerCount()).toBe(0);
});

test('retries after a broker packet over maxPacketBytes', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, {}, { maxPacketBytes: 64 });
  await client.session();
  peer.connections[0]?.deliver({ cmd: 'publish', topic: 'large', payload: new Uint8Array(100), qos: 0, retain: false });
  await vi.advanceTimersByTimeAsync(0);
  const retrying = events[1];
  expect(retrying).toMatchObject({
    kind: 'retrying',
    attempt: 2,
    error: { code: 'ERR_MQTT_RECEIVE_LIMIT', fatal: true, reasonCode: 0x95 },
  });
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(events.at(-1)).toMatchObject({ kind: 'connected', generation: 2 });
  await client.disconnect();
});

test.each<readonly [name: string, value: unknown, message: string]>([
  ['random', 1, 'random must be a function'],
  ['onReconnect', {}, 'onReconnect must be a function'],
  ['resume', 'true', 'resume must be a boolean'],
  ['maxAttempts', '2', 'maxAttempts must be a number of 0 or more'],
  ['initialDelayMs', '5', 'initialDelayMs must be a finite number of 0 or more'],
  ['random', null, 'random must be a function'],
  ['maxAttempts', null, 'maxAttempts must be a number of 0 or more'],
  ['subscriptions', 'a', 'subscriptions must be an array'],
  ['subscriptions', [null], 'An MQTT subscription must be an object'],
  ['subscriptions', Array(1), 'An MQTT subscription must be an object'],
])('rejects the reconnect option %s: %j', (name, value, message) => {
  const peer = broker();
  expect(() =>
    createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      { clientId: 'invalid' },
      { [name]: value },
    ),
  ).toThrow(new MqttError('ERR_MQTT_INVALID_ARGUMENT', message));
  expect(peer.connections).toHaveLength(0);
});

test('reads each subscription once', async () => {
  const peer = broker();
  const subscriptions: ReadonlyDeep<SubscriptionIntent>[] = [];
  let reads = 0;
  Object.defineProperty(subscriptions, 0, {
    enumerable: true,
    get() {
      reads++;
      return { topic: 'a' };
    },
  });
  const { client } = reconnecting(peer.transport, { subscriptions });
  await client.session();
  expect(reads).toBe(1);
  expect(peer.received(0).topics).toEqual(['a']);
  await client.disconnect();
});

test('rejects a signal that is not an AbortSignal at once', () => {
  const peer = broker();
  const invalid: Record<string, unknown> = { signal: {} };
  expect(() => reconnecting(peer.transport, {}, invalid)).toThrow(
    new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT connection signal must be an AbortSignal'),
  );
  expect(peer.connections).toHaveLength(0);
});

test('stops for a username that no attempt can send', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, {}, { username: 'nul\u0000' });
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal' }]);
  expect(peer.connections).toHaveLength(0);
});

test('retries after the write budget refused a control packet', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, {}, { maxBufferedBytes: 64, reservedControlBytes: 0 });
  const session = await client.session();
  const refused = { code: 'ERR_MQTT_TRANSPORT', fatal: true, message: 'Scripted broker write budget exceeded' };
  await expect(session.subscribe('a'.repeat(64))).rejects.toMatchObject(refused);
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(events).toMatchObject([{ kind: 'connected' }, { kind: 'retrying', error: refused }, { kind: 'connected', generation: 2 }]);
  await client.disconnect();
});

const publication = { cmd: 'publish', topic: 'a', payload: new Uint8Array(), retain: false } as const;

test('retries after a handler rethrew a nonfatal capacity error and keeps the cause', async () => {
  const peer = broker();
  const rethrown = new MqttError('ERR_MQTT_CAPACITY', 'full');
  const { client, events } = reconnecting(
    peer.transport,
    {},
    {
      onMessage() {
        throw rethrown;
      },
    },
  );
  await client.session();
  peer.connections[0]?.deliver({ ...publication, qos: 1, messageId: 1 });
  await vi.advanceTimersByTimeAsync(500);
  expect(events).toMatchObject([
    { kind: 'connected' },
    { kind: 'retrying', error: { code: 'ERR_MQTT_CAPACITY', fatal: true, cause: rethrown } },
    { kind: 'connected', attempt: 2 },
  ]);
  await client.disconnect();
});

test.each([0, 1, 2] as const)('a QoS %i subscription handler throwing a RangeError retries until exhausted', async (qos) => {
  const peer = broker();
  const error = new RangeError('Invalid time value');
  Object.freeze(error);
  const { client, events } = reconnecting(
    peer.transport,
    {
      subscriptions: [
        {
          topic: 'a',
          qos,
          onMessage() {
            throw error;
          },
        },
      ],
      maxAttempts: 2,
    },
    { delivery: parallel(2) },
  );
  for (const index of [0, 1]) {
    await client.session();
    peer.connections[index]?.deliver(qos === 0 ? { ...publication, qos } : { ...publication, qos, messageId: 1 });
    await vi.advanceTimersByTimeAsync(500);
  }
  expect(events).toMatchObject([
    { kind: 'connected' },
    { kind: 'retrying', error, delayMs: 500 },
    { kind: 'connected', previous: { kind: 'error', error } },
    { kind: 'stopped', reason: 'exhausted', error },
  ]);
});

test('a handler failure beside CONNACK cannot pass for a refused login', async () => {
  const error = new MqttError('ERR_MQTT_REFUSED', 'login elsewhere', { reasonCode: 0x87 });
  const peer = broker({ afterConnack: (attempt) => (attempt === 1 ? [{ ...publication, qos: 0 }] : []) });
  const observer = vi.fn<(event: SessionEnd) => void>();
  const { client, events } = reconnecting(
    peer.transport,
    {},
    {
      onMessage() {
        throw error;
      },
      onSessionEnd: observer,
    },
  );
  await vi.advanceTimersByTimeAsync(500);
  expect(events).toMatchObject([{ kind: 'retrying', attempt: 2 }, { kind: 'connected' }]);
  const first = events[0];
  expect(first?.kind === 'retrying' && first.error).toBe(error);
  const end = observer.mock.calls[0]?.[0];
  expect(end?.kind === 'error' && end.error).toBe(error);
  await client.disconnect();
});

test.each(['batch', 'respond'] as const)('a rejected %s handler retries for ERR_MQTT_NO_RESPONSE', async (kind) => {
  const peer = broker();
  const error = new MqttError('ERR_MQTT_NO_RESPONSE', 'deadline', { fatal: false });
  const reject = async (): Promise<never> => Promise.reject(error);
  const { client, events } = reconnecting(
    peer.transport,
    {},
    {
      delivery: parallel(2),
      onMessage:
        kind === 'batch' ? batch({ maxItems: 1 }, reject) : respond(() => client, reject, { allow: () => true, onReplyError() {} }),
    },
  );
  await client.session();
  peer.connections[0]?.deliver({ ...publication, qos: 1, messageId: 1, responseTopic: 'reply' });
  await vi.advanceTimersByTimeAsync(0);
  expect(events[1]).toMatchObject({ kind: 'retrying', error: { code: 'ERR_MQTT_NO_RESPONSE', cause: error } });
  await client.disconnect();
});

test('a handler rethrowing the fatal error of its own session cannot turn a protocol failure into a retry', async () => {
  const peer = broker({ puback: false });
  const { client, events } = reconnecting(
    peer.transport,
    {},
    {
      async onMessage() {
        await (await client.currentSession()).publish('forward', 'value', { qos: 1 });
      },
    },
  );
  await client.session();
  const connection = peer.connections[0];
  connection?.deliver({ ...publication, qos: 1, messageId: 1 });
  await vi.advanceTimersByTimeAsync(0);
  expect(connection?.packets.at(-1)?.cmd).toBe('publish');
  connection?.deliver({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
  await vi.advanceTimersByTimeAsync(0);
  expect(events[1]).toMatchObject({ kind: 'stopped', reason: 'fatal', error: { code: 'ERR_MQTT_PROTOCOL' } });
});

test.each([0, 1] as const)('retries after a QoS %i handler threw a value that is not an Error', async (qos) => {
  const peer = broker();
  const fail = () => {
    // An abort reason can be any value, and the signal throws it as it is.
    AbortSignal.abort('store failed').throwIfAborted();
  };
  const { client, events } = reconnecting(peer.transport, {}, { onMessage: fail });
  await client.session();
  peer.connections[0]?.deliver(qos === 0 ? { ...publication, qos } : { ...publication, qos, messageId: 1 });
  await vi.advanceTimersByTimeAsync(0);
  expect(events[1]).toMatchObject({ kind: 'retrying', error: { name: 'Error', cause: 'store failed' } });
  await client.disconnect();
});

test.each([
  ['a topic that is not a string', (): Record<string, unknown> => ({ topic: 5 }), 'Invalid MQTT subscription topic filter'],
  [
    'a shared filter without a filter after the group',
    (): Record<string, unknown> => ({ topic: '$share/g' }),
    'Invalid MQTT subscription topic filter',
  ],
  ['an invalid topic filter', (): Record<string, unknown> => ({ topic: 'a/#/b' }), 'Invalid MQTT subscription topic filter'],
  ['an unsupported QoS', (): Record<string, unknown> => ({ topic: 'a', qos: 3 }), 'Invalid MQTT subscription QoS'],
])('rejects a subscription with %s before any attempt', (_name, make, message) => {
  const peer = broker();
  // The test passes a value the types exclude, as a JavaScript caller could.
  const subscriptions: unknown = [make()];
  expect(() => {
    Reflect.apply(reconnecting, undefined, [peer.transport, { subscriptions }]);
  }).toThrow(new MqttError('ERR_MQTT_INVALID_ARGUMENT', message));
  expect(peer.connections).toHaveLength(0);
});

test('disconnect() after an abort while connected resolves', async () => {
  const peer = broker();
  const controller = new AbortController();
  const { client } = reconnecting(peer.transport, {}, { signal: controller.signal });
  await client.session();
  controller.abort('page hidden');
  await vi.advanceTimersByTimeAsync(0);
  await expect(client.disconnect()).resolves.toBeUndefined();
});

test('reports a stop before any attempt after createReconnectingClient returns', async () => {
  const peer = broker();
  const events: string[] = [];
  let client: ReturnType<typeof createReconnectingClient> | undefined;
  client = createReconnectingClient(
    (options: ReadonlyDeep<{ clientId: string; signal: AbortSignal }>) => createTransportClient(peer.transport, options),
    { clientId: 'early', signal: AbortSignal.abort(new Error('gone')) },
    {
      onReconnect(event) {
        events.push(`${event.kind} ${String(client !== undefined)}`);
      },
    },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(events).toEqual(['stopped true']);
});

test('retryNow() while waiting clears the retry timer and starts one attempt at once', async () => {
  const peer = broker();
  const { client, events } = reconnecting(peer.transport, { initialDelayMs: 60_000, maxDelayMs: 60_000 });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(events[1]).toMatchObject({ kind: 'retrying', attempt: 2, delayMs: 30_000 });
  expect(vi.getTimerCount()).toBe(1);
  expect(client.retryNow()).toBe(true);
  expect(client.retryNow()).toBe(false);
  expect(peer.connections).toHaveLength(2);
  await client.session();
  expect(events[2]).toMatchObject({ kind: 'connected', generation: 2, attempt: 2 });
  expect(vi.getTimerCount()).toBe(sessionTimers);
  await vi.advanceTimersByTimeAsync(10 * 60_000);
  expect(peer.connections).toHaveLength(2);
  expect(events).toHaveLength(3);
  await client.disconnect();
});

test('retryNow() does nothing while an attempt opens, while connected and after a stop', async () => {
  const peer = broker({ connack: (connection) => (connection === 1 ? undefined : 0) });
  const { client, events } = reconnecting(peer.transport);
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.connections).toHaveLength(1);
  expect(client.retryNow()).toBe(false);
  expect(peer.connections).toHaveLength(1);
  // The first attempt ends at the default connectTimeoutMs.
  await vi.advanceTimersByTimeAsync(30_000 + 500);
  await client.session();
  expect(peer.connections).toHaveLength(2);
  expect(client.retryNow()).toBe(false);
  expect(peer.connections).toHaveLength(2);
  await client.disconnect();
  expect(client.retryNow()).toBe(false);
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(2);
  expect(events.map((event) => event.kind)).toEqual(['retrying', 'connected', 'stopped']);
  expect(vi.getTimerCount()).toBe(0);
});

test('retryNow() counts its attempt toward maxAttempts', async () => {
  const peer = broker({ refuse: true });
  const { client, events } = reconnecting(peer.transport, { maxAttempts: 3, initialDelayMs: 60_000, maxDelayMs: 60_000 });
  await vi.advanceTimersByTimeAsync(0);
  for (let calls = 0; calls < 5; calls++) {
    client.retryNow();
    await vi.advanceTimersByTimeAsync(0);
  }
  expect(peer.connections).toHaveLength(3);
  expect(events.map((event) => event.kind)).toEqual(['retrying', 'retrying', 'stopped']);
  expect(events.at(-1)).toMatchObject({ reason: 'exhausted' });
  expect(vi.getTimerCount()).toBe(0);
});

test('retryNow() from the retrying callback starts the attempt without a timer', async () => {
  const peer = broker({ connack: (connection) => (connection === 2 ? 0x88 : 0) });
  const { client, events } = reconnecting(peer.transport, {
    onReconnect(event) {
      if (event.kind === 'retrying') client.retryNow();
    },
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  await client.session();
  expect(peer.connections).toHaveLength(3);
  expect(events.map((event) => event.kind)).toEqual(['connected', 'retrying', 'retrying', 'connected']);
  expect(vi.getTimerCount()).toBe(sessionTimers);
  await client.disconnect();
});

test('a retryNow() call from random starts no second attempt', async () => {
  const peer = broker();
  const answers: boolean[] = [];
  const { client } = reconnecting(peer.transport, {
    random() {
      answers.push(client.retryNow());
      return 0;
    },
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(answers).toEqual([false]);
  expect(peer.connections).toHaveLength(2);
  await client.disconnect();
});

test('a random that throws stops the client with its error', async () => {
  const peer = broker();
  const failure = new Error('No entropy');
  const { client, events } = reconnecting(peer.transport, {
    random() {
      throw failure;
    },
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(events.at(-1)).toEqual({ kind: 'stopped', reason: 'fatal', error: failure });
  await expect(client.session()).rejects.toBe(failure);
});

test('session() inside random returns the promise of the next session', async () => {
  const peer = broker();
  const seen: unknown[] = [];
  const { client } = reconnecting(peer.transport, {
    random() {
      seen.push(client.session());
      return 0;
    },
  });
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(0);
  const next = client.session();
  await vi.advanceTimersByTimeAsync(500);
  await next;
  expect(seen).toHaveLength(1);
  expect(seen[0]).toBe(next);
  await client.disconnect();
});

test.each(['connected', 'waiting', 'inside random'] as const)(
  'an abort that another listener hides stops the client while %s',
  async (when) => {
    const peer = broker();
    const controller = new AbortController();
    controller.signal.addEventListener('abort', (event: Readonly<Pick<Event, 'stopImmediatePropagation'>>) => {
      event.stopImmediatePropagation();
    });
    const random = (): number => {
      if (when === 'inside random') controller.abort();
      return 0;
    };
    const { client, events } = reconnecting(peer.transport, { random }, { signal: controller.signal });
    await client.session();
    if (when !== 'connected') peer.connections[0]?.end();
    await vi.advanceTimersByTimeAsync(0);
    controller.abort();
    await vi.advanceTimersByTimeAsync(0);
    expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'aborted' });
    await vi.advanceTimersByTimeAsync(500);
    expect(peer.connections).toHaveLength(1);
    await expect(client.session()).rejects.toBe(controller.signal.reason);
  },
);

/** A reconnecting client whose factory waits for `credentials` on each attempt. */
function preparing(
  transport: Readonly<ByteTransport>,
  credentials: (signal: AbortSignal) => Promise<string>,
  reconnect: Readonly<ReconnectOptions> = {},
  factory: ReadonlyDeep<FactoryOptions> = {},
) {
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    async (options) => createTransportClient(transport, { ...options, password: await credentials(options.signal) }),
    { clientId: 'reconnect', onMessage() {}, ...factory },
    {
      random: () => 0,
      ...reconnect,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  return { client, events };
}

test('an asynchronous create supplies a new password for each attempt', async () => {
  const peer = broker();
  let count = 0;
  const { client } = preparing(peer.transport, async () => Promise.resolve(`token ${String(++count)}`));
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  const passwords = peer.connections.map(({ packets: [connect] }) =>
    connect?.cmd === 'connect' ? new TextDecoder().decode(connect.password) : undefined,
  );
  expect(passwords).toEqual(['token 1', 'token 2']);
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test.each([
  ['a RangeError', new RangeError('no token')],
  ['a fatal MqttError', new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'no token')],
])('retries after create rejected with %s and counts the attempt', async (_name, error) => {
  const peer = broker();
  const { client, events } = preparing(peer.transport, async () => Promise.reject(error), { maxAttempts: 2 });
  const session = client.session().catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(500);
  await expect(session).resolves.toBe(error);
  expect(events).toEqual([
    { kind: 'retrying', attempt: 2, delayMs: 500, error },
    { kind: 'stopped', reason: 'exhausted', error },
  ]);
  expect(peer.connections).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
});

test('a rejected create sends no CONNECT, so the client still knows its subscriptions', async () => {
  const peer = broker({ sessionPresent: (connection) => connection > 1 });
  let count = 0;
  const { client, events } = preparing(
    peer.transport,
    async () => (++count === 2 ? Promise.reject(new Error('no token')) : Promise.resolve('token')),
    { resume: true, subscriptions: [{ topic: 'sensor/+' }] },
    { sessionExpiryInterval: 60 },
  );
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(5000);
  await client.session();
  expect(events.map(({ kind }) => kind)).toEqual(['connected', 'retrying', 'retrying', 'connected']);
  expect(events.at(-1)).toMatchObject({ resumed: true, subscriptions: [] });
  expect(peer.received(1).commands).toEqual(['connect']);
  await client.disconnect();
});

test('aborts and retries when the promise of create outlives createTimeoutMs', async () => {
  const peer = broker();
  const first = Promise.withResolvers<string>();
  const signals: AbortSignal[] = [];
  const { client, events } = preparing(
    peer.transport,
    async (signal) => {
      signals.push(signal);
      return signals.length === 1 ? first.promise : Promise.resolve('token');
    },
    { createTimeoutMs: 2000 },
  );
  await vi.advanceTimersByTimeAsync(1999);
  expect(signals[0]?.aborted).toBe(false);
  await vi.advanceTimersByTimeAsync(1);
  expect(signals[0]?.reason).toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  expect(events).toMatchObject([{ kind: 'retrying', attempt: 2, error: { code: 'ERR_MQTT_TIMEOUT' } }]);
  // This result comes too late, so its factory never connects.
  first.resolve('late');
  await vi.advanceTimersByTimeAsync(500);
  await client.session();
  expect(peer.connections).toHaveLength(1);
  await client.disconnect();
});

test('a create that rejects because its signal aborted reports the timeout', async () => {
  const { client, events } = preparing(
    broker().transport,
    async (signal) => {
      const canceled = Promise.withResolvers<string>();
      signal.addEventListener('abort', () => {
        canceled.reject(new Error('request canceled'));
      });
      return canceled.promise;
    },
    { createTimeoutMs: 10 },
  );
  await vi.advanceTimersByTimeAsync(10);
  expect(events).toMatchObject([{ kind: 'retrying', error: { code: 'ERR_MQTT_TIMEOUT' } }]);
  await client.disconnect();
});

test('an asynchronous create can stop the client before it returns', async () => {
  const peer = broker();
  const controller = new AbortController();
  const reason = new Error('signed out');
  const { client, events } = preparing(
    peer.transport,
    async () => {
      controller.abort(reason);
      return new Promise<string>(() => {});
    },
    {},
    { signal: controller.signal },
  );
  await expect(client.session()).rejects.toBe(reason);
  await vi.advanceTimersByTimeAsync(0);
  expect(vi.getTimerCount()).toBe(0);
  expect(peer.connections).toHaveLength(0);
  expect(events).toEqual([{ kind: 'stopped', reason: 'aborted', error: reason }]);
});

test('a factory that arrives when its signal aborts opens no connection', async () => {
  const peer = broker({ sessionPresent: (connection) => connection > 1 });
  let count = 0;
  const { client, events } = preparing(
    peer.transport,
    async (signal) => {
      if (++count !== 2) return 'token';
      const late = Promise.withResolvers<string>();
      signal.addEventListener('abort', () => {
        late.resolve('late');
      });
      return late.promise;
    },
    { resume: true, createTimeoutMs: 10, subscriptions: [{ topic: 'sensor/+' }] },
    { sessionExpiryInterval: 60 },
  );
  await client.session();
  peer.connections[0]?.end();
  await vi.advanceTimersByTimeAsync(5000);
  await client.session();
  expect(events.map(({ kind }) => kind)).toEqual(['connected', 'retrying', 'retrying', 'connected']);
  expect(peer.connections).toHaveLength(2);
  expect(peer.received(1).commands).toEqual(['connect']);
  await client.disconnect();
});

test('an abort listener that fulfills with a factory in the same turn opens no connection', async () => {
  const peer = broker();
  let opened = 0;
  const client = createReconnectingClient(
    (options): ClientFactory | Promise<ClientFactory> => {
      // An async function would settle its promise some microtasks later, after the abort of the client.
      const late = Promise.withResolvers<ClientFactory>();
      options.signal.addEventListener('abort', () => {
        late.resolve({
          async connect() {
            opened++;
            return createTransportClient(peer.transport, options).connect();
          },
        });
      });
      return late.promise;
    },
    { clientId: 'reconnect' },
    { createTimeoutMs: 10, maxAttempts: 1 },
  );
  const session = client.session().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(10);
  await expect(session).resolves.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  expect(opened).toBe(0);
});

test.each([
  ['the timeout', 'ERR_MQTT_TIMEOUT'],
  ['disconnect', 'ERR_MQTT_CLOSING'],
])('a listener that stops the abort event does not keep the client from %s', async (how, code) => {
  const { client, events } = preparing(
    broker().transport,
    async (signal) => {
      signal.addEventListener('abort', (event) => {
        event.stopImmediatePropagation();
      });
      return new Promise<string>(() => {});
    },
    { createTimeoutMs: 1000, maxAttempts: 1 },
  );
  const session = client.session().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(0);
  if (how === 'disconnect') await client.disconnect();
  else await vi.advanceTimersByTimeAsync(1000);
  await expect(session).resolves.toMatchObject({ code });
  await vi.advanceTimersByTimeAsync(0);
  expect(events.map(({ kind }) => kind)).toEqual(['stopped']);
  expect(vi.getTimerCount()).toBe(0);
});

test('a synchronous create connects in the same turn', async () => {
  const { transport } = broker();
  const order: string[] = [];
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => {
      const factory = createTransportClient(transport, options);
      queueMicrotask(() => {
        order.push('microtask');
      });
      return {
        then: undefined,
        async connect() {
          order.push('connect');
          return factory.connect();
        },
      };
    },
    { clientId: 'reconnect' },
  );
  await client.session();
  expect(order).toEqual(['connect', 'microtask']);
  await client.disconnect();
});

test('waits for a promise of another realm', async () => {
  const { transport } = broker();
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options) => {
      const created = Promise.resolve(createTransportClient(transport, options));
      return {
        then: created.then.bind(created),
        catch: created.catch.bind(created),
        finally: created.finally.bind(created),
        [Symbol.toStringTag]: 'Promise',
      };
    },
    { clientId: 'reconnect' },
    {
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await client.session();
  expect(events.map(({ kind }) => kind)).toEqual(['connected']);
  await client.disconnect();
});

test.each([
  ['disconnect', { code: 'ERR_MQTT_CLOSING' }],
  ['abort', { message: 'shutdown' }],
])('a client that stops by %s while create is pending opens no connection', async (how, error) => {
  const peer = broker();
  const credentials = Promise.withResolvers<string>();
  const controller = new AbortController();
  const signals: AbortSignal[] = [];
  const { client, events } = preparing(
    peer.transport,
    async (signal) => {
      signals.push(signal);
      return credentials.promise;
    },
    {},
    { signal: controller.signal },
  );
  const session = client.session().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(0);
  if (how === 'abort') controller.abort(new Error('shutdown'));
  else await client.disconnect();
  await expect(session).resolves.toMatchObject(error);
  expect(signals.map(({ aborted }) => aborted)).toEqual([true]);
  credentials.resolve('late');
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections).toHaveLength(0);
  expect(events.map(({ kind }) => kind)).toEqual(['stopped']);
  expect(vi.getTimerCount()).toBe(0);
});

import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import {
  createReconnectingClient,
  createSessionState,
  createTransportClient,
  type ByteClientOptions,
  type PublishOptions,
  type ReconnectEvent,
} from '../src/portableClient.js';
import type { SessionEnd } from '../src/session.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { acknowledge, exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

const present = { connack: (connection: number) => ({ sessionPresent: connection > 1 }) };

function supervise(script: Readonly<ExchangeScript>, maxAttempts = 5) {
  const peer = exchangeBroker(script);
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'tags', sessionExpiryInterval: 600 },
    {
      resume: true,
      maxAttempts,
      random: () => 0,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  return { peer, client, events };
}

test('two messages on one topic keep their tags from the rejection to their PUBACK events', async () => {
  const { peer, client, events } = supervise({
    ...present,
    answer: (packet, connection) => (connection === 1 ? undefined : acknowledge(packet)),
  });
  const session = await client.session();
  const calls = Promise.allSettled([
    session.publish('meter', '1', { qos: 1, tag: 'row-1' }),
    session.publish('meter', '2', { qos: 1, tag: 'row-2' }),
  ]);
  await settle();
  const stored = [
    { topic: 'meter', messageId: 1, qos: 1, acknowledged: false, tag: 'row-1' },
    { topic: 'meter', messageId: 2, qos: 1, acknowledged: false, tag: 'row-2' },
  ];
  expect(client.sessionState?.inFlight).toStrictEqual(stored);
  peer.connection(0).end();
  await calls;
  await vi.advanceTimersByTimeAsync(5000);
  await client.session();
  expect(events.find(({ kind }) => kind === 'connected')).not.toHaveProperty('previous');
  expect(events.slice(2)).toMatchObject([
    { kind: 'connected', previous: { uncertain: stored }, resent: stored },
    { kind: 'puback', topic: 'meter', messageId: 1, reasonCode: 0, tag: 'row-1' },
    { kind: 'puback', topic: 'meter', messageId: 2, reasonCode: 0, tag: 'row-2' },
  ]);
  await client.disconnect();
});

test('a QoS 2 message keeps its tag after the PUBREC, and an untagged one gets no tag key', async () => {
  const { peer, client, events } = supervise({
    ...present,
    answer: (packet, connection) => (connection === 1 && packet.cmd === 'pubrel' ? undefined : acknowledge(packet)),
  });
  const session = await client.session();
  const calls = Promise.allSettled([
    session.publish('valve', 'open', { qos: 2, tag: 'job 7' }),
    session.publish('valve', 'close', { qos: 2 }),
  ]);
  await settle();
  peer.connection(0).end();
  await calls;
  await vi.advanceTimersByTimeAsync(5000);
  await client.session();
  await settle();
  const completed = events.filter(({ kind }) => kind === 'pubcomp');
  expect(completed).toStrictEqual([
    { kind: 'pubcomp', topic: 'valve', messageId: 1, reasonCode: 0, tag: 'job 7' },
    { kind: 'pubcomp', topic: 'valve', messageId: 2, reasonCode: 0 },
  ]);
  await client.disconnect();
});

test('a dropped publication can be published again from its event, and the tag never reaches the wire', async () => {
  const { peer, client, events } = supervise({
    answer: (packet, connection) => (connection === 1 ? undefined : acknowledge(packet)),
  });
  const session = await client.session();
  const payload = Uint8Array.of(1, 2, 3);
  const options = {
    qos: 2,
    tag: 'secret-tag',
    retain: true,
    contentType: 'application/octet-stream',
    userProperties: [['unit', 'C']],
  } satisfies PublishOptions;
  const lost = session.publish('meter', payload, options);
  await settle();
  payload.fill(0);
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(5000);
  const next = await client.session();
  const connected = events.at(-1);
  if (connected?.kind !== 'connected') throw new Error('Expected a connected event');
  const [entry] = connected.dropped ?? [];
  if (entry === undefined || entry.acknowledged) throw new Error('Expected a dropped publication with its payload');
  expect(entry).toStrictEqual({
    topic: 'meter',
    messageId: 1,
    qos: 2,
    acknowledged: false,
    tag: 'secret-tag',
    payload: Uint8Array.of(1, 2, 3),
    options,
  });
  // The narrowed options select the overload that returns the broker's answer.
  const { reasonCode } = await next.publish(entry.topic, entry.payload, entry.options);
  expect(reasonCode).toBe(0);
  const [first] = peer.connection(0).frames;
  expect(first).toBeDefined();
  expect(peer.connection(1).frames[0]).toEqual(first);
  expect(String.fromCharCode(...(first ?? []))).not.toContain('secret');
  await client.disconnect();
  expect(events.at(-1)).toStrictEqual({ kind: 'stopped', reason: 'disconnect' });
});

test('a client that stops before it connects again reports the dropped publications once', async () => {
  const { peer, client, events } = supervise({ connack: (connection) => (connection === 1 ? {} : { reasonCode: 0x87 }) });
  const session = await client.session();
  const lost = session.publish('meter', '1', { qos: 1, tag: 'row-1' });
  await settle();
  client.resetSession();
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(5000);
  expect(events.at(-1)).toMatchObject({
    kind: 'stopped',
    reason: 'refused',
    dropped: [{ topic: 'meter', messageId: 1, qos: 1, acknowledged: false, tag: 'row-1', options: { qos: 1, tag: 'row-1' } }],
  });
  expect(events.filter((event) => 'dropped' in event)).toHaveLength(1);
});

test('an abort while the next attempt reads the options keeps a publication that a reset would drop', async () => {
  const peer = exchangeBroker();
  const events: ReconnectEvent[] = [];
  const abort = new AbortController();
  let reads = 0;
  const client = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    {
      clientId: 'tags',
      sessionExpiryInterval: 600,
      signal: abort.signal,
      get username() {
        if (++reads > 1) abort.abort();
        return 'user';
      },
    },
    { resume: true, random: () => 0, onReconnect: (event) => void events.push(event) },
  );
  const session = await client.session();
  const lost = session.publish('meter', '1', { qos: 1, tag: 'row-1' });
  await settle();
  client.resetSession();
  reads = 1;
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await vi.advanceTimersByTimeAsync(5000);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: 'aborted' });
  expect(events.at(-1)).not.toHaveProperty('dropped');
  expect(client.sessionState?.inFlight).toMatchObject([{ tag: 'row-1' }]);
});

test('a one-shot session reports the tag in its uncertain list', async () => {
  const peer = exchangeBroker();
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'once',
    sessionState: createSessionState(),
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  const lost = session.publish('meter', '1', { qos: 1, tag: 'row-1' });
  await settle();
  peer.connection(0).end();
  await expect(lost).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await settle();
  expect(ends).toMatchObject([{ kind: 'error', uncertain: [{ messageId: 1, tag: 'row-1' }] }]);
});

test('an invalid tag and a tag at QoS 0 reject before the client sends anything', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(peer.transport, { clientId: 'once' }).connect();
  const invalid: readonly unknown[] = ['', 'x'.repeat(257), 'a\u0000b', '\ud800', 7, null, {}];
  for (const tag of invalid) {
    // A JavaScript caller can pass any value.
    const options = Object.assign({ qos: 1 } satisfies PublishOptions, { tag });
    // @ts-expect-error -- `tag` is not a string.
    await expect(session.publish('meter', '1', options)).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  }
  await expect(session.publish('meter', '1', { tag: 'row-1' })).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(peer.sent(0)).toEqual([]);
  let reads = 0;
  const counted = {
    qos: 1,
    get tag() {
      return `row-${String(++reads)}`;
    },
  } as const;
  await expect(session.publish('meter', '1', counted)).resolves.toMatchObject({ reasonCode: 0 });
  expect(reads).toBe(1);
  await expect(session.publish('meter', '1', { qos: 1, tag: '\u{1f600}'.repeat(128) })).resolves.toMatchObject({ reasonCode: 0 });
  await session.disconnect();
});

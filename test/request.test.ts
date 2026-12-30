import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { encodePacket, type ClientPacket } from '../src/codec.js';
import { MqttError } from '../src/mqttError.js';
import {
  createReconnectingClient,
  createTransportClient,
  type MessageHandler,
  type ReceivedMessage,
  type ReconnectingClient,
  type ReconnectOptions,
} from '../src/portableClient.js';
import { createRequester, respond, type Reply, type RequestHandler } from '../src/request.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import {
  acknowledge,
  exchangeBroker,
  settle,
  type ExchangeConnection,
  type ExchangeScript,
} from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const replyTopic = 'replies/a';
const decoder = new TextDecoder();
const encoder = new TextEncoder();

type Publish = Extract<ClientPacket, { cmd: 'publish' }>;

function published({ packets }: ReadonlyDeep<Pick<ExchangeConnection, 'packets'>>) {
  return packets.filter((packet): packet is ReadonlyDeep<Publish> => packet.cmd === 'publish');
}

function text(message: ReadonlyDeep<Pick<ReceivedMessage, 'payload'>>): string {
  return decoder.decode(message.payload);
}

/** What the broker forwards of a reply. */
function send(
  wire: Readonly<Pick<ExchangeConnection, 'deliverBytes'>>,
  payload: string,
  properties: Readonly<{ correlationData?: ReadonlyBytes; responseTopic?: string; retain?: boolean }>,
): void {
  const { correlationData, ...rest } = properties;
  wire.deliverBytes([
    ...encodePacket({
      cmd: 'publish',
      topic: replyTopic,
      payload: encoder.encode(payload),
      ...rest,
      ...(correlationData === undefined ? {} : { correlationData: Uint8Array.from(correlationData) }),
    }),
  ]);
}

async function connect(script: Readonly<ExchangeScript> = { answer: acknowledge }, onMessage?: MessageHandler) {
  const peer = exchangeBroker(script);
  const session = await createTransportClient(peer.transport, {
    clientId: 'a',
    keepAlive: 0,
    ...(onMessage === undefined ? {} : { onMessage }),
  }).connect();
  return { peer, session, wire: peer.connection(0) };
}

test('sends the request with a token and resolves with the matching reply only', async () => {
  const { session, wire, peer } = await connect();
  const { request } = createRequester(session, { replyTopic });
  const bytes = encoder.encode('on');
  const first = request('lamp/1', bytes, { contentType: 'text/plain', userProperties: [['trace', '7']] });
  bytes.fill(0);
  const second = request('lamp/2', 'off', { qos: 0, timeoutMs: 1500 });
  await settle();
  expect(peer.sent(0).filter((packet) => packet === 'subscribe')).toHaveLength(1);
  expect(wire.packets.find(({ cmd }) => cmd === 'subscribe')).toMatchObject({
    topics: [replyTopic],
    retainHandling: 2,
    retainAsPublished: true,
  });
  const [one, two] = published(wire);
  expect(one).toMatchObject({
    topic: 'lamp/1',
    qos: 1,
    retain: false,
    responseTopic: replyTopic,
    contentType: 'text/plain',
    userProperties: [['trace', '7']],
    messageExpiryInterval: 5,
  });
  expect(one && text(one)).toBe('on');
  expect(two).toMatchObject({ topic: 'lamp/2', messageExpiryInterval: 2 });
  expect(one?.correlationData).toHaveLength(8);
  expect(one?.correlationData).not.toEqual(two?.correlationData);
  const mine = { correlationData: Uint8Array.from(two?.correlationData ?? []) };
  send(wire, 'retained', { ...mine, retain: true });
  send(wire, 'a request', { ...mine, responseTopic: 'x' });
  send(wire, 'no token', {});
  send(wire, 'other token', { correlationData: new Uint8Array(8) });
  send(wire, 'short token', { correlationData: mine.correlationData.subarray(1) });
  send(wire, 'second', mine);
  send(wire, 'repeated', mine);
  send(wire, 'first', { correlationData: Uint8Array.from(one?.correlationData ?? []) });
  expect(text(await second)).toBe('second');
  expect(text(await first)).toBe('first');
  await session.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('a reply before the PUBACK resolves the request', async () => {
  const { session, wire } = await connect({});
  const reply = createRequester(session, { replyTopic }).request('t', 'x');
  await settle();
  const [sent] = published(wire);
  send(wire, 'early', { correlationData: Uint8Array.from(sent?.correlationData ?? []) });
  expect(text(await reply)).toBe('early');
  wire.deliver({ cmd: 'puback', messageId: 2, reasonCode: 0x10 });
  await settle();
  await session.disconnect();
});

test('ends without a reply at the deadline, and drops a late one', async () => {
  const { session, wire } = await connect();
  const { request } = createRequester(session, { replyTopic, timeoutMs: 100 });
  const outcome = request('t', 'x').catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(100);
  expect(await outcome).toMatchObject({ code: 'ERR_MQTT_NO_RESPONSE', fatal: false });
  const [sent] = published(wire);
  send(wire, 'late', { correlationData: Uint8Array.from(sent?.correlationData ?? []) });
  await settle();
  await session.ping();
  await session.disconnect();
});

test.each([1, 2] as const)('ends at once when nobody subscribes to the request at QoS %i', async (qos) => {
  const { session } = await connect({
    answer: ({ cmd, messageId = 0 }) => {
      if (cmd === 'publish') return [{ cmd: qos === 1 ? 'puback' : 'pubrec', messageId, reasonCode: 0x10 }];
      return cmd === 'pubrel' ? [{ cmd: 'pubcomp', messageId, reasonCode: 0 }] : undefined;
    },
  });
  await expect(createRequester(session, { replyTopic }).request('t', 'x', { qos })).rejects.toMatchObject({
    code: 'ERR_MQTT_NO_RESPONSE',
    fatal: false,
    reasonCode: 0x10,
  });
  await session.disconnect();
});

test('passes on a refused publication and a refused reply subscription, and tries the subscription again', async () => {
  let granted: 0 | 0x87 = 0x87;
  const { session } = await connect({
    suback: () => granted,
    answer: ({ cmd, messageId = 0 }) => (cmd === 'publish' ? [{ cmd: 'puback', messageId, reasonCode: 0x87 }] : undefined),
  });
  const { request } = createRequester(session, { replyTopic });
  await expect(request('t', 'x')).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 });
  granted = 0;
  const refused = request('t', 'x').catch((error: unknown) => error);
  expect(await refused).toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false });
  await session.disconnect();
});

test('an abort passes its reason on and withdraws only its own request', async () => {
  const { session, wire } = await connect({ withholdSuback: () => true });
  const { request } = createRequester(session, { replyTopic, timeoutMs: 50, maxPending: 2 });
  const reason = new Error('enough');
  await expect(request('t', 'x', { signal: AbortSignal.abort(reason) })).rejects.toBe(reason);
  const controller = new AbortController();
  const aborted = request('t', 'x', { signal: controller.signal }).catch((error: unknown) => error);
  const other = request('t', 'y').catch((error: unknown) => error);
  await expect(request('t', 'z')).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  controller.abort(reason);
  expect(await aborted).toBe(reason);
  await vi.advanceTimersByTimeAsync(50);
  expect(await other).toMatchObject({ code: 'ERR_MQTT_NO_RESPONSE' });
  expect(published(wire)).toEqual([]);
  await session.disconnect();
});

test.each([4, 8, 16, 64])('uses correlationBytes %i for request tokens and reply matching', async (correlationBytes) => {
  const { session, wire } = await connect();
  const { request } = createRequester(session, { replyTopic, correlationBytes });
  const pending = request('lamp/1', 'on');
  await settle();
  const [sent] = published(wire);
  expect(sent?.correlationData).toHaveLength(correlationBytes);
  const token = Uint8Array.from(sent?.correlationData ?? []);
  send(wire, 'wrong length', { correlationData: new Uint8Array(correlationBytes + 1) });
  send(wire, 'matched', { correlationData: token });
  expect(text(await pending)).toBe('matched');
  await session.disconnect();
});

test('refuses invalid options and a second requester for the same topic', async () => {
  const { session } = await connect();
  const invalid = { code: 'ERR_MQTT_INVALID_ARGUMENT' };
  for (const options of [
    { replyTopic: '' },
    { replyTopic: 'replies/#' },
    { replyTopic: '$share/g/replies' },
    { replyTopic, maxPending: 0 },
    { replyTopic, timeoutMs: 0 },
    { replyTopic, correlationBytes: 3 },
    { replyTopic, correlationBytes: 65 },
    { replyTopic, correlationBytes: 8.5 },
    { replyTopic, correlationBytes: Number.NaN },
  ])
    expect(() => createRequester(session, options)).toThrow(expect.objectContaining(invalid));
  const { request } = createRequester(session, { replyTopic });
  expect(() => createRequester(session, { replyTopic })).toThrow(expect.objectContaining(invalid));
  createRequester(session, { replyTopic: 'replies/b' });
  await expect(request(replyTopic, 'x')).rejects.toMatchObject(invalid);
  await expect(request('a/+', 'x')).rejects.toMatchObject(invalid);
  await expect(request('t', 'x', { timeoutMs: -1 })).rejects.toMatchObject(invalid);
  await session.disconnect();
});

test('needs crypto.getRandomValues when it is created, and works once a polyfill has added it', async () => {
  const { session } = await connect();
  const missing: unknown = expect.objectContaining({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT requests need crypto.getRandomValues',
  });
  try {
    // React Native has no `crypto`, and a polyfill can add an object with other functions only.
    for (const incomplete of [undefined, {}]) {
      vi.stubGlobal('crypto', incomplete);
      expect(() => createRequester(session, { replyTopic })).toThrow(missing);
    }
  } finally {
    vi.unstubAllGlobals();
  }
  // The refused calls did not take the reply topic.
  expect(createRequester(session, { replyTopic })).toHaveProperty('request');
  await session.disconnect();
});

test('a request during an outage goes out on the next connection, after a new subscription', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'a', keepAlive: 0 },
    { initialDelayMs: 100 },
  );
  const { request } = createRequester(client, { replyTopic });
  const first = request('t', '1');
  await settle();
  await settle();
  const [one] = published(peer.connection(0));
  send(peer.connection(0), 'r1', { correlationData: Uint8Array.from(one?.correlationData ?? []) });
  expect(text(await first)).toBe('r1');
  peer.connection(0).end();
  await settle();
  const lost = request('t', '2', { timeoutMs: 10 }).catch((error: unknown) => error);
  const second = request('t', '3');
  await vi.advanceTimersByTimeAsync(10);
  expect(await lost).toMatchObject({ code: 'ERR_MQTT_NO_RESPONSE' });
  await vi.advanceTimersByTimeAsync(100);
  await settle();
  const next = peer.connection(1);
  expect(peer.sent(1)[0]).toBe('subscribe');
  expect(published(next).map(text)).toEqual(['3']);
  send(next, 'r3', { correlationData: Uint8Array.from(published(next)[0]?.correlationData ?? []) });
  expect(text(await second)).toBe('r3');
  await client.disconnect();
  await expect(request('t', '4')).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  await settle();
  expect(vi.getTimerCount()).toBe(0);
});

test('a connection that ends during the reply subscription hands the request to the next one', async () => {
  let withhold = true;
  const peer = exchangeBroker({ answer: acknowledge, withholdSuback: () => withhold });
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    { clientId: 'a', keepAlive: 0 },
    { initialDelayMs: 100 },
  );
  const reply = createRequester(client, { replyTopic }).request('t', 'x');
  await settle();
  await settle();
  withhold = false;
  peer.connection(0).end();
  await vi.advanceTimersByTimeAsync(100);
  await settle();
  const wire = peer.connection(1);
  send(wire, 'done', { correlationData: Uint8Array.from(published(wire)[0]?.correlationData ?? []) });
  expect(text(await reply)).toBe('done');
  await client.disconnect();
});

function reconnecting(script: Readonly<ExchangeScript>, options: ReadonlyDeep<ReconnectOptions> = {}) {
  const peer = exchangeBroker(script);
  const client: ReconnectingClient = createReconnectingClient(
    (given: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, given),
    { clientId: 'a', keepAlive: 0 },
    { initialDelayMs: 100, ...options },
  );
  return { peer, client };
}

/** The grant of QoS 0 for the first SUBSCRIBE. */
const suback = [0x90, 0x04, 0x00, 0x01, 0x00, 0x00];

test('a connection that ends at any moment around the SUBACK sends the request once', async () => {
  for (let turns = 0; turns < 12; turns++) {
    let withhold = true;
    // A fast PUBACK can finish the publication before the connection ends. Keep it pending on the first connection.
    const { peer, client } = reconnecting({
      answer: (packet, connection) => (connection === 1 ? undefined : acknowledge(packet)),
      withholdSuback: () => withhold,
    });
    await client.session();
    const outcome = createRequester(client, { replyTopic })
      .request('t', 'x')
      .then(text, (error: unknown) => (error instanceof MqttError ? error.code : error));
    await settle();
    withhold = false;
    const first = peer.connection(0);
    first.deliverBytes(suback);
    for (let turn = 0; turn < turns; turn++) await Promise.resolve();
    first.end();
    await vi.advanceTimersByTimeAsync(100);
    await settle();
    const next = peer.connection(1);
    expect(published(first).length + published(next).length).toBe(1);
    const [sent] = published(next);
    if (sent !== undefined) send(next, 'done', { correlationData: Uint8Array.from(sent.correlationData ?? []) });
    // The first connection had the request already, so the client cannot know what became of it.
    expect(await outcome).toBe(sent === undefined ? 'ERR_MQTT_TRANSPORT' : 'done');
    await client.disconnect();
  }
});

test('a completed publication keeps waiting for its reply across a reconnect without sending again', async () => {
  const { peer, client } = reconnecting({ answer: acknowledge });
  const session = await client.session();
  const outcome = createRequester(client, { replyTopic })
    .request('t', 'x', { timeoutMs: 200 })
    .catch((error: unknown) => error);
  await settle();
  const first = peer.connection(0);
  expect(published(first)).toHaveLength(1);
  expect(session.status().publishing.activeExchanges).toBe(0);
  first.end();
  await vi.advanceTimersByTimeAsync(200);
  expect(published(peer.connection(1))).toHaveLength(0);
  expect(await outcome).toMatchObject({ code: 'ERR_MQTT_NO_RESPONSE' });
  await client.disconnect();
});

test('a request right after the end of a connection waits for the next one', async () => {
  const { peer, client } = reconnecting({ answer: acknowledge });
  const { request: ask } = createRequester(client, { replyTopic });
  const first = ask('t', '1');
  await settle();
  await settle();
  const wire = peer.connection(0);
  send(wire, 'r1', { correlationData: Uint8Array.from(published(wire)[0]?.correlationData ?? []) });
  await first;
  wire.end();
  const second = ask('t', '2');
  await vi.advanceTimersByTimeAsync(100);
  await settle();
  const next = peer.connection(1);
  send(next, 'r2', { correlationData: Uint8Array.from(published(next)[0]?.correlationData ?? []) });
  expect(text(await second)).toBe('r2');
  await client.disconnect();
});

test('an abort counts although another listener stops its event', async () => {
  const { session, wire } = await connect();
  const controller = new AbortController();
  controller.signal.addEventListener('abort', (event: Pick<Event, 'stopImmediatePropagation'>) => {
    event.stopImmediatePropagation();
  });
  const outcome = createRequester(session, { replyTopic }).request('t', 'x', { signal: controller.signal });
  const reason = new Error('enough');
  controller.abort(reason);
  await expect(outcome).rejects.toBe(reason);
  await settle();
  expect(published(wire)).toEqual([]);
  await session.disconnect();
});

test.each(['before the request leaves', 'before the reply'])('a late timer does not extend the deadline %s', async (moment) => {
  const { session, wire } = await connect({ answer: acknowledge, withholdSuback: () => true });
  const outcome = createRequester(session, { replyTopic, timeoutMs: 50 })
    .request('t', 'x')
    .catch((error: unknown) => error);
  await settle();
  if (moment === 'before the reply') {
    wire.deliverBytes(suback);
    await settle();
  }
  // The event loop was busy, so the timer has not run yet.
  const now = vi.spyOn(performance, 'now').mockReturnValue(performance.now() + 50);
  if (moment === 'before the reply')
    send(wire, 'late', { correlationData: Uint8Array.from(published(wire)[0]?.correlationData ?? []) });
  else wire.deliverBytes(suback);
  await settle();
  now.mockRestore();
  expect(await outcome).toMatchObject({ code: 'ERR_MQTT_NO_RESPONSE' });
  expect(published(wire)).toHaveLength(moment === 'before the reply' ? 1 : 0);
  await session.disconnect();
});

test.each([0, 30_000])('a reply stays on the connection of its request with stableAfterMs %i', async (stableAfterMs) => {
  let withhold = true;
  const handler = vi.fn<() => Reply>(() => 'old');
  const onReplyError = vi.fn<() => void>();
  const { peer, client } = reconnecting(
    { answer: acknowledge, withholdSuback: () => withhold },
    {
      subscriptions: [{ topic: 'lamp', qos: 1, onMessage: respond(() => client, handler, { allow: () => true, onReplyError }) }],
      stableAfterMs,
    },
  );
  for (let attempt = 0; attempt < 3; attempt++) {
    await settle();
    await settle();
    // The broker delivers for the new subscription before its SUBACK.
    peer.connection(attempt).deliverBytes(request({ responseTopic: 'back/1', subscriptionIdentifiers: [1] }));
    await settle();
    expect(handler).toHaveBeenCalledTimes(attempt + 1);
    // The reply does not wait for the SUBACK. The handler would keep it in memory until some later attempt connects.
    expect(published(peer.connection(attempt)).map(({ topic }) => topic)).toEqual(['back/1']);
    if (attempt === 2) withhold = false;
    peer.connection(attempt).end();
    await vi.advanceTimersByTimeAsync(400);
  }
  await client.session();
  await settle();
  expect(published(peer.connection(3))).toEqual([]);
  // A request on the connection that succeeded gets its reply.
  peer.connection(3).deliverBytes(request({ responseTopic: 'back/1', subscriptionIdentifiers: [1] }));
  await settle();
  await settle();
  expect(published(peer.connection(3)).map(({ topic }) => topic)).toEqual(['back/1']);
  expect(onReplyError).not.toHaveBeenCalled();
  await client.disconnect();
});

const request = (
  properties: Readonly<Record<string, unknown>> = { responseTopic: 'back/1', correlationData: Uint8Array.of(1, 2) },
) => [...encodePacket({ cmd: 'publish', topic: 'lamp', payload: encoder.encode('on'), qos: 1, messageId: 9, ...properties })];

async function responder(handler: RequestHandler, script: Readonly<ExchangeScript> = { answer: acknowledge }) {
  const errors: unknown[] = [];
  const { session, wire, peer } = await connect(
    script,
    respond(() => session, handler, {
      allow: (topic) => topic.startsWith('back/'),
      onReplyError(error) {
        errors.push(error);
      },
    }),
  );
  return { session, wire, errors, sent: () => peer.sent(0) };
}

test('answers on the Response Topic with the original token, and acknowledges after the reply', async () => {
  const { session, wire, sent } = await responder(async (message) => {
    message.responseTopic = 'changed';
    message.correlationData?.fill(0);
    await settle();
    return { payload: 'ok', contentType: 'text/plain', userProperties: [['status', '200']] };
  });
  wire.deliverBytes(request());
  await settle();
  await settle();
  await settle();
  const [reply] = published(wire);
  expect(reply).toMatchObject({
    topic: 'back/1',
    qos: 1,
    retain: false,
    correlationData: Uint8Array.of(1, 2),
    contentType: 'text/plain',
    userProperties: [['status', '200']],
  });
  expect(reply).not.toHaveProperty('responseTopic');
  expect(sent()).toEqual(['publish back/1 qos 1 id 1', 'puback 9']);
  await session.disconnect();
});

test.each<[string, Reply, Readonly<Record<string, unknown>>]>([
  ['the handler returns nothing', undefined, { responseTopic: 'back/1' }],
  ['the request has no Response Topic', 'ok', {}],
  ['the application does not allow the topic', 'ok', { responseTopic: 'elsewhere' }],
])('sends no reply when %s', async (_, reply, properties) => {
  const handler = vi.fn<() => Reply>(() => reply);
  const { session, wire, sent } = await responder(handler);
  wire.deliverBytes(request(properties));
  await settle();
  expect(handler).toHaveBeenCalledTimes(1);
  expect(sent()).toEqual(['puback 9']);
  await session.disconnect();
});

test('a refused reply goes to onReplyError and leaves the session open', async () => {
  const { session, wire, sent, errors } = await responder(() => Uint8Array.of(1), {
    answer: ({ cmd, messageId = 0 }) => (cmd === 'publish' ? [{ cmd: 'puback', messageId, reasonCode: 0x87 }] : undefined),
  });
  wire.deliverBytes(request({ responseTopic: 'back/1' }));
  await settle();
  await settle();
  expect(errors).toEqual([expect.objectContaining({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 })]);
  expect(published(wire)[0]).not.toHaveProperty('correlationData');
  expect(sent()).toEqual(['publish back/1 qos 1 id 1', 'puback 9']);
  await session.disconnect();
});

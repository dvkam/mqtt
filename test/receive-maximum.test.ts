import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import {
  createSessionState,
  createTransportClient,
  type ByteClientOptions,
  type SessionEnd,
  type SessionState,
} from '../src/portableClient.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

function publish(messageId: number, qos: 1 | 2 = 1, dup = false): Delivery {
  return { cmd: 'publish', topic: 'm' + String(messageId), payload: 'x', qos, messageId, dup };
}

function pubrel(messageId: number): Delivery {
  return { cmd: 'pubrel', messageId, reasonCode: 0 };
}

const names = new Map([
  [4, 'PUBACK'],
  [5, 'PUBREC'],
  [7, 'PUBCOMP'],
  [14, 'DISCONNECT'],
]);

/** The acknowledgments among the frames the client wrote, as `PUBACK 3`, and a DISCONNECT with its reason code. */
function answers(frames: readonly (readonly number[])[]): string[] {
  return frames.flatMap((frame) => {
    const name = names.get((frame[0] ?? 0) >> 4);
    if (name === undefined) return [];
    return [name + ' ' + String(name === 'DISCONNECT' ? (frame[2] ?? 0) : ((frame[2] ?? 0) << 8) | (frame[3] ?? 0))];
  });
}

type Options = Readonly<Pick<ByteClientOptions, 'receiveMaximum' | 'handlerTimeoutMs' | 'cleanStart' | 'onMessage'>>;

/** Handlers that stay pending until `finish` or `fail` settles the oldest one. `calls` lists the messages they got. */
function handlers() {
  const calls: string[] = [];
  const pending: Readonly<{ resolve: () => void; reject: (reason: Readonly<Error>) => void }>[] = [];
  const handle = async ({ topic }: Readonly<{ topic: string }>): Promise<void> => {
    calls.push(topic);
    await new Promise<void>((resolve, reject) => {
      pending.push({ resolve, reject });
    });
  };
  const take = () => {
    const call = pending.shift();
    if (call === undefined) throw new Error('No handler is running');
    return call;
  };
  return {
    calls,
    running: (): number => pending.length,
    handle,
    finish: async (): Promise<void> => {
      take().resolve();
      await settle();
    },
    fail: async (): Promise<void> => {
      take().reject(new Error('handler failed'));
      await settle();
    },
  };
}

async function receiver(
  options: Options,
  script: Readonly<ExchangeScript> = {},
  sessionState: Readonly<SessionState> = createSessionState(),
) {
  const peer = exchangeBroker(script);
  const handler = handlers();
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'window',
    keepAlive: 0,
    sessionExpiryInterval: 60,
    sessionState,
    onMessage: handler.handle,
    onSessionEnd(event) {
      ends.push(event);
    },
    ...options,
  }).connect();
  return { session, connection: peer.connection(0), releaseWrites: peer.releaseWrites, handler, ends };
}

test.each([
  [undefined, 16],
  [1, 1],
  [8, 8],
])('receiveMaximum %s is sent as CONNECT Receive Maximum %i', async (receiveMaximum, sent) => {
  const { connection } = await receiver(receiveMaximum === undefined ? {} : { receiveMaximum });
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: sent });
});

test('receiveMaximum 65535 omits the CONNECT Receive Maximum property because it is the MQTT 5 default', async () => {
  const { connection } = await receiver({ receiveMaximum: 65_535 });
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect' });
  expect(connection.packets[0]).not.toHaveProperty('receiveMaximum');
});

test('a client without onMessage sends its Receive Maximum, because it still acknowledges', async () => {
  const peer = exchangeBroker();
  await createTransportClient(peer.transport, { clientId: 'window', receiveMaximum: 8 }).connect();
  expect(peer.connection(0).packets[0]).toHaveProperty('receiveMaximum', 8);
});

test.each([0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY, '8', null])(
  'receiveMaximum %s rejects before the transport opens',
  async (receiveMaximum) => {
    const opening = vi.fn<() => void>();
    const peer = exchangeBroker({ opening });
    const options = { clientId: 'window', onMessage() {}, receiveMaximum };
    // @ts-expect-error The type does not admit a string or null.
    await expect(createTransportClient(peer.transport, options).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
    });
    expect(opening).not.toHaveBeenCalled();
  },
);

test('eight publications reach the handler one at a time in order, and the ninth ends the session with 0x93', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 8 });
  for (let id = 1; id <= 8; id++) connection.deliver(publish(id));
  await settle();
  expect(handler.calls).toEqual(['m1']);
  for (let id = 2; id <= 4; id++) {
    await handler.finish();
    expect(handler.running()).toBe(1);
    expect(handler.calls.at(-1)).toBe('m' + String(id));
  }
  expect(answers(connection.frames)).toEqual(['PUBACK 1', 'PUBACK 2', 'PUBACK 3']);
  // Three places are free again.
  for (let id = 9; id <= 11; id++) connection.deliver(publish(id));
  await settle();
  expect(ends).toEqual([]);
  connection.deliver(publish(12));
  await settle();
  expect(answers(connection.frames)).toEqual(['PUBACK 1', 'PUBACK 2', 'PUBACK 3', 'DISCONNECT 147']);
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 } }]);
  // The publications that waited reach no handler after the session ended.
  await handler.finish();
  expect(handler.calls).toEqual(['m1', 'm2', 'm3', 'm4']);
});

test('PUBACK and PUBREC leave in arrival order, and the next handler does not wait for PUBREL', async () => {
  const { connection, handler } = await receiver({ receiveMaximum: 4 });
  connection.deliver(publish(1, 2));
  connection.deliver(publish(2, 1));
  connection.deliver(publish(3, 2));
  connection.deliver(publish(4, 1));
  await settle();
  for (let count = 0; count < 4; count++) await handler.finish();
  expect(handler.calls).toEqual(['m1', 'm2', 'm3', 'm4']);
  expect(answers(connection.frames)).toEqual(['PUBREC 1', 'PUBACK 2', 'PUBREC 3', 'PUBACK 4']);
  connection.deliver(pubrel(1));
  connection.deliver(pubrel(3));
  await settle();
  expect(answers(connection.frames).slice(4)).toEqual(['PUBCOMP 1', 'PUBCOMP 3']);
});

test('a QoS 2 publication holds its place until PUBCOMP, and a QoS 1 publication until PUBACK', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 2 });
  connection.deliver(publish(1, 2));
  connection.deliver(publish(2, 1));
  await settle();
  await handler.finish();
  await handler.finish();
  // The PUBACK freed one place. The QoS 2 publication holds the other until its PUBCOMP.
  connection.deliver(publish(3, 1));
  await settle();
  expect(ends).toEqual([]);
  connection.deliver(pubrel(1));
  await settle();
  connection.deliver(publish(4, 1));
  await settle();
  expect(ends).toEqual([]);
  connection.deliver(publish(5, 1));
  await settle();
  expect(ends).toMatchObject([{ error: { reasonCode: 0x93 } }]);
});

test('a second PUBLISH for a waiting QoS 2 publication changes nothing, and it takes no place', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 2 });
  connection.deliver(publish(1, 2));
  connection.deliver(publish(2, 2));
  connection.deliver(publish(2, 2, true));
  connection.deliver(publish(2, 2));
  await settle();
  await handler.finish();
  await handler.finish();
  expect(ends).toEqual([]);
  expect(handler.calls).toEqual(['m1', 'm2']);
  expect(answers(connection.frames)).toEqual(['PUBREC 1', 'PUBREC 2']);
});

test('a PUBREL for a QoS 2 publication that waits for its handler is a protocol error', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 2 });
  connection.deliver(publish(1, 1));
  connection.deliver(publish(2, 2));
  await settle();
  connection.deliver(pubrel(2));
  await settle();
  expect(answers(connection.frames)).toEqual(['DISCONNECT 130']);
  expect(ends).toMatchObject([{ error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x82 } }]);
  expect(handler.calls).toEqual(['m1']);
});

test('QoS 0 messages and pings do not wait for the publications in the queue', async () => {
  const { session, connection, handler } = await receiver({ receiveMaximum: 4 });
  for (let id = 1; id <= 4; id++) connection.deliver(publish(id));
  connection.deliver({ cmd: 'publish', topic: 'now', payload: 'x' });
  await session.ping();
  expect(handler.calls).toEqual(['m1', 'now']);
});

test('publications that arrive in one chunk with CONNACK wait for the session and keep their order', async () => {
  const { connection, handler, ends } = await receiver(
    { receiveMaximum: 3 },
    { answer: ({ cmd }) => (cmd === 'connect' ? [publish(1), publish(2, 2), publish(3)] : undefined) },
  );
  await settle();
  expect(ends).toEqual([]);
  for (let count = 0; count < 3; count++) await handler.finish();
  expect(handler.calls).toEqual(['m1', 'm2', 'm3']);
  expect(answers(connection.frames)).toEqual(['PUBACK 1', 'PUBREC 2', 'PUBACK 3']);
});

test('the next handler runs during the acknowledgment write, and its own acknowledgment waits for that write', async () => {
  const { connection, handler, releaseWrites } = await receiver({ receiveMaximum: 3 }, { hold: ({ cmd }) => cmd === 'puback' });
  connection.deliver(publish(1));
  connection.deliver(publish(2));
  await settle();
  await handler.finish();
  expect(answers(connection.frames)).toEqual(['PUBACK 1']);
  expect(handler.calls).toEqual(['m1', 'm2']);
  await handler.finish();
  expect(answers(connection.frames)).toEqual(['PUBACK 1']);
  releaseWrites();
  await settle();
  expect(answers(connection.frames)).toEqual(['PUBACK 1', 'PUBACK 2']);
});

test('disconnect() drops the waiting publications and acknowledges none of them', async () => {
  const { session, connection, handler } = await receiver({ receiveMaximum: 4 });
  for (let id = 1; id <= 4; id++) connection.deliver(publish(id, id === 3 ? 2 : 1));
  await settle();
  await session.disconnect();
  await handler.finish();
  expect(handler.calls).toEqual(['m1']);
  expect(answers(connection.frames)).toEqual(['DISCONNECT 0']);
});

test('a handler that fails ends the session, and the waiting publications reach no handler', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 4 });
  for (let id = 1; id <= 3; id++) connection.deliver(publish(id));
  await settle();
  await handler.finish();
  await handler.fail();
  expect(handler.calls).toEqual(['m1', 'm2']);
  expect(answers(connection.frames)).toEqual(['PUBACK 1']);
  expect(ends).toMatchObject([{ kind: 'error', error: { message: 'handler failed' } }]);
});

test('the deadline of a handler starts when it runs, not when its publication arrived', async () => {
  const { connection, handler, ends } = await receiver({ receiveMaximum: 3, handlerTimeoutMs: 100 });
  for (let id = 1; id <= 3; id++) connection.deliver(publish(id));
  await settle();
  for (let count = 0; count < 3; count++) {
    await vi.advanceTimersByTimeAsync(80);
    await handler.finish();
  }
  expect(ends).toEqual([]);
  expect(answers(connection.frames)).toEqual(['PUBACK 1', 'PUBACK 2', 'PUBACK 3']);
});

test('MQTT-4.6.0-3: a resumed session answers a delivered QoS 2 publication in its turn and without a second call', async () => {
  const sessionState = createSessionState();
  const first = await receiver({ receiveMaximum: 4 }, {}, sessionState);
  first.connection.deliver(publish(2, 2));
  await settle();
  await first.handler.finish();
  first.connection.end();
  await settle();
  const second = await receiver(
    { receiveMaximum: 4, cleanStart: false },
    { connack: () => ({ sessionPresent: true }) },
    sessionState,
  );
  second.connection.deliver(publish(1, 2, true));
  second.connection.deliver(publish(2, 2, true));
  second.connection.deliver(publish(3, 2));
  await settle();
  // The answer to the second publication waits for the handler of the first.
  expect(answers(second.connection.frames)).toEqual([]);
  await second.handler.finish();
  await second.handler.finish();
  expect(second.handler.calls).toEqual(['m1', 'm3']);
  expect(answers(second.connection.frames)).toEqual(['PUBREC 1', 'PUBREC 2', 'PUBREC 3']);
  for (const id of [1, 2, 3]) second.connection.deliver(pubrel(id));
  await settle();
  expect(answers(second.connection.frames).slice(3)).toEqual(['PUBCOMP 1', 'PUBCOMP 2', 'PUBCOMP 3']);
  expect(second.ends).toEqual([]);
});

// MQTT 5 section 4.9 lets a broker count the PUBCOMP of an earlier connection's exchange towards its send quota.
// MQTT-3.3.4-9 still limits the unacknowledged PUBLISH packets, so that PUBCOMP gives no place back.
test('the PUBCOMP for an exchange of an earlier connection gives no place back in the Receive Maximum', async () => {
  const resume = async () => {
    const sessionState = createSessionState();
    const first = await receiver({ receiveMaximum: 1 }, {}, sessionState);
    first.connection.deliver(publish(1, 2));
    await settle();
    await first.handler.finish();
    first.connection.end();
    await settle();
    return receiver({ receiveMaximum: 1, cleanStart: false }, { connack: () => ({ sessionPresent: true }) }, sessionState);
  };
  const exceeded = await resume();
  exceeded.connection.deliver(pubrel(1));
  exceeded.connection.deliver(publish(2));
  await settle();
  exceeded.connection.deliver(publish(3));
  await settle();
  expect(answers(exceeded.connection.frames)).toEqual(['PUBCOMP 1', 'DISCONNECT 147']);
  expect(exceeded.handler.calls).toEqual(['m2']);

  const kept = await resume();
  kept.connection.deliver(publish(2));
  kept.connection.deliver(pubrel(1));
  await settle();
  // The PUBREL is answered although the window is full.
  expect(answers(kept.connection.frames)).toEqual(['PUBCOMP 1']);
  await kept.handler.finish();
  kept.connection.deliver(publish(3));
  await settle();
  await kept.handler.finish();
  expect(answers(kept.connection.frames)).toEqual(['PUBCOMP 1', 'PUBACK 2', 'PUBACK 3']);
  expect(kept.ends).toEqual([]);
});

test.each([1, 2])(
  'a QoS 2 publication holds its place until the client writes its PUBCOMP, with Receive Maximum %i',
  async (receiveMaximum) => {
    const { connection, handler } = await receiver({ receiveMaximum });
    for (let id = 1; id <= receiveMaximum; id++) connection.deliver(publish(id, 2));
    await settle();
    for (let id = 1; id <= receiveMaximum; id++) await handler.finish();
    // The broker sends the PUBLISH before it can have the PUBCOMP.
    connection.deliver(pubrel(1));
    connection.deliver(publish(9, 2));
    await settle();
    expect(answers(connection.frames).at(-1)).toBe('DISCONNECT 147');
    expect(handler.calls).not.toContain('m9');
  },
);

test.each([1, 2] as const)(
  'a QoS %i PUBLISH that reuses the identifier of a QoS 2 message before its PUBCOMP is a protocol error',
  async (qos) => {
    const { connection, handler } = await receiver({ receiveMaximum: 4 });
    connection.deliver(publish(1, 2));
    await settle();
    await handler.finish();
    connection.deliver(pubrel(1));
    connection.deliver(publish(1, qos));
    await settle();
    expect(answers(connection.frames).at(-1)).toBe('DISCONNECT 130');
    expect(handler.calls).toEqual(['m1']);
  },
);

test('a QoS 1 PUBLISH with the identifier of a QoS 2 message is a protocol error while its handler runs', async () => {
  const { connection, handler } = await receiver({ receiveMaximum: 4 });
  connection.deliver(publish(1, 2));
  await settle();
  connection.deliver(publish(1, 1));
  await settle();
  expect(answers(connection.frames)).toEqual(['DISCONNECT 130']);
  expect(handler.calls).toEqual(['m1']);
});

test('a QoS 1 PUBLISH with the identifier of a QoS 2 message is a protocol error after its PUBREC', async () => {
  const { connection, handler } = await receiver({ receiveMaximum: 4 });
  connection.deliver(publish(1, 2));
  await settle();
  await handler.finish();
  connection.deliver(publish(1, 1));
  await settle();
  expect(answers(connection.frames)).toEqual(['PUBREC 1', 'DISCONNECT 130']);
  expect(handler.calls).toEqual(['m1']);
});

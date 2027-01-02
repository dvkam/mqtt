import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { batch, limitFailures, parallel } from '../src/delivery.js';
import {
  createReconnectingClient,
  createTransportClient,
  type MessageHandler,
  type ReceivedMessage,
} from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery } from './experiments/exchange-broker.js';

const decoder = new TextDecoder();

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

function message(
  messageId: number,
  {
    topic = 'in',
    payload = String(messageId),
    dup = false,
    qos = 1,
  }: Readonly<{ topic?: string; payload?: string; dup?: boolean; qos?: 1 | 2 }> = {},
): Delivery {
  return { cmd: 'publish', topic, payload, qos, messageId, dup };
}

/** A broker that keeps its session and sends again, with DUP, what the client has not answered. */
function keepingBroker(first: readonly Extract<Delivery, { cmd: 'publish' }>[]) {
  const open = [...first];
  return exchangeBroker({
    connack: (connection) => ({ sessionPresent: connection > 1 }),
    answer: ({ cmd, messageId }, connection) => {
      if (cmd === 'puback' || cmd === 'pubrec') {
        const index = open.findIndex((entry) => 'messageId' in entry && entry.messageId === messageId);
        if (index !== -1) open.splice(index, 1);
        return cmd === 'pubrec' && messageId !== undefined ? [{ cmd: 'pubrel', messageId, reasonCode: 0 }] : undefined;
      }
      const sends = connection === 1 ? cmd === 'subscribe' : cmd === 'connect';
      return sends ? open.map((entry) => ('messageId' in entry ? { ...entry, dup: connection > 1 } : entry)) : undefined;
    },
  });
}

type Peer = ReadonlyDeep<Pick<ReturnType<typeof exchangeBroker>, 'transport' | 'sent'>> &
  Readonly<{ connections: readonly unknown[] }>;

function resuming({ transport }: Pick<Peer, 'transport'>, onMessage: MessageHandler, qos: 1 | 2 = 1) {
  return createReconnectingClient(
    (options) => createTransportClient(transport, options),
    { clientId: 'limit', sessionExpiryInterval: 300, onMessage },
    { resume: true, random: () => 0, subscriptions: [{ topic: 'in', qos }] },
  );
}

const answers = (peer: Peer): string[] =>
  Array.from({ length: peer.connections.length }, (_, index) => peer.sent(index))
    .flat()
    .filter((packet) => /^pub(?:ack|rec)/u.test(packet));

test.each([1, 2] as const)('a QoS %i message that always fails stops blocking the ones behind it', async (qos) => {
  const peer = keepingBroker([
    { cmd: 'publish', topic: 'in', payload: 'bad', qos, messageId: 1 },
    { cmd: 'publish', topic: 'in', payload: 'good', qos, messageId: 2 },
  ]);
  const handled: string[] = [];
  const givenUp: unknown[] = [];
  const failure = new SyntaxError('bad payload');
  const client = resuming(
    peer,
    limitFailures(
      {
        maxFailures: 3,
        onGiveUp({ payload }, error, failures) {
          givenUp.push([decoder.decode(payload), error, failures]);
        },
      },
      ({ payload }) => {
        const text = decoder.decode(payload);
        handled.push(text);
        if (text === 'bad') throw failure;
      },
    ),
    qos,
  );
  await vi.advanceTimersByTimeAsync(60_000);
  expect(handled).toEqual(['bad', 'bad', 'bad', 'good']);
  expect(givenUp).toEqual([['bad', failure, 3]]);
  expect(peer.connections.length).toBe(3);
  expect(answers(peer)).toEqual(qos === 1 ? ['puback 1', 'puback 2'] : ['pubrec 1', 'pubrec 2']);
  await client.disconnect();
});

test('without the limit the same message ends every connection', async () => {
  const peer = keepingBroker([{ cmd: 'publish', topic: 'in', payload: 'bad', qos: 1, messageId: 1 }]);
  const client = resuming(peer, () => {
    throw new SyntaxError('bad payload');
  });
  await vi.advanceTimersByTimeAsync(60_000);
  expect(peer.connections.length).toBeGreaterThan(5);
  expect(answers(peer)).toEqual([]);
  await client.disconnect();
});

test('a failing onGiveUp leaves the message unacknowledged and runs again', async () => {
  const peer = keepingBroker([{ cmd: 'publish', topic: 'in', payload: 'bad', qos: 1, messageId: 1 }]);
  const counts: number[] = [];
  const client = resuming(
    peer,
    limitFailures(
      {
        maxFailures: 2,
        async onGiveUp(_, _error, failures) {
          counts.push(failures);
          await settle();
          if (failures < 4) throw new Error('store is down');
        },
      },
      () => {
        throw new Error('bad payload');
      },
    ),
  );
  await vi.advanceTimersByTimeAsync(60_000);
  expect(counts).toEqual([2, 3, 4]);
  expect(answers(peer)).toEqual(['puback 1']);
  await client.disconnect();
});

type Received = Readonly<{
  qos?: 0 | 1 | 2;
  messageId?: number;
  topic?: string;
  payload?: string;
  dup?: boolean;
  retain?: boolean;
}>;

function received({ qos = 1, messageId = 1, topic = 'in', payload = '', dup = false, retain = false }: Received): ReceivedMessage {
  const common = {
    cmd: 'publish',
    topic,
    payload: new TextEncoder().encode(payload),
    retain,
  } as const;
  if (qos === 0) return { ...common, qos, dup: false };
  return qos === 1 ? { ...common, qos, messageId, dup } : { ...common, qos, messageId, dup };
}

/** Calls a limited handler the way a client does, without a connection. */
function direct(maxFailures: number) {
  const givenUp: number[] = [];
  let fails = true;
  const limited = limitFailures({ maxFailures, onGiveUp: (_, _error, failures) => void givenUp.push(failures) }, () => {
    if (fails) throw new Error('failed');
  });
  return {
    givenUp,
    async call(this: void, fields: Received): Promise<string> {
      try {
        await limited(received(fields));
        return 'done';
      } catch {
        return 'failed';
      }
    },
    succeed(this: void, next: boolean) {
      fails = !next;
    },
  };
}

test('a new message with the same Packet Identifier starts its own count', async () => {
  const { call, givenUp } = direct(2);
  expect(await call({})).toBe('failed');
  // The broker sets DUP on every PUBLISH that it sends again, so this is another message.
  expect(await call({})).toBe('failed');
  expect(await call({ topic: 'other', dup: true })).toBe('failed');
  expect(givenUp).toEqual([]);
  expect(await call({ topic: 'other', dup: true })).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a success forgets the failures before it', async () => {
  const { call, givenUp, succeed } = direct(2);
  expect(await call({})).toBe('failed');
  succeed(true);
  expect(await call({ dup: true })).toBe('done');
  succeed(false);
  expect(await call({ dup: true })).toBe('failed');
  expect(givenUp).toEqual([]);
});

test.each([0, 1] as const)('a retained QoS %i message counts by its topic', async (qos) => {
  const { call, givenUp } = direct(3);
  // A new subscription gets the retained message as a new PUBLISH, with another Packet Identifier and without DUP.
  const outcomes: string[] = [];
  for (const messageId of [1, 2, 3]) outcomes.push(await call({ qos, messageId, retain: true }));
  expect(outcomes).toEqual(['failed', 'failed', 'done']);
  expect(givenUp).toEqual([3]);
});

test('a QoS 0 message that is not retained is not counted', async () => {
  const { call, givenUp } = direct(1);
  expect(await call({ qos: 0 })).toBe('failed');
  expect(givenUp).toEqual([]);
});

test('it remembers a bounded number of retained topics', async () => {
  const { call, givenUp } = direct(2);
  for (let index = 0; index < 65_536; index++) await call({ topic: String(index), retain: true });
  expect(await call({ topic: '0', retain: true })).toBe('failed');
  expect(await call({ topic: '65535', retain: true })).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a repeated identifier with another payload starts its own count', async () => {
  const { call, givenUp } = direct(2);
  expect(await call({ payload: 'old' })).toBe('failed');
  // The broker lost its session, used the identifier for another message and lost the first PUBLISH with the connection.
  expect(await call({ payload: 'new', dup: true })).toBe('failed');
  expect(givenUp).toEqual([]);
  expect(await call({ payload: 'new', dup: true })).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('more failing messages than 1,024 in one receive window all reach their limit', async () => {
  const { call, givenUp } = direct(2);
  for (const dup of [false, true]) for (let messageId = 1; messageId <= 1025; messageId++) await call({ messageId, dup });
  expect(givenUp).toHaveLength(1025);
});

test.each(['change', 'transfer'] as const)('the handler may %s the bytes of the message', async (kind) => {
  const counts: number[] = [];
  const limited = limitFailures(
    { maxFailures: 2, onGiveUp: (_, _error, failures) => void counts.push(failures) },
    ({ payload }) => {
      if (kind === 'change') payload.fill(0);
      else if (payload.buffer instanceof ArrayBuffer) structuredClone(payload, { transfer: [payload.buffer] });
      throw new Error(`failed with ${payload.length} bytes`);
    },
  );
  const length = kind === 'change' ? 5 : 0;
  await expect(limited(received({ payload: 'order' }))).rejects.toThrow(`failed with ${length} bytes`);
  await limited(received({ payload: 'order', dup: true }));
  expect(counts).toEqual([2]);
});

test('a repeated identifier with another split of topic and payload starts its own count', async () => {
  const { call, givenUp } = direct(2);
  expect(await call({ topic: 'a', payload: 'bc' })).toBe('failed');
  expect(await call({ topic: 'ab', payload: 'c', dup: true })).toBe('failed');
  expect(givenUp).toEqual([]);
});

/** A limited handler whose calls end when the test says so, and the failures that were given up on. */
function controlled(maxFailures: number) {
  const pending: PromiseWithResolvers<void>[] = [];
  const givenUp: number[] = [];
  const limited = limitFailures({ maxFailures, onGiveUp: (_, _error, failures) => void givenUp.push(failures) }, async () => {
    const outcome = Promise.withResolvers<void>();
    pending.push(outcome);
    return outcome.promise;
  });
  return {
    givenUp,
    /** Starts a delivery and returns functions that end it. */
    start(this: void, fields: Received) {
      const result = limited(received(fields));
      const outcome = pending.at(-1);
      return {
        async fail(this: void) {
          outcome?.reject(new Error('failed'));
          try {
            await result;
            return 'done';
          } catch {
            return 'failed';
          }
        },
        async succeed(this: void) {
          outcome?.resolve();
          await result;
        },
      };
    },
  };
}

test('a delivery that fails after the broker sent the message again counts too', async () => {
  const { start, givenUp } = controlled(2);
  const first = start({});
  const again = start({ dup: true });
  expect(await again.fail()).toBe('failed');
  expect(await first.fail()).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a late failure does not count for a newer message with the same identifier and content', async () => {
  const { start, givenUp } = controlled(2);
  const old = start({ payload: 'same' });
  const newer = start({ payload: 'same' });
  expect(await newer.fail()).toBe('failed');
  expect(await old.fail()).toBe('failed');
  expect(givenUp).toEqual([]);
  expect(await start({ payload: 'same', dup: true }).fail()).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a late failure does not return after the newer message succeeded', async () => {
  const { start, givenUp } = controlled(2);
  const old = start({ payload: 'same' });
  await start({ payload: 'same' }).succeed();
  expect(await old.fail()).toBe('failed');
  expect(await start({ payload: 'same', dup: true }).fail()).toBe('failed');
  expect(givenUp).toEqual([]);
});

test('a late success does not forget the failures of a newer message', async () => {
  const { start, givenUp } = controlled(2);
  const old = start({ topic: 'old' });
  expect(await start({ topic: 'new' }).fail()).toBe('failed');
  await old.succeed();
  expect(await start({ topic: 'new', dup: true }).fail()).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('an overlapping delivery of a message that succeeded once keeps its own failure', async () => {
  const { start, givenUp } = controlled(2);
  const first = start({});
  const again = start({ dup: true });
  await first.succeed();
  expect(await again.fail()).toBe('failed');
  expect(await start({ dup: true }).fail()).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a success between overlapping deliveries does not split their count', async () => {
  const { start, givenUp } = controlled(2);
  const first = start({});
  await start({ dup: true }).succeed();
  const third = start({ dup: true });
  expect(await first.fail()).toBe('failed');
  expect(await third.fail()).toBe('done');
  expect(givenUp).toEqual([2]);
});

test('a late failure does not return after a success and a newer message', async () => {
  const { start, givenUp } = controlled(2);
  const first = start({});
  await start({ dup: true }).succeed();
  await start({}).succeed();
  expect(await first.fail()).toBe('failed');
  expect(await start({ dup: true }).fail()).toBe('failed');
  expect(givenUp).toEqual([]);
});

test('a retained message takes the Packet Identifier from an earlier message', async () => {
  const { call, givenUp, succeed } = direct(2);
  expect(await call({ messageId: 7 })).toBe('failed');
  succeed(true);
  expect(await call({ messageId: 7, topic: 'state', retain: true })).toBe('done');
  succeed(false);
  expect(await call({ messageId: 7, dup: true })).toBe('failed');
  expect(givenUp).toEqual([]);
});

test('refuses a handler that batch made', () => {
  expect(() =>
    limitFailures(
      { maxFailures: 2, onGiveUp() {} },
      batch({ maxItems: 2 }, () => {}),
    ),
  ).toThrow('limitFailures cannot wrap batch. Catch the error of a message in the batch handler');
});

test('the handler may change the message before it fails', async () => {
  const counts: number[] = [];
  const limited = limitFailures({ maxFailures: 2, onGiveUp: (_, _error, failures) => void counts.push(failures) }, (changing) => {
    changing.topic = 'changed';
    throw new Error('failed');
  });
  await expect(limited(received({}))).rejects.toThrow('failed');
  await limited(received({ dup: true }));
  expect(counts).toEqual([2]);
});

test('parallel deliveries count separately', async () => {
  const peer = exchangeBroker();
  const givenUp: string[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'parallel',
    delivery: parallel(4),
    onMessage: limitFailures(
      { maxFailures: 1, onGiveUp: ({ payload }) => void givenUp.push(decoder.decode(payload)) },
      async ({ payload }) => {
        await settle();
        if (decoder.decode(payload) !== '2') throw new Error('failed');
      },
    ),
  }).connect();
  for (const id of [1, 2, 3]) peer.connection(0).deliver(message(id));
  await settle();
  await settle();
  expect(givenUp).toEqual(['1', '3']);
  expect(answers(peer)).toEqual(['puback 1', 'puback 2', 'puback 3']);
  await session.disconnect();
});

test.each([0, 1.5, 65_536, Number.NaN])('rejects maxFailures %d', (maxFailures) => {
  expect(() => limitFailures({ maxFailures, onGiveUp() {} }, () => {})).toThrow(
    'MQTT maxFailures must be an integer from 1 to 65535',
  );
});

test('rejects options without onGiveUp and a missing handler', () => {
  // @ts-expect-error A message must not vanish without a place to put it.
  expect(() => limitFailures({ maxFailures: 2 }, () => {})).toThrow('MQTT onGiveUp must be a function');
  // @ts-expect-error A JavaScript caller can leave it out.
  expect(() => limitFailures({ maxFailures: 2, onGiveUp() {} })).toThrow('MQTT message handler must be a function');
});

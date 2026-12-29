import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { parallel } from '../src/delivery.js';
import { encodePacket } from '../src/codec.js';
import { createTransportClient, type ByteClientOptions, type ClientDiagnostic, type SessionEnd } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

/** The PUBLISH packets of these identifiers in one chunk, as a broker sends them when messages wait for the client. */
function chunk(messageIds: readonly number[], topic = 'reading'): number[] {
  const payload = Uint8Array.of(1);
  return messageIds.flatMap((messageId) => [...encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId, dup: false })]);
}

function puback(...messageIds: readonly number[]): number[] {
  return messageIds.flatMap((messageId) => [0x40, 2, messageId >> 8, messageId & 255]);
}

type Options = Omit<ByteClientOptions, 'clientId'>;

async function receiver(options: ReadonlyDeep<Options>, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'reader',
    keepAlive: 0,
    onSessionEnd(event) {
      ends.push(event);
    },
    ...options,
  }).connect();
  return { session, connection: peer.connection(0), releaseWrites: peer.releaseWrites, ends };
}

const ids = [1, 2, 3, 300, 65_535];

test.each<[string, () => void | Promise<void>]>([
  ['returns nothing', () => {}],
  ['is async and waits for nothing', async () => {}],
  [
    'awaits settled promises',
    async () => {
      await Promise.resolve();
      await Promise.resolve();
    },
  ],
])('one write acknowledges the messages of one chunk when the handler %s', async (_name, onMessage) => {
  const { connection } = await receiver({ onMessage });
  connection.deliverBytes(chunk(ids));
  await settle();
  expect(connection.frames).toEqual([puback(...ids)]);
});

test('one write acknowledges the messages of one chunk with parallel delivery', async () => {
  const { connection } = await receiver({ onMessage: () => {}, delivery: parallel(2) });
  connection.deliverBytes(chunk(ids));
  await settle();
  expect(connection.frames).toEqual([puback(...ids)]);
});

test('many messages in one chunk need no call stack of their own', async () => {
  const many = Array.from({ length: 20_000 }, (_, index) => index + 1);
  for (const delivery of [undefined, parallel(2)]) {
    let handled = 0;
    const { connection } = await receiver({
      receiveMaximum: many.length,
      delivery,
      onMessage: () => {
        handled += 1;
      },
    });
    connection.deliverBytes(chunk(many));
    await settle();
    expect(handled).toBe(many.length);
    expect(connection.frames).toEqual([puback(...many)]);
  }
});

test('a handler that waits does not hold back the acknowledgment before it', async () => {
  const { promise, resolve } = Promise.withResolvers<void>();
  let calls = 0;
  const { connection } = await receiver({
    onMessage: async () => {
      calls += 1;
      if (calls === 2) await promise;
    },
  });
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(connection.frames).toEqual([puback(1)]);
  resolve();
  await settle();
  expect(connection.frames).toEqual([puback(1), puback(2, 3)]);
});

test('one acknowledgment write is pending at a time, and the next one takes everything that waits', async () => {
  const { connection, releaseWrites, session } = await receiver(
    { onMessage: () => {}, receiveMaximum: 4 },
    { hold: ({ cmd }) => cmd === 'puback' },
  );
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliverBytes(chunk([2]));
  await settle();
  connection.deliverBytes(chunk([3, 4]));
  await settle();
  expect(connection.frames).toEqual([puback(1)]);
  expect(session.status().receiving.receiveMaximumUsed).toBe(3);
  releaseWrites();
  await settle();
  expect(connection.frames).toEqual([puback(1), puback(2, 3, 4)]);
  expect(session.status().receiving.receiveMaximumUsed).toBe(0);
});

test('messages that were handled but not acknowledged still count against the Receive Maximum', async () => {
  const { connection, ends } = await receiver({ onMessage: () => {}, receiveMaximum: 2 });
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 } }]);
  expect(connection.frames).toEqual([puback(1, 2), [0xe0, 1, 0x93]]);
});

test('slow handlers let the broker have their acknowledgments before the next one starts', async () => {
  const frames: number[] = [];
  const { connection } = await receiver({
    onMessage: () => {
      frames.push(connection.frames.length);
      vi.advanceTimersByTime(3);
    },
  });
  connection.deliverBytes(chunk([1, 2, 3, 4]));
  await settle();
  expect(frames).toEqual([0, 0, 1, 1]);
  expect(connection.frames).toEqual([puback(1, 2), puback(3, 4)]);
});

test('a handler failure leaves the messages before it acknowledged', async () => {
  let calls = 0;
  const { connection, ends } = await receiver({
    onMessage: () => {
      calls += 1;
      if (calls === 3) throw new Error('handler failed');
    },
  });
  connection.deliverBytes(chunk([1, 2, 3, 4]));
  await settle();
  expect(calls).toBe(3);
  expect(ends).toMatchObject([{ kind: 'error', error: { message: 'handler failed' } }]);
  expect(connection.frames).toEqual([puback(1, 2)]);
});

test('disconnect() from a handler acknowledges its message and drops the ones behind it', async () => {
  let calls = 0;
  const { connection, session } = await receiver({
    onMessage: () => {
      calls += 1;
      if (calls === 2) void session.disconnect();
    },
  });
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(calls).toBe(2);
  expect(connection.frames).toEqual([puback(1, 2), [0xe0, 0]]);
});

test('disconnect() writes the acknowledgments that wait behind a pending write', async () => {
  const { connection, session, releaseWrites } = await receiver({ onMessage: () => {} }, { hold: ({ cmd }) => cmd === 'puback' });
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliverBytes(chunk([2, 3]));
  await settle();
  const closing = session.disconnect();
  await settle();
  expect(connection.frames).toEqual([puback(1), puback(2, 3), [0xe0, 0]]);
  releaseWrites();
  await closing;
});

test('a write budget with room for one acknowledgment gets them one after the other', async () => {
  let buffered = 0;
  const { connection } = await receiver(
    { onMessage: () => {}, maxBufferedBytes: 40, reservedControlBytes: 10 },
    { buffered: () => buffered },
  );
  buffered = 35;
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(connection.frames).toEqual([puback(1), puback(2), puback(3)]);
});

test('a refused message keeps its place in the order', async () => {
  const events: ClientDiagnostic[] = [];
  const { connection, session } = await receiver({
    onDiagnostic: (event) => {
      if (event.kind === 'refused') events.push(event);
    },
  });
  await session.subscribe('handled', { qos: 1, onMessage: () => {} });
  connection.frames.length = 0;
  connection.deliverBytes([...chunk([1], 'handled'), ...chunk([2], 'other'), ...chunk([3], 'handled')]);
  await settle();
  expect(connection.frames.map(([, , high, low, reason]) => [high, low, reason])).toEqual([
    [0, 1, undefined],
    [0, 2, 0x83],
    [0, 3, undefined],
  ]);
  expect(events).toEqual([{ kind: 'refused', qos: 1 }]);
});

test('onDiagnostic reports every acknowledgment', async () => {
  const events: ClientDiagnostic[] = [];
  const { connection } = await receiver({
    onMessage: () => {},
    onDiagnostic: (event) => {
      if (event.kind === 'packet' && event.command === 'puback') events.push(event);
    },
  });
  connection.deliverBytes(chunk([1, 2]));
  await settle();
  expect(events).toHaveLength(2);
});

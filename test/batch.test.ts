import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { batch, parallel, type BatchHandler, type BatchOptions } from '../src/delivery.js';
import {
  createReconnectingClient,
  createTransportClient,
  type ClientSession,
  type MessageHandler,
  type SessionEnd,
} from '../src/portableClient.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery, type ExchangeConnection } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const decoder = new TextDecoder();

function publish(messageId: number, qos: 0 | 1 | 2 = 1): Delivery {
  const message = { cmd: 'publish', topic: 'in', payload: String(messageId) } as const;
  return qos === 0 ? message : { ...message, qos, messageId };
}

function range(first: number, last: number): number[] {
  return Array.from({ length: last - first + 1 }, (_, index) => first + index);
}

/** Records each batch and lets the test finish it. */
function sink() {
  const batches: string[][] = [];
  const calls: PromiseWithResolvers<void>[] = [];
  const store: BatchHandler = async (messages) => {
    batches.push(messages.map(({ payload }) => decoder.decode(payload)));
    const call = Promise.withResolvers<void>();
    calls.push(call);
    await call.promise;
  };
  return {
    batches,
    store,
    async finish(this: void, error?: Readonly<Error>) {
      const call = calls.shift();
      if (call === undefined) throw new Error('No batch runs');
      if (error === undefined) call.resolve();
      else call.reject(error);
      await settle();
    },
  };
}

function acknowledgments({ packets }: ReadonlyDeep<Pick<ExchangeConnection, 'packets'>>): number[] {
  return packets.flatMap((packet) => (packet.cmd === 'puback' || packet.cmd === 'pubrec' ? [packet.messageId] : []));
}

async function connect(
  onMessage: MessageHandler,
  options: Readonly<{ delivery?: ReturnType<typeof parallel> }> = { delivery: parallel(16) },
) {
  const ends: SessionEnd[] = [];
  const peer = exchangeBroker();
  const session: ClientSession = await createTransportClient(peer.transport, {
    clientId: 'b',
    ...options,
    onMessage,
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  const wire = peer.connection(0);
  /** Sends the packets in one turn, as the packets of one chunk arrive. */
  const send = (...deliveries: readonly Delivery[]): void => {
    for (const delivery of deliveries) wire.deliver(delivery);
  };
  return { peer, session, send, ends, acknowledged: () => acknowledgments(peer.connection(0)) };
}

test.each<[string, string, BatchOptions]>([
  ['maxItems', '1 to 65535', { maxItems: 0 }],
  ['maxItems', '1 to 65535', { maxItems: 65_536 }],
  ['maxItems', '1 to 65535', { maxItems: 1.5 }],
  ['maxWaitMs', '0 to 2147483647', { maxItems: 1, maxWaitMs: -1 }],
  ['maxWaitMs', '0 to 2147483647', { maxItems: 1, maxWaitMs: 2 ** 31 }],
  ['maxWaitingItems', '10 to 2147483647', { maxItems: 10, maxWaitingItems: 9 }],
  ['maxWaitingItems', '10 to 2147483647', { maxItems: 10, maxWaitingItems: Number.NaN }],
])('refuses a %s outside %s', (name, limits, options) => {
  expect(() => batch(options, vi.fn<() => void>())).toThrow(
    expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: `MQTT batch ${name} must be an integer from ${limits}` }),
  );
});

test('the messages of one turn form a batch, and the next batch fills while one runs', async () => {
  const { batches, store, finish } = sink();
  const { session, send, acknowledged } = await connect(batch({ maxItems: 8 }, store));
  send(publish(1), publish(2, 2), publish(3));
  await settle();
  expect(batches).toEqual([['1', '2', '3']]);
  send(publish(4));
  await settle();
  send(publish(5), publish(6));
  await settle();
  expect(batches).toHaveLength(1);
  expect(acknowledged()).toEqual([]);
  await finish();
  expect(acknowledged()).toEqual([1, 2, 3]);
  expect(batches).toEqual([
    ['1', '2', '3'],
    ['4', '5', '6'],
  ]);
  await finish();
  expect(acknowledged()).toEqual(range(1, 6));
  await session.disconnect();
});

test('a batch never holds more than maxItems, and the order stays', async () => {
  const { batches, store, finish } = sink();
  const { session, send, acknowledged } = await connect(batch({ maxItems: 3 }, store));
  send(...range(1, 8).map((id) => publish(id)));
  await settle();
  for (let done = 0; done < 3; done++) await finish();
  expect(batches).toEqual([
    ['1', '2', '3'],
    ['4', '5', '6'],
    ['7', '8'],
  ]);
  expect(acknowledged()).toEqual(range(1, 8));
  await session.disconnect();
});

test('maxWaitMs counts from the oldest message, and a full batch does not wait', async () => {
  const { batches, store, finish } = sink();
  const { session, send } = await connect(batch({ maxItems: 3, maxWaitMs: 100 }, store));
  send(publish(1));
  await settle();
  await vi.advanceTimersByTimeAsync(60);
  send(publish(2));
  await settle();
  await vi.advanceTimersByTimeAsync(39);
  expect(batches).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(batches).toEqual([['1', '2']]);
  await finish();
  send(publish(3), publish(4), publish(5));
  await settle();
  expect(batches.at(-1)).toEqual(['3', '4', '5']);
  await finish();
  await session.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('a batch whose wait ended during another batch starts right after it', async () => {
  const { batches, store, finish } = sink();
  const { session, send } = await connect(batch({ maxItems: 2, maxWaitMs: 100 }, store));
  send(publish(1), publish(2), publish(3));
  await settle();
  await vi.advanceTimersByTimeAsync(500);
  send(publish(4));
  await settle();
  expect(batches).toEqual([['1', '2']]);
  await finish();
  expect(batches).toEqual([
    ['1', '2'],
    ['3', '4'],
  ]);
  await finish();
  await session.disconnect();
});

test('a handler can change or transfer the bytes of one message without an effect on the others', async () => {
  const seen: string[] = [];
  const { peer, session, acknowledged } = await connect(
    batch({ maxItems: 3 }, ([first, second, third]) => {
      first?.payload.fill(0);
      if (second !== undefined) structuredClone(second.payload, { transfer: [second.payload.buffer] });
      seen.push(decoder.decode(third?.payload));
    }),
  );
  const chunk = [1, 2, 3].flatMap((id) => [0x32, 8, 0, 2, 0x69, 0x6e, 0, id, 0, 0x30 + id]);
  peer.connection(0).deliverBytes(chunk);
  await settle();
  expect(seen).toEqual(['3']);
  expect(acknowledged()).toEqual([1, 2, 3]);
  await session.disconnect();
});

test('serial delivery gives each QoS 1 message a batch of its own', async () => {
  const { batches, store, finish } = sink();
  const { session, send } = await connect(batch({ maxItems: 8 }, store), {});
  send(publish(1), publish(2));
  await settle();
  await finish();
  await finish();
  expect(batches).toEqual([['1'], ['2']]);
  await session.disconnect();
});

const failure = new Error('database');

test.each<[string, BatchHandler]>([
  [
    'throws',
    () => {
      throw failure;
    },
  ],
  [
    'rejects',
    async () => {
      await settle();
      throw failure;
    },
  ],
])('a handler that %s fails every waiting batch, and none is acknowledged', async (_, handler) => {
  const calls = vi.fn<BatchHandler>(handler);
  const { send, ends, acknowledged } = await connect(batch({ maxItems: 2 }, calls));
  send(...range(1, 5).map((id) => publish(id)));
  await settle();
  await settle();
  expect(calls).toHaveBeenCalledTimes(1);
  expect(acknowledged()).toEqual([]);
  expect(ends).toEqual([expect.objectContaining({ error: failure })]);
  await vi.advanceTimersByTimeAsync(1);
  expect(vi.getTimerCount()).toBe(0);
});

test.each([1, 2] as const)('a batch before the failed one frees no place for a later message at QoS %i', async (qos) => {
  const calls: (number | undefined)[][] = [];
  const handler = batch({ maxItems: 2 }, (messages) => {
    calls.push(messages.map((message) => (message.qos === 0 ? undefined : message.messageId)));
    if (calls.length === 2) throw failure;
  });
  const { send, ends } = await connect(handler, { delivery: parallel(4) });
  send(...range(1, 6).map((id) => publish(id, qos)));
  await settle();
  await settle();
  expect(calls).toEqual([
    [1, 2],
    [3, 4],
  ]);
  expect(ends).toEqual([expect.objectContaining({ error: failure })]);
});

test.each([0, 50])('a failure with maxWaitMs %i leaves no timer and the handler takes new messages', async (maxWaitMs) => {
  const { batches, store, finish } = sink();
  const handler = batch({ maxItems: 2, maxWaitMs }, store);
  const first = await connect(handler);
  first.send(publish(1), publish(2), publish(3));
  await settle();
  await finish(new Error('database'));
  expect(first.ends).toHaveLength(1);
  await vi.advanceTimersByTimeAsync(1);
  expect(vi.getTimerCount()).toBe(0);
  const second = await connect(handler);
  second.send(publish(1), publish(2));
  await settle();
  await vi.advanceTimersByTimeAsync(maxWaitMs);
  expect(batches).toEqual([
    ['1', '2'],
    ['1', '2'],
  ]);
  await finish();
  expect(second.acknowledged()).toEqual([1, 2]);
  await second.session.disconnect();
});

test('a burst at QoS 0 ends the session at maxWaitingItems, before a batch can start', async () => {
  const { send, ends } = await connect(batch({ maxItems: 2, maxWaitingItems: 4 }, sink().store));
  send(...range(1, 5).map((id) => publish(id, 0)));
  await settle();
  expect(ends).toMatchObject([{ error: { code: 'ERR_MQTT_RECEIVE_LIMIT' } }]);
});

test('the messages of a running batch do not count toward maxWaitingItems', async () => {
  const { batches, store } = sink();
  const { send, ends } = await connect(batch({ maxItems: 2, maxWaitingItems: 4 }, store));
  send(...range(1, 4).map((id) => publish(id, 0)));
  await settle();
  send(publish(5, 0), publish(6, 0));
  await settle();
  expect(ends).toEqual([]);
  send(publish(7, 0));
  await settle();
  expect(batches).toEqual([['1', '2']]);
  expect(ends).toMatchObject([{ error: { code: 'ERR_MQTT_RECEIVE_LIMIT' } }]);
});

test('a batch that hangs keeps the queue bounded over reconnects, and the client goes on after it', async () => {
  const { batches, store, finish } = sink();
  const peer = exchangeBroker();
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    {
      clientId: 'b',
      delivery: parallel(4),
      handlerTimeoutMs: 1000,
      onMessage: batch({ maxItems: 2, maxWaitingItems: 4 }, store),
    },
    { initialDelayMs: 0 },
  );
  const deliverTwo = async (): Promise<ExchangeConnection> => {
    await vi.advanceTimersByTimeAsync(1);
    await client.session();
    const wire = peer.connection(peer.connections.length - 1);
    wire.deliver(publish(1));
    wire.deliver(publish(2));
    await settle();
    return wire;
  };
  for (let round = 0; round < 5; round++) {
    await deliverTwo();
    await vi.advanceTimersByTimeAsync(1000);
  }
  // The queue took the messages of three connections. The later ones ended at the limit, and the client still retries.
  expect(batches).toEqual([['1', '2']]);
  for (let done = 0; done < 3; done++) await finish();
  expect(batches).toHaveLength(3);
  const last = await deliverTwo();
  await finish();
  expect(acknowledgments(last)).toEqual([1, 2]);
  await client.disconnect();
});

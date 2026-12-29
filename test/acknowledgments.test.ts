import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { joinAcknowledgments } from '../src/acknowledgments.js';
import type { ByteWriter } from '../src/byteTransport.js';
import { parallel } from '../src/delivery.js';
import { encodePacket } from '../src/codec.js';
import { createTransportClient, type ByteClientOptions, type ClientDiagnostic, type SessionEnd } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { durableSession } from './experiments/durable-session.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript, type ReadPacket } from './experiments/exchange-broker.js';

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
  return {
    session,
    connection: peer.connection(0),
    sent: () => peer.sent(0),
    releaseWrites: peer.releaseWrites,
    ends,
  };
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
    for (let writes = 0; writes < 10; writes++) await settle();
    expect(handled).toBe(many.length);
    // A broker can limit the length of a WebSocket message, so a joined write has at most 16 KiB.
    expect(Math.max(...connection.frames.map(({ length }) => length))).toBeLessThanOrEqual(16_384);
    expect(connection.frames.flat()).toEqual(puback(...many));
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
  buffered = 33;
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(connection.frames).toEqual([puback(1), puback(2), puback(3)]);
});

/** With 33 bytes buffered this budget has room for one PUBACK and a DISCONNECT behind it. */
const narrow = { onMessage: () => {}, maxBufferedBytes: 40, reservedControlBytes: 10 };
const holdFirst = ({ cmd, messageId }: ReadPacket) => cmd === 'puback' && messageId === 1;

function qosTwo(messageId: number, dup = false): Delivery {
  return { cmd: 'publish', topic: 'reading', payload: 'x', qos: 2, messageId, dup };
}

test.each([undefined, parallel(2)])(
  'an acknowledgment that did not fit keeps its place in the Receive Maximum',
  async (delivery) => {
    let buffered = 0;
    const { connection, session, sent, ends, releaseWrites } = await receiver(
      { ...narrow, delivery, receiveMaximum: 3 },
      { buffered: () => buffered, hold: holdFirst },
    );
    buffered = 33;
    connection.deliverBytes(chunk([1, 2, 3]));
    await settle();
    expect(sent()).toEqual(['puback 1']);
    expect(session.status().receiving.receiveMaximumUsed).toBe(2);
    connection.deliverBytes(chunk([4, 5]));
    await settle();
    expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 } }]);
    releaseWrites();
    await settle();
    expect(sent()).toEqual(['puback 1', 'puback 2', 'puback 3', 'puback 4', 'disconnect']);
  },
);

test('no acknowledgment follows DISCONNECT when a group was written in parts', async () => {
  let buffered = 0;
  const { connection, session, sent, releaseWrites } = await receiver(narrow, {
    buffered: () => buffered,
    hold: (packet) => holdFirst(packet) || packet.cmd === 'disconnect',
  });
  buffered = 33;
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  const closing = session.disconnect();
  await settle();
  expect(sent()).toEqual(['puback 1', 'puback 2', 'puback 3', 'disconnect']);
  releaseWrites();
  await closing;
  await settle();
  expect(sent().at(-1)).toBe('disconnect');
});

test.each([10, 11])('the last write leaves room for DISCONNECT after %i messages', async (count) => {
  let closing: Promise<void> | undefined;
  let buffered = 0;
  const { connection, session, sent } = await receiver(
    {
      ...narrow,
      receiveMaximum: 12,
      onMessage({ messageId }) {
        if (messageId === count) closing = session.disconnect();
      },
    },
    {
      buffered: () => buffered,
      answer({ cmd }) {
        if (cmd === 'puback') buffered += 4;
        return undefined;
      },
    },
  );
  connection.deliverBytes(chunk(Array.from({ length: count }, (_, index) => index + 1)));
  await settle();
  // Ten PUBACKs take the whole budget of 40 bytes. The broker sends the messages without one again.
  await closing;
  expect(sent()).toEqual([...Array.from({ length: 9 }, (_, index) => `puback ${String(index + 1)}`), 'disconnect']);
});

test('disconnect() during the read of the write budget keeps the room for DISCONNECT', async () => {
  let buffered = 0;
  let deliver: (() => void) | undefined;
  const closing: Promise<void>[] = [];
  const { connection, session, sent } = await receiver(
    {
      ...narrow,
      onMessage({ messageId }) {
        if (messageId === 2) closing.push(session.disconnect());
      },
    },
    {
      buffered() {
        const next = deliver;
        deliver = undefined;
        next?.();
        return buffered;
      },
    },
  );
  buffered = 36;
  deliver = () => {
    connection.deliverBytes(chunk([2]));
  };
  connection.deliverBytes(chunk([1]));
  await settle();
  await expect(Promise.all(closing)).resolves.toHaveLength(1);
  expect(sent()).toEqual(['disconnect']);
});

test('the room for DISCONNECT counts the overhead of its own frame', async () => {
  // Each frame has a header of one byte and pads its payload to eight, so a PUBACK and a DISCONNECT take 18 bytes.
  const peer = exchangeBroker();
  let buffered = 0;
  const session = await createTransportClient(
    {
      name: 'Padded broker',
      async open(inbound, context) {
        const writer = await peer.transport.open(inbound, context);
        return {
          get bufferedBytes() {
            return buffered;
          },
          frameOverhead: (length) => 1 + Math.ceil(length / 8) * 8 - length,
          write: writer.write.bind(writer),
          close: writer.close.bind(writer),
        };
      },
    },
    { clientId: 'reader', keepAlive: 0, onMessage: () => {}, maxBufferedBytes: 40, reservedControlBytes: 10 },
  ).connect();
  buffered = 23;
  peer.connection(0).deliverBytes(chunk([1]));
  await session.disconnect();
  expect(peer.sent(0)).toEqual(['disconnect']);
});

test('an acknowledgment without room ends the session before a later one can pass it', async () => {
  let buffered = 0;
  const { connection, session, sent, ends } = await receiver(narrow, { buffered: () => buffered });
  buffered = 37;
  connection.deliverBytes(chunk([1, 2, 3]));
  await Promise.resolve();
  buffered = 0;
  await expect(session.disconnect()).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(ends).toMatchObject([{ kind: 'error', error: { message: 'Exchange broker write budget exceeded' } }]);
  // The buffer drained before the transport closed, so all three still leave in order.
  expect(sent()).toEqual(['puback 1', 'puback 2', 'puback 3']);
});

test('the acknowledgments of the last write leave the Receive Maximum', async () => {
  const { connection, session, releaseWrites } = await receiver(narrow, {
    hold: (packet) => holdFirst(packet) || packet.cmd === 'disconnect',
  });
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliverBytes(chunk([2, 3]));
  await settle();
  const closing = session.disconnect();
  await settle();
  expect(session.status().receiving.receiveMaximumUsed).toBe(0);
  releaseWrites();
  await closing;
});

test('a message that arrives while the client reads the write budget keeps its acknowledgment', async () => {
  let buffered = 0;
  let deliver: (() => void) | undefined;
  const { connection, session, sent } = await receiver(narrow, {
    buffered() {
      const next = deliver;
      deliver = undefined;
      next?.();
      return buffered;
    },
  });
  buffered = 33;
  deliver = () => {
    connection.deliverBytes(chunk([4]));
  };
  connection.deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(sent()).toEqual(['puback 1', 'puback 2', 'puback 3', 'puback 4']);
  expect(session.status().receiving.receiveMaximumUsed).toBe(0);
});

test.each(['while the client reads the write budget', 'after the first part of a group'])(
  'an abort %s ends the session once',
  async (moment) => {
    const controller = new AbortController();
    const reads = moment.startsWith('while');
    let buffered = 0;
    let armed = false;
    const { connection, ends } = await receiver(
      {
        ...narrow,
        signal: controller.signal,
        onDiagnostic(event) {
          if (!reads && event.kind === 'packet' && event.command === 'puback') controller.abort(new Error('stopped'));
        },
      },
      {
        buffered() {
          if (armed && reads) controller.abort(new Error('stopped'));
          return buffered;
        },
      },
    );
    buffered = 33;
    armed = true;
    connection.deliverBytes(chunk([1, 2, 3]));
    await settle();
    expect(ends).toMatchObject([{ kind: 'error', error: { message: 'stopped' } }]);
    expect(connection.closes).toEqual([true]);
    expect(connection.frames).toEqual(reads ? [] : [puback(1)]);
  },
);

test('a transport that throws from the last write is still closed', async () => {
  const peer = exchangeBroker();
  const write = vi.fn<ByteWriter['write']>();
  await createTransportClient(
    {
      name: 'Throwing broker',
      async open(inbound, context) {
        const writer = await peer.transport.open(inbound, context);
        write.mockImplementation(writer.write.bind(writer));
        return { bufferedBytes: 0, write, close: writer.close.bind(writer) };
      },
    },
    {
      clientId: 'reader',
      keepAlive: 0,
      onMessage({ messageId }) {
        if (messageId === 2) throw new Error('handler failed');
      },
    },
  ).connect();
  write.mockImplementation(() => {
    throw new Error('write failed');
  });
  peer.connection(0).deliverBytes(chunk([1, 2]));
  await settle();
  expect(write).toHaveBeenCalledTimes(2);
  expect(peer.connection(0).closes).toEqual([true]);
});

test('no acknowledgment passes a refusal that does not fit', async () => {
  let buffered = 0;
  const { connection, session, sent, ends } = await receiver(
    { maxBufferedBytes: 40, reservedControlBytes: 10 },
    { buffered: () => buffered },
  );
  await session.subscribe('handled', { qos: 1, onMessage: () => {} });
  buffered = 36;
  connection.deliverBytes([...chunk([1], 'other'), ...chunk([2], 'handled')]);
  await settle();
  expect(sent()).toEqual(['subscribe']);
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TRANSPORT' } }]);
});

test('slow handlers behind a pending write wait until their own acknowledgments are written', async () => {
  const written: string[][] = [];
  const { connection, sent, releaseWrites } = await receiver(
    {
      onMessage() {
        written.push(sent());
        vi.advanceTimersByTime(3);
      },
    },
    { hold: holdFirst },
  );
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliverBytes(chunk([2, 3, 4]));
  await settle();
  expect(written).toHaveLength(3);
  releaseWrites();
  await settle();
  expect(written[3]).toEqual(['puback 1', 'puback 2', 'puback 3']);
  expect(sent().at(-1)).toBe('puback 4');
});

test('a repeated PUBREC waits for the acknowledgments before it', async () => {
  const { connection, sent, releaseWrites } = await receiver({ onMessage: () => {}, delivery: parallel(2) }, { hold: holdFirst });
  connection.deliver(qosTwo(5));
  await settle();
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliverBytes(chunk([2]));
  connection.deliver(qosTwo(5, true));
  await settle();
  expect(sent()).toEqual(['pubrec 5', 'puback 1']);
  releaseWrites();
  await settle();
  expect(sent()).toEqual(['pubrec 5', 'puback 1', 'puback 2', 'pubrec 5']);
});

test('a PUBREL that arrives while a repeated PUBREC waits takes its place', async () => {
  const { connection, sent, releaseWrites } = await receiver({ onMessage: () => {}, delivery: parallel(2) }, { hold: holdFirst });
  connection.deliver(qosTwo(5));
  await settle();
  connection.deliverBytes(chunk([1]));
  connection.deliver(qosTwo(5, true));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 5, reasonCode: 0 });
  await settle();
  releaseWrites();
  await settle();
  expect(sent()).toEqual(['pubrec 5', 'puback 1', 'pubcomp 5']);
});

test.each([undefined, parallel(2)])('a QoS 2 delivery becomes durable while a PUBACK write is pending', async (delivery) => {
  const store = durableSession({ mode: 'grouped' });
  const calls: number[] = [];
  const { connection, sent, releaseWrites } = await receiver(
    {
      delivery,
      sessionState: store.binding.state,
      sessionExpiryInterval: 60,
      onMessage: ({ messageId = 0 }) => {
        calls.push(messageId);
      },
    },
    { hold: holdFirst },
  );
  connection.deliverBytes(chunk([1]));
  await settle();
  connection.deliver(qosTwo(2));
  await settle();
  await store.idle();
  expect(calls).toEqual([1, 2]);
  expect(sent()).toEqual(['puback 1']);
  // A process that ended here would find the delivery and not call the handler again.
  expect(store.durable()).toContain('delivered 2');
  releaseWrites();
  await settle();
  await store.idle();
  await settle();
  expect(sent()).toEqual(['puback 1', 'pubrec 2']);
});

test.each<[submitted: number, written: number, ping: number]>([
  [100, 650, 1250],
  [600, 900, 750],
])(
  'Keep Alive counts from the end of the PUBACK write: submitted at %d ms, written at %d ms, PINGREQ at %d ms',
  async (submitted, written, ping) => {
    for (const onDiagnostic of [undefined, () => {}]) {
      const { connection, releaseWrites } = await receiver(
        { keepAlive: 1, timeoutMs: 3000, onMessage: () => {}, ...(onDiagnostic === undefined ? {} : { onDiagnostic }) },
        { hold: ({ cmd }) => cmd === 'puback' },
      );
      const start = performance.now();
      let pingedAt: number | undefined;
      const reach = async (time: number) => {
        while (performance.now() - start < time) {
          await vi.advanceTimersByTimeAsync(50);
          if (connection.frames.some(([type]) => type === 0xc0)) pingedAt ??= performance.now() - start;
        }
      };
      await reach(submitted);
      connection.deliverBytes(chunk([1]));
      await reach(written);
      expect(connection.frames).toContainEqual(puback(1));
      releaseWrites();
      await reach(1500);
      expect(pingedAt).toBe(ping);
      connection.end();
    }
  },
);

test('a failed write lets the packets that wait for it go on, and nothing follows it', async () => {
  const events: string[] = [];
  const failure = new Error('write failed');
  let writes = 0;
  const acknowledgments = joinAcknowledgments({
    busy: () => false,
    room: (entries) => entries.length,
    async write() {
      writes += 1;
      await Promise.reject(failure);
    },
    wrote() {
      events.push('written');
    },
    resume: () => {},
    fail(reason) {
      events.push(String(reason));
    },
  });
  acknowledgments.add(1);
  void acknowledgments.written()?.then(() => events.push('continued'));
  await settle();
  expect(events).toEqual(['Error: write failed', 'continued']);
  acknowledgments.add(2);
  await settle();
  expect(writes).toBe(1);
  expect(acknowledgments.written()).toBeUndefined();
});

test('an abort from onDiagnostic lets no acknowledgment follow the forced close', async () => {
  const controller = new AbortController();
  const events: string[] = [];
  const peer = exchangeBroker();
  await createTransportClient(
    {
      name: 'Observed broker',
      async open(inbound, context) {
        const writer = await peer.transport.open(inbound, context);
        return {
          bufferedBytes: 0,
          async write(bytes) {
            events.push('write ' + String(bytes[0]));
            await writer.write(bytes);
          },
          async close(force) {
            events.push('close');
            await writer.close(force);
          },
        };
      },
    },
    {
      clientId: 'reader',
      keepAlive: 0,
      signal: controller.signal,
      onMessage: () => {},
      onDiagnostic(event) {
        if (event.kind === 'packet' && event.command === 'puback') controller.abort();
      },
    },
  ).connect();
  peer.connection(0).deliverBytes(chunk([1, 2, 3]));
  await settle();
  expect(events).toEqual(['write 16', 'write 64', 'close']);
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
  expect(connection.frames).toEqual([[...puback(1), 0x40, 3, 0, 2, 0x83, ...puback(3)]]);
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
  expect(connection.frames).toEqual([puback(1, 2)]);
});

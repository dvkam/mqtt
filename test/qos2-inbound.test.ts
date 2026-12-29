import { expect, test, vi } from 'vitest';
import { createTransportClient, type ByteClientOptions, type SessionEnd } from '../src/portableClient.js';
import { exchangeBroker, settle, type Delivery, type ExchangeScript } from './experiments/exchange-broker.js';

/** A QoS 2 PUBLISH of 'hi' to topic 'a' with Packet Identifier 7. */
function publishBytes(dup: boolean): number[] {
  return [dup ? 0x3c : 0x34, 8, 0, 1, 0x61, 0, 7, 0, 0x68, 0x69];
}

function publication(messageId: number, qos: 1 | 2 = 2, dup = false): Delivery {
  return { cmd: 'publish', topic: 'a', payload: 'hi', qos, messageId, dup };
}

/** The PUBACK, PUBREC, PUBREL, PUBCOMP and DISCONNECT frames among the frames the client wrote. */
function answers(frames: readonly (readonly number[])[]): (readonly number[])[] {
  return frames.filter((frame) => {
    const type = (frame[0] ?? 0) >> 4;
    return (type >= 4 && type <= 7) || type === 14;
  });
}

type Handlers = Readonly<Pick<ByteClientOptions, 'onMessage' | 'handlerTimeoutMs'>>;

function gate() {
  let release: () => void = () => {};
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { release, promise };
}

async function receiver(script: Readonly<ExchangeScript> = {}, options: Handlers = {}) {
  const peer = exchangeBroker(script);
  const delivered: (number | undefined)[] = [];
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    // One place in the Receive Maximum, so each test shows when a publication takes it and gives it back.
    receiveMaximum: 1,
    onMessage(message: Readonly<{ messageId?: number }>) {
      delivered.push(message.messageId);
    },
    onSessionEnd(event) {
      ends.push(event);
    },
    ...options,
  }).connect();
  return { session, connection: peer.connection(0), delivered, ends, releaseWrites: peer.releaseWrites };
}

test('a duplicate QoS 2 PUBLISH gets PUBREC again and reaches the handler once', async () => {
  const peer = exchangeBroker();
  const delivered: string[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'receiver',
    onMessage(message: Readonly<{ topic: string; messageId?: number; qos: number; dup: boolean; payload: ArrayLike<number> }>) {
      const text = String.fromCharCode(...Array.from(message.payload));
      delivered.push([message.topic, message.messageId, message.qos, message.dup, text].join(' '));
    },
  }).connect();
  await session.subscribe('a', { qos: 2 });
  const connection = peer.connection(0);
  connection.deliverBytes(publishBytes(false));
  await settle();
  expect(delivered).toEqual(['a 7 2 false hi']);
  expect(connection.frames.slice(1)).toEqual([[0x50, 2, 0, 7]]);
  connection.deliverBytes(publishBytes(true));
  await settle();
  connection.deliverBytes(publishBytes(false));
  await settle();
  expect(connection.frames.slice(1)).toEqual([
    [0x50, 2, 0, 7],
    [0x50, 2, 0, 7],
    [0x50, 2, 0, 7],
  ]);
  // PUBREL for Packet Identifier 7 gets PUBCOMP in its shortest form.
  connection.deliverBytes([0x62, 2, 0, 7]);
  await settle();
  expect(connection.frames.slice(4)).toEqual([[0x70, 2, 0, 7]]);
  expect(delivered).toEqual(['a 7 2 false hi']);
  await session.disconnect();
});

test('a second PUBREL gets PUBCOMP with reason 0x92, and the identifier then names a new message', async () => {
  const { session, connection, delivered } = await receiver();
  connection.deliver(publication(7));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x70, 3, 0, 7, 0x92],
  ]);
  expect(delivered).toEqual([7]);
  // MQTT-4.3.3-12: after PUBCOMP a PUBLISH with the same Packet Identifier is a new Application Message.
  connection.deliver(publication(7));
  await settle();
  expect(delivered).toEqual([7, 7]);
  expect(answers(connection.frames).at(-1)).toEqual([0x50, 2, 0, 7]);
  await session.disconnect();
});

test('a PUBREL for an unknown Packet Identifier gets PUBCOMP with reason 0x92 and delivers nothing', async () => {
  const { session, connection, delivered } = await receiver();
  connection.deliver({ cmd: 'pubrel', messageId: 9, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([[0x70, 3, 0, 9, 0x92]]);
  expect(delivered).toEqual([]);
  await session.ping();
  await session.disconnect();
});

test('a broker Maximum Packet Size of 4 gets the PUBCOMP for an unknown PUBREL without a reason code', async () => {
  const { session, connection } = await receiver({ connack: () => ({ maximumPacketSize: 4 }) });
  connection.deliver({ cmd: 'pubrel', messageId: 9, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([[0x70, 2, 0, 9]]);
  await session.disconnect();
});

test('a broker Maximum Packet Size of 4 also limits the answer to a PUBREL in the chunk of the CONNACK', async () => {
  const { session, connection } = await receiver({
    connack: () => ({ maximumPacketSize: 4 }),
    answer: ({ cmd }) => (cmd === 'connect' ? [{ cmd: 'pubrel', messageId: 9, reasonCode: 0 }] : undefined),
  });
  await settle();
  expect(answers(connection.frames)).toEqual([[0x70, 2, 0, 9]]);
  await session.disconnect();
});

test('PUBREC follows the handler, and a duplicate PUBLISH while it runs starts no second delivery', async () => {
  const handler = gate();
  let calls = 0;
  const { session, connection } = await receiver(
    {},
    {
      async onMessage() {
        calls++;
        await handler.promise;
      },
    },
  );
  connection.deliver(publication(7));
  await settle();
  connection.deliver(publication(7, 2, true));
  await settle();
  expect(calls).toBe(1);
  expect(answers(connection.frames)).toEqual([]);
  // Control packets do not wait for the handler.
  await session.ping();
  handler.release();
  await settle();
  expect(calls).toBe(1);
  expect(answers(connection.frames)).toEqual([[0x50, 2, 0, 7]]);
  await session.disconnect();
});

test('a handler that changes messageId does not change the PUBREC', async () => {
  const { session, connection } = await receiver(
    {},
    {
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function writes to `message` (Cannot assign to 'messageId' because it is a read-only property), and the rule accepts no parameter that is written, so the code would have to copy the value first. `QosTwoMessage` is declared in `src/session.ts`.
      onMessage(message) {
        if (message.qos === 2) message.messageId = 99;
      },
    },
  );
  connection.deliver(publication(7));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
  ]);
  await session.disconnect();
});

test('a handler that throws ends the session without PUBREC', async () => {
  const failure = new Error('store failed');
  const { session, connection, ends } = await receiver(
    {},
    {
      onMessage() {
        throw failure;
      },
    },
  );
  connection.deliver(publication(7));
  await settle();
  expect(answers(connection.frames)).toEqual([]);
  expect(ends).toEqual([{ kind: 'error', error: failure }]);
  await expect(session.ping()).rejects.toBe(failure);
});

test('a handler that outlasts handlerTimeoutMs ends the session without PUBREC and without DISCONNECT', async () => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
  try {
    const { promise } = gate();
    const { connection, delivered, ends } = await receiver(
      {},
      {
        handlerTimeoutMs: 50,
        async onMessage({ messageId }: Readonly<{ messageId?: number }>) {
          delivered.push(messageId);
          await promise;
        },
      },
    );
    connection.deliver(publication(7));
    await vi.advanceTimersByTimeAsync(49);
    expect(ends).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TIMEOUT' } }]);
    expect(delivered).toEqual([7]);
    // The transport closes without DISCONNECT, so the broker publishes the Will.
    expect(connection.frames).toEqual([]);
  } finally {
    vi.useRealTimers();
  }
});

test('a PUBREL that arrives while the handler runs is a protocol error with reason 0x82', async () => {
  const handler = gate();
  const { session, connection } = await receiver(
    {},
    {
      async onMessage() {
        await handler.promise;
      },
    },
  );
  connection.deliver(publication(7));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([[0xe0, 1, 0x82]]);
  await expect(session.ping()).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    reasonCode: 0x82,
    message: 'MQTT PUBREL arrived before PUBREC',
  });
  handler.release();
  await settle();
  expect(answers(connection.frames)).toEqual([[0xe0, 1, 0x82]]);
});

test('a transport that answers from inside its write call completes inbound QoS 2 exchanges', async () => {
  const { session, connection, delivered } = await receiver({
    immediate: true,
    answer(packet) {
      if (packet.cmd === 'pubrec' && packet.messageId !== undefined)
        return [{ cmd: 'pubrel', messageId: packet.messageId, reasonCode: 0 }];
      return packet.cmd === 'pubcomp' && packet.messageId === 7 ? [publication(8)] : undefined;
    },
  });
  connection.deliver(publication(7));
  await settle();
  expect(delivered).toEqual([7, 8]);
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x50, 2, 0, 8],
    [0x70, 2, 0, 8],
  ]);
  await session.ping();
  await session.disconnect();
});

test('a client with onMessage sends its Receive Maximum', async () => {
  const { session, connection } = await receiver();
  expect(connection.packets[0]).toMatchObject({ cmd: 'connect', receiveMaximum: 1 });
  await session.disconnect();
});

test.each([1, 2] as const)(
  'a QoS %i PUBLISH while a QoS 2 publication waits for PUBREL exceeds the Receive Maximum',
  async (qos) => {
    const { session, connection, delivered, ends } = await receiver();
    connection.deliver(publication(7));
    await settle();
    connection.deliver(publication(8, qos));
    await settle();
    expect(delivered).toEqual([7]);
    expect(answers(connection.frames)).toEqual([
      [0x50, 2, 0, 7],
      [0xe0, 1, 0x93],
    ]);
    expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 } }]);
    await expect(session.ping()).rejects.toMatchObject({ message: 'MQTT Receive Maximum exceeded' });
  },
);

test('PUBCOMP frees the receive slot, and one next PUBLISH may arrive while the PUBCOMP write is pending', async () => {
  const { session, connection, delivered, releaseWrites } = await receiver({
    hold: (packet) => packet.cmd === 'pubcomp' && packet.messageId === 7,
  });
  connection.deliver(publication(7));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  connection.deliver(publication(8));
  await settle();
  expect(delivered).toEqual([7]);
  releaseWrites();
  await settle();
  expect(delivered).toEqual([7, 8]);
  connection.deliver({ cmd: 'pubrel', messageId: 8, reasonCode: 0 });
  await settle();
  connection.deliver(publication(9, 1));
  await settle();
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x50, 2, 0, 8],
    [0x70, 2, 0, 8],
    [0x40, 2, 0, 9],
  ]);
  await session.disconnect();
});

test('a second PUBLISH while the PUBCOMP write is pending exceeds the Receive Maximum', async () => {
  const { session, connection, delivered } = await receiver({ hold: (packet) => packet.cmd === 'pubcomp' });
  connection.deliver(publication(7));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  connection.deliver(publication(8));
  connection.deliver(publication(9));
  await settle();
  expect(delivered).toEqual([7]);
  await expect(session.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 });
});

test('a QoS 2 subscription without onMessage rejects before any write', async () => {
  const { session, connection } = await receiver({}, { onMessage: undefined });
  await expect(session.subscribe('a', { qos: 2 })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    fatal: false,
    message: 'QoS 2 subscription requires onMessage in the client options',
  });
  expect(connection.frames).toEqual([]);
  await session.disconnect();
});

test.each([0, 1, 2] as const)('a QoS 2 subscription reports granted QoS %i', async (granted) => {
  const { session, connection } = await receiver({ suback: () => granted });
  await expect(session.subscribe('a', { qos: 2 })).resolves.toEqual({ grantedQos: granted, reasonCode: granted });
  expect(connection.packets[1]).toMatchObject({ cmd: 'subscribe', topics: ['a'], qos: 2 });
  expect(connection.frames[0]).toEqual([0x82, 7, 0, 1, 0, 0, 1, 0x61, 2]);
  await session.disconnect();
});

test('a QoS 2 subscription delivers publications of every QoS to onMessage', async () => {
  const seen: string[] = [];
  const { session, connection } = await receiver(
    {},
    {
      onMessage({ qos, messageId }: Readonly<{ qos: number; messageId?: number }>) {
        seen.push(`${String(qos)} ${String(messageId)}`);
      },
    },
  );
  await session.subscribe('a', { qos: 2 });
  connection.deliver({ cmd: 'publish', topic: 'a', payload: 'hi' });
  connection.deliver(publication(3, 1));
  await settle();
  connection.deliver(publication(4));
  await settle();
  expect(seen).toEqual(['0 undefined', '1 3', '2 4']);
  expect(answers(connection.frames)).toEqual([
    [0x40, 2, 0, 3],
    [0x50, 2, 0, 4],
  ]);
  await session.disconnect();
});

test('a release received before the DISCONNECT write still gets a PUBCOMP', async () => {
  const { session, connection } = await receiver();
  connection.deliver(publication(7));
  await settle();
  const closing = session.disconnect();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  connection.deliver({ cmd: 'pubrel', messageId: 9, reasonCode: 0 });
  await closing;
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x70, 3, 0, 9, 0x92],
    [0xe0, 0],
  ]);
});

test('disconnect() can finish before the handler, which then sends no PUBREC', async () => {
  const handler = gate();
  const { session, connection } = await receiver(
    {},
    {
      async onMessage() {
        await handler.promise;
      },
    },
  );
  connection.deliver(publication(7));
  await settle();
  await session.disconnect();
  handler.release();
  await settle();
  expect(answers(connection.frames)).toEqual([[0xe0, 0]]);
});

test('a QoS 2 PUBLISH before CONNACK ends the connection attempt', async () => {
  const peer = exchangeBroker({ early: publishBytes(false) });
  const connecting = createTransportClient(peer.transport, {
    clientId: 'receiver',
    onMessage() {},
  }).connect();
  await expect(connecting).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    reasonCode: 0x82,
    message: 'MQTT PUBLISH arrived before CONNACK',
  });
});

test.each([1, 2] as const)('a QoS %i handler can finish during the drain without starting another delivery', async (qos) => {
  const peer = exchangeBroker();
  const gate = Promise.withResolvers<void>();
  const onMessage = vi.fn<() => Promise<void>>(async () => gate.promise);
  const session = await createTransportClient(peer.transport, { clientId: 'c', onMessage }).connect();
  const connection = peer.connection(0);
  const sending = session.publish('out', 'x', { qos: 1 });
  await settle();
  connection.deliver(publication(7, qos));
  connection.deliver(publication(8));
  const closing = session.disconnect();
  await settle();
  connection.deliver(publication(9, 1));
  connection.deliver(publication(10));
  gate.resolve();
  await settle();
  connection.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([closing, sending]);
  expect(onMessage).toHaveBeenCalledTimes(1);
  expect(answers(connection.frames)).toEqual([
    [qos === 1 ? 0x40 : 0x50, 2, 0, 7],
    [0xe0, 0],
  ]);
});

test('a drain answers a duplicate, a release and an unexpected successful PUBREC until DISCONNECT', async () => {
  const { session, connection, delivered, releaseWrites } = await receiver({ hold: ({ cmd }) => cmd === 'disconnect' });
  const sending = session.publish('out', 'x', { qos: 1 });
  connection.deliver(publication(7));
  await settle();
  const closing = session.disconnect();
  await settle();
  connection.deliver(publication(7, 2, true));
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  connection.deliver({ cmd: 'pubrec', messageId: 8, reasonCode: 0 });
  connection.deliver({ cmd: 'pubrec', messageId: 9, reasonCode: 0x80 });
  await settle();
  connection.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  connection.deliver({ cmd: 'pubrec', messageId: 8, reasonCode: 0 });
  await settle();
  releaseWrites();
  await Promise.all([closing, sending]);
  expect(delivered).toEqual([7]);
  expect(answers(connection.frames)).toEqual([
    [0x50, 2, 0, 7],
    [0x50, 2, 0, 7],
    [0x70, 2, 0, 7],
    [0x62, 3, 0, 8, 0x92],
    [0xe0, 0],
  ]);
});

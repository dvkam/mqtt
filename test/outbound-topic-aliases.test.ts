import { parser, type IPublishPacket, type Packet } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { encodePacket, type BrokerPacket } from '../src/codec.js';
import { createTcpClient } from '../src/index.js';
import { createSessionState, createTransportClient, type ByteInbound, type ByteTransport } from '../src/portableClient.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { startTcpPacketPeer } from './experiments/tcp-packet-peer.js';
import { startWebSocketPacketPeer } from './experiments/websocket-packet-peer.js';

const topic = 'sites/example/sensor/temperature';
const other = 'sites/example/sensor/humidity';
type Publish = ReadonlyDeep<IPublishPacket>;
type Connack = Extract<BrokerPacket, { cmd: 'connack' }>;

function broker(
  connack: (index: number) => Readonly<Partial<Pick<Connack, 'topicAliasMaximum' | 'maximumPacketSize' | 'sessionPresent'>>>,
  acknowledge = (index: number) => index > 0,
  frameOverhead?: (length: number) => number,
) {
  const connections: {
    readonly publish: Publish[];
    readonly frames: ReadonlyBytes[];
    readonly packets: ReadonlyDeep<Packet>[];
    end(): void;
  }[] = [];
  let pendingWrite: (() => Promise<void>) | undefined;
  let syncThrow: (() => Error) | undefined;
  let asyncReject: (() => Error) | undefined;
  let onBufferedBytes: (() => void) | undefined;
  let buffered = 0;
  const transport: ByteTransport = {
    name: 'alias peer',
    async open(inbound: ByteInbound) {
      const index = connections.length;
      const captured: (typeof connections)[number] = {
        publish: [],
        frames: [],
        packets: [],
        end: () => {
          inbound.end();
        },
      };
      connections.push(captured);
      const decoder = parser({ protocolVersion: 5 });
      decoder.on('error', (error: Readonly<Error>) => {
        throw new Error(error.message);
      });
      decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
        captured.packets.push(packet);
        let response: Readonly<BrokerPacket> | undefined;
        switch (packet.cmd) {
          case 'connect':
            response = { cmd: 'connack', sessionPresent: false, reasonCode: 0, ...connack(index) };
            break;
          case 'publish':
            captured.publish.push(packet);
            if (!acknowledge(index) || packet.messageId === undefined) break;
            if (packet.qos === 1) response = { cmd: 'puback', messageId: packet.messageId, reasonCode: 0 };
            if (packet.qos === 2) response = { cmd: 'pubrec', messageId: packet.messageId, reasonCode: 0 };
            break;
          case 'pubrel':
            if (index > 0 && packet.messageId !== undefined) {
              response = { cmd: 'pubcomp', messageId: packet.messageId, reasonCode: 0 };
            }
            break;
          case 'auth':
          case 'connack':
          case 'disconnect':
          case 'pingreq':
          case 'pingresp':
          case 'puback':
          case 'pubcomp':
          case 'pubrec':
          case 'suback':
          case 'subscribe':
          case 'unsuback':
          case 'unsubscribe':
            break;
        }
        if (response !== undefined) inbound.bytes(encodePacket(response));
      });
      return Promise.resolve({
        frameOverhead,
        get bufferedBytes() {
          const callback = onBufferedBytes;
          onBufferedBytes = undefined;
          callback?.();
          return buffered;
        },
        // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. A test exercises synchronous throws from a custom ByteWriter.write, which an async method would convert into a rejected promise instead of throwing synchronously.
        write(bytes: ReadonlyBytes) {
          const isPublish = (bytes[0] ?? 0) >> 4 === 3;
          if (isPublish && syncThrow !== undefined) {
            const makeError = syncThrow;
            syncThrow = undefined;
            throw makeError();
          }
          if (isPublish && asyncReject !== undefined) {
            const makeError = asyncReject;
            asyncReject = undefined;
            return Promise.reject(makeError());
          }
          if (isPublish) captured.frames.push(bytes);
          decoder.parse(Buffer.from(bytes));
          if (isPublish && pendingWrite !== undefined) {
            const hold = pendingWrite;
            pendingWrite = undefined;
            return hold();
          }
          return Promise.resolve();
        },
        async close() {},
      });
    },
  };
  return {
    transport,
    connection(index: number) {
      const connection = connections[index];
      if (connection === undefined) throw new Error('Expected a connection');
      return connection;
    },
    holdWrite(hold: () => Promise<void>) {
      pendingWrite = hold;
    },
    failNextPublishSync(makeError: () => Error) {
      syncThrow = makeError;
    },
    /** The next PUBLISH write rejects later, and the writer keeps taking the writes that follow. */
    rejectNextPublish(makeError: () => Error) {
      asyncReject = makeError;
    },
    /** Run `callback` once, the next time the client reads `bufferedBytes`. */
    duringBufferedBytes(callback: () => void) {
      onBufferedBytes = callback;
    },
    bufferedBytes(bytes: number) {
      buffered = bytes;
    },
  };
}

function names(packets: readonly Publish[]) {
  return packets.map((packet) => [packet.topic, packet.properties?.topicAlias]);
}

/** The topic and payload of each PUBLISH as the broker resolves its Topic Alias (MQTT 5 section 3.3.2.3.4). */
function routed(packets: readonly Publish[]) {
  const aliases = new Map<number, string>();
  return packets.map((packet) => {
    const alias = packet.properties?.topicAlias;
    if (alias !== undefined && packet.topic !== '') aliases.set(alias, packet.topic);
    const name = packet.topic === '' && alias !== undefined ? aliases.get(alias) : packet.topic;
    return [name, packet.payload.toString()];
  });
}

test.each([
  { cap: undefined, max: 10, first: undefined, second: undefined, secondRepeat: [other, undefined] },
  { cap: 0, max: 10, first: undefined, second: undefined, secondRepeat: [other, undefined] },
  { cap: 4, max: undefined, first: undefined, second: undefined, secondRepeat: [other, undefined] },
  { cap: 4, max: 0, first: undefined, second: undefined, secondRepeat: [other, undefined] },
  { cap: 4, max: 1, first: 1, second: undefined, secondRepeat: [other, 1] },
  { cap: 1, max: 4, first: 1, second: undefined, secondRepeat: [other, 1] },
  { cap: 2, max: 4, first: 1, second: 2, secondRepeat: ['', 2] },
] as const)(
  'negotiates cap $cap against broker maximum $max without advertising inbound aliases',
  async ({ cap, max, first, second, secondRepeat }) => {
    const peer = broker(() => ({ topicAliasMaximum: max }));
    const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: cap }).connect();
    for (const name of ['a/b', 'a/b', topic, other, topic, other]) await client.publish(name, 'payload');
    const { packets, publish } = peer.connection(0);
    const connect = packets[0];
    expect(connect?.cmd).toBe('connect');
    if (connect?.cmd !== 'connect') throw new Error('Expected CONNECT');
    expect(connect.properties?.topicAliasMaximum).toBeUndefined();
    expect(names(publish)).toEqual([
      ['a/b', undefined],
      ['a/b', undefined],
      [topic, first],
      [other, second],
      [first === undefined ? topic : '', first],
      secondRepeat,
    ]);
    await client.disconnect();
  },
);

test('fills 32 aliases when the broker advertises a higher limit', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 64 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias-32', outboundTopicAliasMaximum: 32 }).connect();
  const topics = Array.from({ length: 33 }, (_, index) => `sensors/zone/${String(index).padStart(2, '0')}`);
  for (const name of topics) await client.publish(name, 'v');
  for (const name of topics.slice(0, 32)) await client.publish(name, 'v');
  const { publish } = peer.connection(0);
  expect(publish.slice(0, 32).map((packet) => packet.properties?.topicAlias)).toEqual(
    Array.from({ length: 32 }, (_, index) => index + 1),
  );
  // Topic 33 is a first sight after all 32 slots are full, so it stays unaliased.
  expect(names(publish.slice(32, 33))).toEqual([[topics[32], undefined]]);
  // All 32 bound topics send compact frames.
  expect(publish.slice(33).map((packet) => [packet.topic, packet.properties?.topicAlias])).toEqual(
    Array.from({ length: 32 }, (_, index) => ['', index + 1]),
  );
  await client.disconnect();
});

test('binds length 4 to 6 topics on second sight and length 7+ eagerly while never binding 3 bytes or fewer', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 10 }));
  const client = await createTransportClient(peer.transport, { clientId: 'thresholds', outboundTopicAliasMaximum: 10 }).connect();
  // 3 bytes: never bound
  await client.publish('abc', '1');
  await client.publish('abc', '2');
  await client.publish('abc', '3');
  // 4 bytes: bound on 2nd sight, compact on 3rd
  await client.publish('abcd', '1');
  await client.publish('abcd', '2');
  await client.publish('abcd', '3');
  // 6 bytes: bound on 2nd sight, compact on 3rd
  await client.publish('abcdef', '1');
  await client.publish('abcdef', '2');
  await client.publish('abcdef', '3');
  // 7 bytes: bound on 1st sight, compact on 2nd
  await client.publish('1234567', '1');
  await client.publish('1234567', '2');
  expect(names(peer.connection(0).publish)).toEqual([
    ['abc', undefined],
    ['abc', undefined],
    ['abc', undefined],
    ['abcd', undefined],
    ['abcd', 1],
    ['', 1],
    ['abcdef', undefined],
    ['abcdef', 2],
    ['', 2],
    ['1234567', 3],
    ['', 3],
  ]);
  await client.disconnect();
});

test.each([-1, 65_536, 1.5, Number.NaN])('rejects outbound alias cap %s before opening', async (cap) => {
  const peer = broker(() => ({}));
  const open = vi.spyOn(peer.transport, 'open');
  await expect(
    createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: cap }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(open).not.toHaveBeenCalled();
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)('pipelines compact frames across a burst before the binding write promise settles, %s', async (_, options) => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const held = Promise.withResolvers<void>();
  peer.holdWrite(async () => {
    await held.promise;
  });
  const first = client.publish(topic, 'first', options);
  const second = client.publish(topic, 'second', options);
  const third = client.publish(topic, 'third', options);
  held.resolve();
  await Promise.all([first, second, third]);
  await client.publish(topic, 'fourth', options);
  expect(names(peer.connection(0).publish)).toEqual([
    [topic, 1],
    ['', 1],
    ['', 1],
    ['', 1],
  ]);
  await client.disconnect();
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)(
  'a compact frame does not leave with an alias that a callback rebound during the budget check, %s',
  async (_, options) => {
    const peer = broker(() => ({ topicAliasMaximum: 1 }));
    const client = await createTransportClient(peer.transport, {
      clientId: 'alias-rebind',
      outboundTopicAliasMaximum: 1,
    }).connect();
    await client.publish(topic, 'A', options);
    await client.publish(other, 'B', options);
    let nested: Promise<unknown> | undefined;
    // The second sight of `other` takes alias 1 from `topic` while the client checks the budget for the compact frame.
    peer.duringBufferedBytes(() => {
      nested = client.publish(other, 'B', options);
    });
    await client.publish(topic, 'A', options);
    await nested;
    expect(routed(peer.connection(0).publish)).toEqual([
      [topic, 'A'],
      [other, 'B'],
      [other, 'B'],
      [topic, 'A'],
    ]);
    await client.disconnect();
  },
);

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)('a binding keeps its alias when a callback bound the same topic during the budget check, %s', async (_, options) => {
  const peer = broker(() => ({ topicAliasMaximum: 2 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias-nested', outboundTopicAliasMaximum: 8 }).connect();
  const [a, b, c] = ['route/A', 'route/B', 'route/C'];
  const nested: Promise<unknown>[] = [];
  // The outer publish of B chose alias 1. Meanwhile A takes alias 1 and B alias 2, so the outer B leaves without one.
  peer.duringBufferedBytes(() => {
    nested.push(client.publish(a, a, options), client.publish(b, b, options));
  });
  await client.publish(b, b, options);
  await Promise.all(nested);
  for (const name of [c, c, b, c]) await client.publish(name, name, options);
  const { publish } = peer.connection(0);
  expect(routed(publish).map(([name, payload]) => name === payload)).toEqual(Array.from({ length: 7 }, () => true));
  expect(names(publish)).toEqual([
    [a, 1],
    [b, 2],
    [b, undefined],
    [c, undefined],
    [c, 1],
    ['', 2],
    ['', 1],
  ]);
  await client.disconnect();
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)('a binding write that rejects later ends the connection, so that no PUBLISH uses its alias, %s', async (_, options) => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const ends: string[] = [];
  const client = await createTransportClient(peer.transport, {
    clientId: 'alias-reject',
    outboundTopicAliasMaximum: 1,
    onSessionEnd(event) {
      ends.push(event.kind);
    },
  }).connect();
  peer.rejectNextPublish(() => new Error('binding write failed'));
  await expect(client.publish(topic, 'first', options)).rejects.toThrow('binding write failed');
  await expect(client.publish(topic, 'second', options)).rejects.toThrow('binding write failed');
  expect(ends).toEqual(['error']);
  expect(names(peer.connection(0).publish)).toEqual([]);
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)(
  'a binding write that throws ends the connection, also when the binding evicted another topic, %s',
  async (_, options) => {
    const peer = broker(() => ({ topicAliasMaximum: 1 }));
    const ends: string[] = [];
    const client = await createTransportClient(peer.transport, {
      clientId: 'alias-throw',
      outboundTopicAliasMaximum: 1,
      onSessionEnd(event) {
        ends.push(event.kind);
      },
    }).connect();
    await client.publish(topic, 'A', options);
    await client.publish(other, 'seen', options);
    // The second sight of `other` moves alias 1 from `topic`, and the write of that binding throws.
    peer.failNextPublishSync(() => new Error('binding write failed'));
    await expect(client.publish(other, 'evict', options)).rejects.toThrow('binding write failed');
    await expect(client.publish(topic, 'later', options)).rejects.toThrow('binding write failed');
    expect(ends).toEqual(['error']);
    expect(routed(peer.connection(0).publish)).toEqual([
      [topic, 'A'],
      [other, 'seen'],
    ]);
  },
);

test('evicts the least recently used alias only on second sight and resists one-shot thrashing', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 2 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias-lru', outboundTopicAliasMaximum: 2 }).connect();
  const third = 'sites/example/sensor/pressure';
  const fourth = 'sites/example/sensor/voltage';
  // Fill slots 1 and 2.
  await client.publish(topic, '1');
  await client.publish(other, '2');
  // Touch `topic` so `other` becomes LRU.
  await client.publish(topic, '3');
  // One-shot topics must not evict either hot alias.
  for (let index = 0; index < 10; index++) await client.publish(`oneshot/topic/number/${String(index)}`, 'x');
  await client.publish(topic, '4');
  await client.publish(other, '5');
  // Touch `topic` again so `other` is LRU, then publish `third` twice to shift the working set.
  await client.publish(topic, '6');
  await client.publish(third, '7');
  await client.publish(third, '8');
  await client.publish(third, '9');
  // `topic` is still bound to 1, `third` now owns 2; publish `fourth` twice to evict `topic` (now LRU).
  await client.publish(fourth, '10');
  await client.publish(fourth, '11');
  await client.publish(fourth, '12');
  const { publish } = peer.connection(0);
  expect(names(publish.slice(0, 3))).toEqual([
    [topic, 1],
    [other, 2],
    ['', 1],
  ]);
  // All 10 one-shot topics stayed plain.
  expect(publish.slice(3, 13).every((packet) => packet.properties?.topicAlias === undefined)).toBe(true);
  // Both hot topics stayed bound after the one-shot burst.
  expect(names(publish.slice(13))).toEqual([
    ['', 1],
    ['', 2],
    ['', 1],
    [third, undefined],
    [third, 2],
    ['', 2],
    [fourth, undefined],
    [fourth, 1],
    ['', 1],
  ]);
  await client.disconnect();
});

test('adapts to a shifting 20-topic working set under a cap of 10', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 10 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias-shift', outboundTopicAliasMaximum: 10 }).connect();
  const phaseA = Array.from({ length: 10 }, (_, index) => `fleet/alpha/device/${String(index).padStart(2, '0')}`);
  const phaseB = Array.from({ length: 10 }, (_, index) => `fleet/beta/device/${String(index).padStart(2, '0')}`);
  for (let round = 0; round < 3; round++) for (const name of phaseA) await client.publish(name, 'a');
  for (let round = 0; round < 4; round++) for (const name of phaseB) await client.publish(name, 'b');
  const { publish } = peer.connection(0);
  // Phase A: 10 bindings, 20 compact.
  const phaseAPublishes = publish.slice(0, 30);
  expect(phaseAPublishes.slice(0, 10).every((packet) => packet.topic !== '' && packet.properties?.topicAlias !== undefined)).toBe(
    true,
  );
  expect(phaseAPublishes.slice(10).every((packet) => packet.topic === '' && packet.properties?.topicAlias !== undefined)).toBe(
    true,
  );
  // Phase B: round 0 plain (1st sight), round 1 re-binds all 10, rounds 2 and 3 all compact.
  const phaseBPublishes = publish.slice(30);
  expect(phaseBPublishes.slice(0, 10).every((packet) => packet.topic !== '' && packet.properties?.topicAlias === undefined)).toBe(
    true,
  );
  expect(phaseBPublishes.slice(10, 20).every((packet) => packet.topic !== '' && packet.properties?.topicAlias !== undefined)).toBe(
    true,
  );
  expect(phaseBPublishes.slice(20).every((packet) => packet.topic === '' && packet.properties?.topicAlias !== undefined)).toBe(
    true,
  );
  await client.disconnect();
});

test('single-pass encoding preserves all PUBLISH properties on binding and bound compact frames', async () => {
  const options = {
    qos: 1 as const,
    retain: true,
    payloadFormatIndicator: 1 as const,
    messageExpiryInterval: 300,
    contentType: 'application/json',
    responseTopic: 'replies/sensor',
    correlationData: Uint8Array.of(1, 2, 3, 4),
    userProperties: [
      ['k1', 'v1'],
      ['k2', 'v2'],
    ] as const,
  };
  const replyPeer = broker(
    () => ({ topicAliasMaximum: 2 }),
    () => true,
  );
  const propClient = await createTransportClient(replyPeer.transport, {
    clientId: 'alias-props',
    outboundTopicAliasMaximum: 2,
  }).connect();
  await propClient.publish(topic, '{"v":1}', options);
  await propClient.publish(topic, '{"v":2}', options);
  const { publish } = replyPeer.connection(0);
  expect(names(publish)).toEqual([
    [topic, 1],
    ['', 1],
  ]);
  for (const packet of publish) {
    expect(packet.qos).toBe(1);
    expect(packet.retain).toBe(true);
    expect(packet.properties).toMatchObject({
      topicAlias: 1,
      payloadFormatIndicator: true,
      messageExpiryInterval: 300,
      contentType: 'application/json',
      responseTopic: 'replies/sensor',
      correlationData: Buffer.from([1, 2, 3, 4]),
      userProperties: { k1: 'v1', k2: 'v2' },
    });
  }
  await propClient.disconnect();
});

test('a QoS 0 publish without options cannot pass a deferred write, with an alias or a new binding', async () => {
  let wake: (() => void) | undefined;
  let buffered = 0;
  let input: ByteInbound | undefined;
  const published: [string, number | undefined][] = [];
  const transport: ByteTransport = {
    name: 'deferred alias peer',
    async open(inbound: ByteInbound) {
      input = inbound;
      const decoder = parser({ protocolVersion: 5 });
      decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
        if (packet.cmd === 'connect')
          inbound.bytes(
            encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0, receiveMaximum: 1, topicAliasMaximum: 2 }),
          );
        else if (packet.cmd === 'publish') published.push([packet.topic, packet.properties?.topicAlias]);
      });
      return Promise.resolve({
        get bufferedBytes() {
          return buffered;
        },
        onDrain(listener) {
          wake = listener;
          return () => {
            wake = undefined;
          };
        },
        async write(bytes: ReadonlyBytes) {
          decoder.parse(Buffer.from(bytes));
          await Promise.resolve();
        },
        async close() {},
      });
    },
  };
  const acknowledge = (messageId: number) => {
    input?.bytes(encodePacket({ cmd: 'puback', messageId, reasonCode: 0 }));
  };
  const client = await createTransportClient(transport, {
    clientId: 'alias-busy',
    outboundTopicAliasMaximum: 2,
    maxBufferedBytes: 128,
    reservedControlBytes: 16,
  }).connect();
  await client.publish(topic, 'bind');
  const first = client.publish('x/one', '', { qos: 1 });
  const second = client.publish(other, 'waiting', { qos: 1, wait: true });
  await new Promise((resolve) => setImmediate(resolve));
  // Receive Maximum 1 releases the second publication while the budget is full, so its write waits for the drain.
  buffered = 112;
  acknowledge(1);
  await first;
  await new Promise((resolve) => setImmediate(resolve));
  // The small frames would fit now, but the deferred write was dispatched first.
  buffered = 0;
  await expect(client.publish(topic, 'compact')).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  await expect(client.publish('sites/example/sensor/pressure', 'binding')).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  wake?.();
  await new Promise((resolve) => setImmediate(resolve));
  acknowledge(2);
  await second;
  await client.publish(topic, 'after');
  expect(published).toEqual([
    [topic, 1],
    ['x/one', undefined],
    [other, undefined],
    ['', 1],
  ]);
  await client.disconnect();
});

test('a diagnostic observer sees each QoS 0 PUBLISH without options while aliases are agreed', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const events: unknown[] = [];
  const client = await createTransportClient(peer.transport, {
    clientId: 'alias-observed',
    outboundTopicAliasMaximum: 1,
    onDiagnostic(event) {
      events.push(event);
    },
  }).connect();
  events.length = 0;
  await client.publish(topic, 'bind');
  await client.publish(topic, 'compact');
  expect(events).toEqual([
    { kind: 'packet', direction: 'outbound', command: 'publish' },
    { kind: 'packet', direction: 'outbound', command: 'publish' },
  ]);
  expect(names(peer.connection(0).publish)).toEqual([
    [topic, 1],
    ['', 1],
  ]);
  await client.disconnect();
});

test('bounds candidate tracking and preserves deferred publish ordering while native drain is busy', async () => {
  let wake: (() => void) | undefined;
  let buffered = 0;
  const published: [string, number | undefined][] = [];
  const transport: ByteTransport = {
    name: 'deferred alias peer',
    async open(inbound: ByteInbound) {
      const decoder = parser({ protocolVersion: 5 });
      decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
        if (packet.cmd === 'connect') {
          inbound.bytes(encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0, topicAliasMaximum: 1 }));
        } else if (packet.cmd === 'publish') {
          published.push([packet.topic, packet.properties?.topicAlias]);
        }
      });
      return Promise.resolve({
        get bufferedBytes() {
          return buffered;
        },
        onDrain(listener) {
          wake = listener;
          return () => {
            wake = undefined;
          };
        },
        async write(bytes: ReadonlyBytes) {
          decoder.parse(Buffer.from(bytes));
          await Promise.resolve();
        },
        async close() {},
      });
    },
  };
  const client = await createTransportClient(transport, {
    clientId: 'alias-defer',
    outboundTopicAliasMaximum: 1,
    maxBufferedBytes: 128,
    reservedControlBytes: 16,
  }).connect();
  // Bind `topic` to alias 1.
  await client.publish(topic, 'bind');
  // Flood more than candidateLimit (4) unique topics so oldest candidates are evicted cleanly.
  for (let index = 0; index < 8; index++) await client.publish(`unique/candidate/${String(index)}`, 'u');
  // Queue a bound-alias publish and an unbound publish while buffer is full.
  buffered = 112;
  const deferredBound = client.publish(topic, 'waiting-bound', { wait: true });
  const deferredOther = client.publish(other, 'waiting-other', { wait: true });
  buffered = 0;
  wake?.();
  await Promise.all([deferredBound, deferredOther]);
  expect(published[0]).toEqual([topic, 1]);
  expect(published.slice(-2)).toEqual([
    ['', 1],
    [other, undefined],
  ]);
  await client.disconnect();
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)('releases a binding refused by the native write budget and charges the compact frame, %s', async (_, options) => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, {
    clientId: 'alias',
    outboundTopicAliasMaximum: 1,
    maxBufferedBytes: 100,
    reservedControlBytes: 0,
  }).connect();
  peer.bufferedBytes(100);
  await expect(client.publish(topic, 'first', options)).rejects.toThrow('write budget exceeded');
  peer.bufferedBytes(0);
  await client.publish(other, 'second', options);
  peer.bufferedBytes(85);
  await client.publish(other, 'third', options);
  expect(names(peer.connection(0).publish)).toEqual([
    [other, 1],
    ['', 1],
  ]);
  await client.disconnect();
});

test.each([
  { cap: 0, alias: undefined, lastTopic: topic },
  { cap: 1, alias: 1, lastTopic: '' },
] as const)('charges frame overhead and preserves the control reserve with alias cap $cap', async ({ cap, alias, lastTopic }) => {
  const overhead = (length: number) => (length < 16 ? 4 : 8);
  const peer = broker(
    () => ({ topicAliasMaximum: 1 }),
    () => true,
    overhead,
  );
  const maxBufferedBytes = 100;
  const reservedControlBytes = 16;
  const limit = maxBufferedBytes - reservedControlBytes;
  const fitsExactly = (length: number) => limit - length - overhead(length);
  const client = await createTransportClient(peer.transport, {
    clientId: 'budget',
    outboundTopicAliasMaximum: cap,
    maxBufferedBytes,
    reservedControlBytes,
  }).connect();
  const { frames, publish, packets } = peer.connection(0);
  const payload = Buffer.from('x');
  const send = async () => client.publish(topic, payload, { qos: 1 });
  const plain = encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId: 1 }).length;

  // A new binding needs three more bytes than a plain topic. Falling back must leave the alias free.
  peer.bufferedBytes(fitsExactly(plain));
  await send();
  expect(names(publish)).toEqual([[topic, undefined]]);
  peer.bufferedBytes(0);
  await send();

  const length = cap === 0 ? plain : plain - Buffer.byteLength(topic) + 3;
  peer.bufferedBytes(fitsExactly(length) + 1);
  await expect(send()).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  expect(frames).toHaveLength(2);
  peer.bufferedBytes(fitsExactly(length));
  await send();
  expect(frames[2]?.length).toBe(length);
  expect(names(publish)).toEqual([
    [topic, undefined],
    [topic, alias],
    [lastTopic, alias],
  ]);

  peer.bufferedBytes(limit);
  await client.disconnect();
  expect(packets.at(-1)?.cmd).toBe('disconnect');
});

test.each([127, 16_383])('encodes canonical Remaining Length widths around %s', async (remaining) => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const unicodeTopic = '温度温度';
  const payload = new Uint8Array(remaining - 3 - Buffer.byteLength(unicodeTopic)).fill(7);
  await client.publish(unicodeTopic, payload);
  await client.publish(unicodeTopic, payload);
  const { frames, publish } = peer.connection(0);
  expect(names(publish)).toEqual([
    [unicodeTopic, 1],
    ['', 1],
  ]);
  expect(frames[0]?.length).toBe(remaining + 3 + (remaining === 127 ? 3 : 4));
  expect(frames[1]?.length).toBe(remaining - 9 + (remaining === 127 ? 2 : 3));
  expect(publish.map((packet) => packet.payload)).toEqual([Buffer.from(payload), Buffer.from(payload)]);
  await client.disconnect();
});

test('preserves properties and payload across a Property Length width change', async () => {
  const peer = broker(() => ({ topicAliasMaximum: 1 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const contentType = 'x'.repeat(122);
  await client.publish(topic, 'first', { contentType });
  await client.publish(topic, 'second', { contentType, retain: true });
  const { publish, frames } = peer.connection(0);
  expect(names(publish)).toEqual([
    [topic, 1],
    ['', 1],
  ]);
  expect(publish.map((packet) => packet.properties?.contentType)).toEqual([contentType, contentType]);
  expect(publish.map((packet) => [packet.retain, packet.payload.toString()])).toEqual([
    [false, 'first'],
    [true, 'second'],
  ]);
  const original = encodePacket({ cmd: 'publish', topic, payload: Buffer.from('first'), contentType });
  expect(frames[0]?.length).toBe(original.length + 4);
  await client.disconnect();
});

test.each([
  ['without options', undefined],
  ['with options', { qos: 0 }],
] as const)('falls back when adding a binding would exceed the broker Maximum Packet Size, %s', async (_, options) => {
  const peer = broker(() => ({ topicAliasMaximum: 1, maximumPacketSize: 132 }));
  const client = await createTransportClient(peer.transport, { clientId: 'alias', outboundTopicAliasMaximum: 1 }).connect();
  const payload = new Uint8Array(127 - 3 - Buffer.byteLength(topic));
  await client.publish(topic, payload, options);
  await client.publish(topic, 'short', options);
  await client.publish(topic, payload, options);
  const { frames, publish } = peer.connection(0);
  expect(names(publish)).toEqual([
    [topic, undefined],
    [topic, 1],
    ['', 1],
  ]);
  expect(frames[0]?.length).toBe(129);
  expect(publish[2]?.payload).toEqual(Buffer.from(payload));
  await client.disconnect();
});

test('replays a stored PUBLISH when only the alias binding exceeds the native write budget', async () => {
  const peer = broker((index) => ({ topicAliasMaximum: 1, sessionPresent: index > 0 }));
  const payload = Buffer.from('in flight');
  const budget = encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId: 1, dup: true }).length;
  const options = {
    clientId: 'alias',
    cleanStart: false,
    sessionExpiryInterval: 60,
    sessionState: createSessionState(),
    outboundTopicAliasMaximum: 1,
    reservedControlBytes: 0,
  };
  const first = await createTransportClient(peer.transport, options).connect();
  const retired = first.publish(topic, payload, { qos: 1 }).catch((error: unknown) => error);
  const old = peer.connection(0);
  await vi.waitFor(() => {
    expect(names(old.publish)).toEqual([[topic, 1]]);
  });
  old.end();
  expect(await retired).toBeInstanceOf(Error);

  const next = await createTransportClient(peer.transport, { ...options, maxBufferedBytes: budget }).connect();
  const resumed = peer.connection(1);
  await vi.waitFor(() => {
    expect(names(resumed.publish)).toEqual([[topic, undefined]]);
  });
  expect(resumed.publish[0]).toMatchObject({ qos: 1, dup: true, messageId: old.publish[0]?.messageId, payload });
  await next.disconnect();
});

test.each([
  { qos: 1, nextMaximum: 1, firstReceived: false },
  { qos: 2, nextMaximum: 1, firstReceived: false },
  { qos: 2, nextMaximum: 0, firstReceived: false },
  { qos: 2, nextMaximum: 1, firstReceived: true },
] as const)(
  'resumes QoS $qos at maximum $nextMaximum without carrying an alias across connections (PUBREC sent: $firstReceived)',
  async ({ qos, nextMaximum, firstReceived }) => {
    const peer = broker(
      (index) => ({ topicAliasMaximum: index === 0 ? 1 : nextMaximum, sessionPresent: index > 0 }),
      (index) => index > 0 || firstReceived,
    );
    const options = {
      clientId: 'alias',
      cleanStart: false,
      sessionExpiryInterval: 60,
      sessionState: createSessionState(),
      outboundTopicAliasMaximum: 1,
    };
    const first = await createTransportClient(peer.transport, options).connect();
    await first.publish(topic, 'bind');
    const retired = first.publish(topic, 'in flight', { qos }).catch((error: unknown) => error);
    const old = peer.connection(0);
    await vi.waitFor(
      () => {
        expect(names(old.publish)).toEqual([
          [topic, 1],
          ['', 1],
        ]);
        expect(old.packets.some((packet) => packet.cmd === 'pubrel')).toBe(firstReceived);
      },
      { interval: 1 },
    );
    old.end();
    expect(await retired).toBeInstanceOf(Error);
    const next = await createTransportClient(peer.transport, options).connect();
    await next.publish(topic, 'after reconnect');
    const { publish, packets } = peer.connection(1);
    expect(packets.map((packet) => packet.cmd)).toEqual(
      firstReceived
        ? ['connect', 'pubrel', 'publish']
        : qos === 1
          ? ['connect', 'publish', 'publish']
          : ['connect', 'publish', 'pubrel', 'publish'],
    );
    expect(names(publish)).toEqual(
      firstReceived
        ? [[topic, 1]]
        : nextMaximum > 0
          ? [
              [topic, 1],
              ['', 1],
            ]
          : [
              [topic, undefined],
              [topic, undefined],
            ],
    );
    expect(publish[0]).toMatchObject(
      firstReceived
        ? { qos: 0, dup: false, payload: Buffer.from('after reconnect') }
        : { qos, dup: true, messageId: old.publish[1]?.messageId, payload: Buffer.from('in flight') },
    );
    await next.disconnect();
  },
);

test.each(['tcp', 'node-websocket', 'browser'])('%s sends the same binding and alias-only PUBLISH', async (adapter) => {
  const reply = Array.from(encodePacket({ cmd: 'connack', reasonCode: 0, sessionPresent: false, topicAliasMaximum: 1 }));
  const options = { clientId: 'alias', outboundTopicAliasMaximum: 1 };
  const peer = await (adapter === 'tcp'
    ? startTcpPacketPeer('fixed-connect', reply)
    : startWebSocketPacketPeer('fixed-connect', reply));
  const factory =
    'host' in peer
      ? createTcpClient({ host: peer.host, port: peer.port, ...options })
      : adapter === 'browser'
        ? createBrowserClient({ url: peer.url, ...options })
        : createWebSocketClient({ url: peer.url, ...options });
  try {
    const client = await factory.connect();
    await client.publish(topic, 'first');
    await client.publish(topic, 'second');
    await vi.waitFor(
      () => {
        expect(names(peer.publications)).toEqual([
          [topic, 1],
          ['', 1],
        ]);
      },
      { interval: 1 },
    );
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

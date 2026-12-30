import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { encodePacket, PacketDecoder, type BrokerPacket, type ClientPacket } from '../src/codec.js';
import {
  compressPayload,
  createCompactPublisher,
  decompressPayload,
  packBatch,
  unpackBatch,
  unpackMessages,
  type CompactPublisherOptions,
} from '../src/compact.js';
import { createTcpClient } from '../src/index.js';
import { isMqttError, MqttError } from '../src/mqttError.js';
import {
  createReconnectingClient,
  createTransportClient,
  type ByteInbound,
  type ByteTransport,
  type ClientSession,
  type PublishResult,
  type ReadonlyBytes,
  type ReceivedMessage,
  type SessionEnd,
} from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

const textDecoder = new TextDecoder();
const textEncoder = new TextEncoder();

afterEach(() => {
  vi.useRealTimers();
});

/** In-memory loopback MQTT 5 broker that echoes every PUBLISH back to the client at its requested QoS. */
function createLoopbackBroker(options?: Readonly<{ refuseQosOne?: boolean; holdPuback?: boolean }>) {
  const received: Extract<ClientPacket, { cmd: 'publish' }>[] = [];
  const ackedMessageIds: number[] = [];
  let nextServerMessageId = 1;
  let inboundRef: ByteInbound | undefined;
  let pendingPubacks: (() => void)[] = [];
  let closed = false;

  const transport: ByteTransport = {
    name: 'loopback',
    async open(inbound) {
      await Promise.resolve();
      inboundRef = inbound;
      const decoder = new PacketDecoder();
      function send(packet: ReadonlyDeep<BrokerPacket>): void {
        if (closed) return;
        inbound.bytes(encodePacket(packet));
      }
      return {
        get bufferedBytes() {
          return 0;
        },
        async write(chunk) {
          await Promise.resolve();
          const packets = decoder.push(chunk);
          for (const packet of packets) {
            if (packet.cmd === 'connect') {
              send({ cmd: 'connack', sessionPresent: false, reasonCode: 0 });
            } else if (packet.cmd === 'subscribe') {
              send({
                cmd: 'suback',
                messageId: packet.messageId,
                granted: packet.topics.map(() => packet.qos ?? 0),
              });
            } else if (packet.cmd === 'publish') {
              received.push(packet);
              if (packet.qos === 1) {
                const reasonCode = options?.refuseQosOne === true ? 0x87 : 0;
                const sendAck = () => {
                  send({ cmd: 'puback', messageId: packet.messageId, reasonCode });
                };
                if (options?.holdPuback === true) pendingPubacks.push(sendAck);
                else sendAck();
                if (reasonCode === 0) {
                  send({
                    cmd: 'publish',
                    topic: packet.topic,
                    payload: packet.payload,
                    qos: 1,
                    dup: false,
                    retain: packet.retain,
                    messageId: nextServerMessageId++,
                    userProperties: packet.userProperties,
                    correlationData: packet.correlationData,
                  });
                }
              } else if (packet.qos === 2) {
                send({ cmd: 'pubrec', messageId: packet.messageId, reasonCode: 0 });
                send({
                  cmd: 'publish',
                  topic: packet.topic,
                  payload: packet.payload,
                  qos: 2,
                  dup: false,
                  retain: packet.retain,
                  messageId: nextServerMessageId++,
                  userProperties: packet.userProperties,
                  correlationData: packet.correlationData,
                });
              } else {
                send({
                  cmd: 'publish',
                  topic: packet.topic,
                  payload: packet.payload,
                  qos: 0,
                  retain: packet.retain,
                  userProperties: packet.userProperties,
                  correlationData: packet.correlationData,
                });
              }
            } else if (packet.cmd === 'pubrel') {
              send({ cmd: 'pubcomp', messageId: packet.messageId, reasonCode: 0 });
            } else if (packet.cmd === 'puback') {
              ackedMessageIds.push(packet.messageId);
            } else if (packet.cmd === 'pubrec') {
              ackedMessageIds.push(packet.messageId);
              send({ cmd: 'pubrel', messageId: packet.messageId, reasonCode: 0 });
            } else if (packet.cmd === 'pingreq') {
              send({ cmd: 'pingresp' });
            }
          }
        },
        async close() {
          await Promise.resolve();
          closed = true;
        },
      };
    },
  };

  return {
    transport,
    received,
    ackedMessageIds,
    releasePubacks() {
      const queued = pendingPubacks;
      pendingPubacks = [];
      for (const run of queued) run();
    },
    deliverRaw(topic: string, payload: ReadonlyBytes, qos: 0 | 1 | 2 = 0, correlationData?: ReadonlyBytes) {
      if (inboundRef === undefined) throw new Error('Broker not connected');
      const packet: BrokerPacket =
        qos === 0
          ? {
              cmd: 'publish',
              topic,
              payload: new Uint8Array(payload),
              qos: 0,
              retain: false,
              correlationData: correlationData === undefined ? undefined : new Uint8Array(correlationData),
            }
          : {
              cmd: 'publish',
              topic,
              payload: new Uint8Array(payload),
              qos,
              dup: false,
              retain: false,
              messageId: nextServerMessageId++,
              correlationData: correlationData === undefined ? undefined : new Uint8Array(correlationData),
            };
      inboundRef.bytes(encodePacket(packet));
    },
  };
}

/** Flush queued microtasks without depending on real timers. */
async function flushMicrotasks(): Promise<void> {
  for (let index = 0; index < 8; index++) await Promise.resolve();
}

describe('packBatch and unpackBatch', () => {
  test('round-trips empty batch, single item, empty items, UTF-8 and binary payloads', () => {
    expect(unpackBatch(packBatch([]))).toEqual([]);

    const single = packBatch(['hello']);
    expect(unpackBatch(single).map((item) => textDecoder.decode(item))).toEqual(['hello']);

    const allBytes = new Uint8Array(256);
    for (let index = 0; index < 256; index++) allBytes[index] = index;
    const multiByteUtf8 = 'sensor/temp 22.5°C 🌡️ 東京';
    const largeItem = new Uint8Array(17_000).fill(0xab);

    const packed = packBatch(['', new Uint8Array(0), multiByteUtf8, allBytes, largeItem]);
    const unpacked = unpackBatch(packed);
    expect(unpacked).toHaveLength(5);
    expect(unpacked[0]).toEqual(new Uint8Array(0));
    expect(unpacked[1]).toEqual(new Uint8Array(0));
    expect(textDecoder.decode(unpacked[2])).toBe(multiByteUtf8);
    expect(unpacked[3]).toEqual(allBytes);
    expect(unpacked[4]).toEqual(largeItem);

    // Mutating one unpacked item does not mutate the packed frame or sibling items.
    const third = unpacked[3];
    expect(third).toBeDefined();
    if (third !== undefined) third[0] = 0xff;
    expect(unpackBatch(packed)[3]?.[0]).toBe(0);
  });

  test('rejects malformed, truncated, non-canonical and oversized batches', () => {
    expect(() => unpackBatch(new Uint8Array(0))).toThrow(expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }));
    // Non-canonical varint: 0x80 0x00 encodes 0 in two bytes.
    expect(() => unpackBatch(Uint8Array.of(0x80, 0x00))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // 5-byte varint (continuation bit set on all 4 bytes).
    expect(() => unpackBatch(Uint8Array.of(0x80, 0x80, 0x80, 0x80, 0x01))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // Count claims 2 items but only 1 follows.
    expect(() => unpackBatch(Uint8Array.of(2, 1, 0x61))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // Item length exceeds remaining bytes.
    expect(() => unpackBatch(Uint8Array.of(1, 10, 0x61, 0x62))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // Trailing garbage after complete batch.
    expect(() => unpackBatch(Uint8Array.of(1, 1, 0x61, 0x00))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // Huge claimed item count on tiny buffer is rejected without allocating.
    expect(() => unpackBatch(Uint8Array.of(0xff, 0xff, 0x03))).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    // Enforces maxItems limit.
    const packed = packBatch(['a', 'b', 'c']);
    expect(() => unpackBatch(packed, { maxItems: 2 })).toThrow(expect.objectContaining({ code: 'ERR_MQTT_RECEIVE_LIMIT' }));
    // Rejects lone surrogate strings.
    expect(() => packBatch(['\ud800'])).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
  });
});

describe('compressPayload and decompressPayload', () => {
  test('compresses repetitive JSON telemetry by more than 60% and round-trips exactly', async () => {
    const telemetry = JSON.stringify({
      ts: 1_700_000_000_000,
      site: 'campus-north-building-4',
      sensor: 'hvac-supply-temperature',
      readings: [21.4, 21.5, 21.5, 21.4, 21.6, 21.5, 21.5, 21.4],
      status: 'nominal',
      tags: ['north', 'floor-2', 'zone-a', 'hvac'],
    });
    const rawLength = textEncoder.encode(telemetry).byteLength;
    const compressed = await compressPayload(telemetry);
    expect(compressed[0]).toBe(0x01);
    const reduction = 1 - compressed.byteLength / rawLength;
    expect(reduction).toBeGreaterThan(0.2);

    const repeated = telemetry.repeat(8);
    const repeatedRaw = textEncoder.encode(repeated).byteLength;
    const repeatedCompressed = await compressPayload(repeated);
    expect(repeatedCompressed[0]).toBe(0x01);
    expect(1 - repeatedCompressed.byteLength / repeatedRaw).toBeGreaterThan(0.6);

    const restored = await decompressPayload(repeatedCompressed);
    expect(textDecoder.decode(restored)).toBe(repeated);
  });

  test('falls back to raw 0x00 tag for incompressible random bytes and never bloats beyond +1 byte', async () => {
    const random = new Uint8Array(randomBytes(512));
    const frame = await compressPayload(random, { minBytes: 0 });
    expect(frame[0]).toBe(0x00);
    expect(frame.byteLength).toBe(random.byteLength + 1);
    expect(await decompressPayload(frame)).toEqual(random);
  });

  test('skips compression below minBytes and handles empty payloads', async () => {
    const short = await compressPayload('hello');
    expect(short[0]).toBe(0x00);
    expect(short.byteLength).toBe(6);
    expect(textDecoder.decode(await decompressPayload(short))).toBe('hello');

    const emptyDefault = await compressPayload('');
    expect(emptyDefault).toEqual(Uint8Array.of(0x00));
    expect(await decompressPayload(emptyDefault)).toEqual(new Uint8Array(0));

    const emptyMinZero = await compressPayload(new Uint8Array(0), { minBytes: 0 });
    expect(emptyMinZero).toEqual(Uint8Array.of(0x00));
    expect(await decompressPayload(emptyMinZero)).toEqual(new Uint8Array(0));
  });

  test('stops decompression bombs incrementally with ERR_MQTT_RECEIVE_LIMIT', async () => {
    const bomb = new Uint8Array(2 * 1024 * 1024);
    const compressed = await compressPayload(bomb);
    expect(compressed[0]).toBe(0x01);
    expect(compressed.byteLength).toBeLessThan(8192);

    await expect(decompressPayload(compressed, { maxDecompressedBytes: 4096 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_RECEIVE_LIMIT' }),
    );

    const oversizedRaw = new Uint8Array(100);
    oversizedRaw[0] = 0x00;
    await expect(decompressPayload(oversizedRaw, { maxDecompressedBytes: 50 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_RECEIVE_LIMIT' }),
    );
  });

  test('rejects empty, unknown-tag, truncated and corrupt compressed frames cleanly', async () => {
    await expect(decompressPayload(new Uint8Array(0))).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    await expect(decompressPayload(Uint8Array.of(0x02, 0x61))).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    await expect(decompressPayload(Uint8Array.of(0x01))).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
    await expect(decompressPayload(Uint8Array.of(0x01, 0xff, 0xff, 0xff, 0xff))).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );

    const valid = await compressPayload('repeating payload '.repeat(30));
    expect(valid[0]).toBe(0x01);
    const truncated = valid.slice(0, 4);
    await expect(decompressPayload(truncated)).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );

    const withTrailing = new Uint8Array(valid.byteLength + 4);
    withTrailing.set(valid);
    withTrailing.set([1, 2, 3, 4], valid.byteLength);
    await expect(decompressPayload(withTrailing)).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_PROTOCOL', fatal: false }),
    );
  });

  test('validates option limits', async () => {
    await expect(compressPayload('hello', { minBytes: -1 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }),
    );
    await expect(decompressPayload(Uint8Array.of(0x00), { maxDecompressedBytes: 0 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }),
    );
  });
});

describe('createCompactPublisher and unpackMessages', () => {
  test.each<[string, CompactPublisherOptions]>([
    ['maxItems', { maxItems: 0 }],
    ['maxItems', { maxItems: 65_536 }],
    ['maxBytes', { maxBytes: 0 }],
    ['maxWaitMs', { maxWaitMs: -1 }],
    ['maxPendingItems', { maxItems: 10, maxPendingItems: 9 }],
    ['minCompressBytes', { minCompressBytes: -1 }],
  ])('rejects invalid %s option', (_name, options) => {
    const broker = createLoopbackBroker();
    const client = createReconnectingClient(() => createTransportClient(broker.transport, { clientId: 'invalid' }), {
      clientId: 'invalid',
    });
    expect(() => createCompactPublisher(client, options)).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
    void client.disconnect();
  });

  test('batches by (topic, qos), flushes on maxItems and unpacks in order across QoS 0, 1 and 2', async () => {
    const broker = createLoopbackBroker();
    const delivered: { topic: string; qos: number; body: string }[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-e2e',
      onMessage: unpackMessages((message) => {
        delivered.push({ topic: message.topic, qos: message.qos, body: textDecoder.decode(message.payload) });
      }),
    }).connect();

    const publisher = createCompactPublisher(session, { maxItems: 4, maxWaitMs: 500, compress: true });
    const p0: Promise<void>[] = [];
    const p1: Promise<PublishResult>[] = [];
    const p2: Promise<PublishResult>[] = [];
    for (let i = 0; i < 4; i++) {
      p0.push(publisher.publish('sensors/temp', `reading-${String(i)}`, { qos: 0 }));
      p1.push(publisher.publish('sensors/temp', `qos1-${String(i)}`, { qos: 1 }));
      p2.push(publisher.publish('sensors/humid', `qos2-${String(i)}`, { qos: 2 }));
    }

    const r0 = await Promise.all(p0);
    const r1: PublishResult[] = await Promise.all(p1);
    const r2: PublishResult[] = await Promise.all(p2);

    expect(r0).toEqual([undefined, undefined, undefined, undefined]);
    expect(r1.every((res) => res.reasonCode === 0)).toBe(true);
    expect(r2.every((res) => res.reasonCode === 0)).toBe(true);
    // 12 logical messages sent in only 3 MQTT PUBLISH frames!
    expect(broker.received).toHaveLength(3);

    await vi.waitFor(() => {
      expect(delivered).toHaveLength(12);
    });
    expect(delivered.filter((entry) => entry.qos === 0).map((entry) => entry.body)).toEqual([
      'reading-0',
      'reading-1',
      'reading-2',
      'reading-3',
    ]);
    expect(delivered.filter((entry) => entry.qos === 1).map((entry) => entry.body)).toEqual([
      'qos1-0',
      'qos1-1',
      'qos1-2',
      'qos1-3',
    ]);
    expect(delivered.filter((entry) => entry.qos === 2).map((entry) => entry.body)).toEqual([
      'qos2-0',
      'qos2-1',
      'qos2-2',
      'qos2-3',
    ]);

    await publisher.close();
    await session.disconnect();
  });

  test('flushes on maxBytes without exceeding maxBytes for multi-item batches', async () => {
    const broker = createLoopbackBroker();
    const session = await createTransportClient(broker.transport, { clientId: 'compact-bytes' }).connect();
    const publisher = createCompactPublisher(session, { maxItems: 100, maxBytes: 25, maxWaitMs: 1000, compress: false });

    // Each 10-byte payload takes 11 encoded bytes; 2 items = 1 (count) + 22 = 23 <= 25, 3rd item would be 34 > 25.
    const a = publisher.publish('t', '0123456789', { qos: 1 });
    const b = publisher.publish('t', 'abcdefghij', { qos: 1 });
    const c = publisher.publish('t', 'klmnopqrst', { qos: 1 });
    await Promise.all([a, b]);
    expect(broker.received).toHaveLength(1);
    const firstBatch = broker.received[0];
    assert.ok(firstBatch !== undefined);
    expect(firstBatch.payload[0]).toBe(0x00);
    expect(unpackBatch(firstBatch.payload.subarray(1)).map((item) => textDecoder.decode(item))).toEqual([
      '0123456789',
      'abcdefghij',
    ]);
    await publisher.flush();
    await c;
    expect(broker.received).toHaveLength(2);
    await publisher.close();
    await session.disconnect();
  });

  test('flushes after maxWaitMs timer and supports maxWaitMs: 0 microtask batching', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    const broker = createLoopbackBroker();
    const session = await createTransportClient(broker.transport, { clientId: 'compact-wait' }).connect();

    const timed = createCompactPublisher(session, { maxItems: 10, maxWaitMs: 25, compress: false });
    const p1 = timed.publish('timed', 'one', { qos: 1 });
    const p2 = timed.publish('timed', 'two', { qos: 1 });
    await flushMicrotasks();
    expect(broker.received).toHaveLength(0);
    vi.advanceTimersByTime(25);
    await Promise.all([p1, p2]);
    expect(broker.received).toHaveLength(1);
    await timed.close();

    const micro = createCompactPublisher(session, { maxItems: 10, maxWaitMs: 0, compress: false });
    const m1 = micro.publish('micro', 'a', { qos: 1 });
    const m2 = micro.publish('micro', 'b', { qos: 1 });
    const m3 = micro.publish('micro', 'c', { qos: 1 });
    await Promise.all([m1, m2, m3]);
    expect(broker.received).toHaveLength(2);
    await micro.close();
    await session.disconnect();
  });

  test('copies caller byte payloads so mutating after publish does not alter sent bytes', async () => {
    const broker = createLoopbackBroker();
    const received: Uint8Array[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-copy',
      onMessage: unpackMessages((message) => {
        received.push(message.payload);
      }),
    }).connect();
    const publisher = createCompactPublisher(session, { maxItems: 4, maxWaitMs: 500, compress: false });
    const buffer = Uint8Array.of(1, 2, 3, 4);
    const pending = publisher.publish('bin', buffer, { qos: 1 });
    buffer.fill(9);
    await publisher.flush();
    await pending;
    await vi.waitFor(() => {
      expect(received).toHaveLength(1);
    });
    expect(received[0]).toEqual(Uint8Array.of(1, 2, 3, 4));
    await publisher.close();
    await session.disconnect();
  });

  test('propagates broker refusal and publish errors to every caller in the batch', async () => {
    const broker = createLoopbackBroker({ refuseQosOne: true });
    const session = await createTransportClient(broker.transport, { clientId: 'compact-refused' }).connect();
    const publisher = createCompactPublisher(session, { maxItems: 3, maxWaitMs: 500, compress: false });

    const calls = [
      publisher.publish('denied', 'a', { qos: 1 }).catch((error: unknown) => error),
      publisher.publish('denied', 'b', { qos: 1 }).catch((error: unknown) => error),
      publisher.publish('denied', 'c', { qos: 1 }).catch((error: unknown) => error),
    ];
    const errors = await Promise.all(calls);
    for (const error of errors) {
      assert.ok(isMqttError(error, 'ERR_MQTT_REFUSED'));
      expect(error.reasonCode).toBe(0x87);
    }
    await publisher.close();
    await session.disconnect();
  });

  test('enforces maxPendingItems capacity and supports AbortSignal cancellation', async () => {
    const broker = createLoopbackBroker();
    const session = await createTransportClient(broker.transport, { clientId: 'compact-cancel' }).connect();
    const publisher = createCompactPublisher(session, {
      maxItems: 4,
      maxPendingItems: 4,
      maxWaitMs: 500,
      compress: false,
    });

    // Pre-aborted signal rejects immediately without buffering.
    const alreadyAborted = new AbortController();
    alreadyAborted.abort(new Error('already cancelled'));
    await expect(publisher.publish('c', 'x', { qos: 1, signal: alreadyAborted.signal })).rejects.toThrow('already cancelled');

    // Aborting one buffered item removes only that item while keeping the rest.
    const cancelOne = new AbortController();
    const p1 = publisher.publish('c', 'keep-1', { qos: 1 });
    const p2 = publisher.publish('c', 'drop-2', { qos: 1, signal: cancelOne.signal }).catch((error: unknown) => error);
    const p3 = publisher.publish('c', 'keep-3', { qos: 1 });
    cancelOne.abort(new Error('dropped'));
    expect(await p2).toEqual(new Error('dropped'));

    // Capacity limit check: 2 items currently buffered, add 2 more to fill and trigger flush at maxItems=4.
    const p4 = publisher.publish('c', 'keep-4', { qos: 1 });
    const p5 = publisher.publish('c', 'keep-5', { qos: 1 });
    await Promise.all([p1, p3, p4, p5]);
    expect(broker.received).toHaveLength(1);
    const first = broker.received[0];
    assert.ok(first !== undefined);
    expect(unpackBatch(first.payload.subarray(1)).map((item) => textDecoder.decode(item))).toEqual([
      'keep-1',
      'keep-3',
      'keep-4',
      'keep-5',
    ]);

    // Aborting every item in a buffered bucket sends no MQTT PUBLISH.
    const cancelAll = new AbortController();
    const d1 = publisher.publish('empty', 'a', { qos: 1, signal: cancelAll.signal }).catch((error: unknown) => error);
    const d2 = publisher.publish('empty', 'b', { qos: 1, signal: cancelAll.signal }).catch((error: unknown) => error);
    cancelAll.abort(new Error('none left'));
    expect(await d1).toEqual(new Error('none left'));
    expect(await d2).toEqual(new Error('none left'));
    await publisher.flush();
    expect(broker.received).toHaveLength(1);

    // maxPendingItems cap rejects excess items cleanly.
    const capPublisher = createCompactPublisher(session, {
      maxItems: 2,
      maxPendingItems: 2,
      maxWaitMs: 500,
      compress: false,
    });
    const k1 = capPublisher.publish('t1', 'a', { qos: 1 });
    const k2 = capPublisher.publish('t2', 'b', { qos: 1 });
    await expect(capPublisher.publish('t3', 'c', { qos: 1 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_CAPACITY' }),
    );
    await capPublisher.flush();
    await Promise.all([k1, k2]);

    await capPublisher.close();
    await expect(capPublisher.publish('t1', 'after-close', { qos: 0 })).rejects.toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_CLOSING' }),
    );
    await publisher.close();
    await session.disconnect();
  });

  test('preserves strict FIFO wire order when an async compressed batch precedes a fast raw batch', async () => {
    const broker = createLoopbackBroker();
    const delivered: string[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-order',
      onMessage: unpackMessages((message) => {
        delivered.push(textDecoder.decode(message.payload));
      }),
    }).connect();

    const publisher = createCompactPublisher(session, {
      maxItems: 2,
      maxWaitMs: 500,
      compress: true,
      minCompressBytes: 64,
    });

    // Batch 1 is compressible (>= 64 B) so it takes the async CompressionStream path.
    const longA = 'first-batch-item-a '.repeat(8);
    const longB = 'first-batch-item-b '.repeat(8);
    const p1 = publisher.publish('ordered', longA, { qos: 1 });
    const p2 = publisher.publish('ordered', longB, { qos: 1 });
    // Batch 2 is tiny (< 64 B) so it takes the synchronous raw path immediately after.
    const p3 = publisher.publish('ordered', 'second-a', { qos: 1 });
    const p4 = publisher.publish('ordered', 'second-b', { qos: 1 });

    await Promise.all([p1, p2, p3, p4]);
    await vi.waitFor(() => {
      expect(delivered).toHaveLength(4);
    });
    expect(delivered).toEqual([longA, longB, 'second-a', 'second-b']);
    expect(broker.received[0]?.payload[0]).toBe(0x01);
    expect(broker.received[1]?.payload[0]).toBe(0x00);

    await publisher.close();
    await session.disconnect();
  });

  test('works with ReconnectingClient', async () => {
    const broker = createLoopbackBroker();
    const received: string[] = [];
    const client = createReconnectingClient(
      () =>
        createTransportClient(broker.transport, {
          clientId: 'compact-reconnect',
          onMessage: unpackMessages((message) => {
            received.push(textDecoder.decode(message.payload));
          }),
        }),
      { clientId: 'compact-reconnect' },
    );
    const publisher = createCompactPublisher(client, { maxItems: 2, maxWaitMs: 100 });
    await Promise.all([publisher.publish('rc/a', 'one', { qos: 1 }), publisher.publish('rc/a', 'two', { qos: 1 })]);
    await vi.waitFor(() => {
      expect(received).toEqual(['one', 'two']);
    });
    await publisher.close();
    await client.disconnect();
  });

  test('unpackMessages awaits async handlers before acknowledging and stops on handler or frame errors', async () => {
    const broker = createLoopbackBroker();
    const order: string[] = [];
    const gate = Promise.withResolvers<void>();
    const ends: SessionEnd[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-ack-order',
      onMessage: unpackMessages(
        async (message) => {
          const text = textDecoder.decode(message.payload);
          order.push('start:' + text);
          if (text === 'one') await gate.promise;
          order.push('end:' + text);
          // Mutating correlationData on message 1 must not affect message 2.
          if (message.correlationData !== undefined) message.correlationData[0] = 0xff;
        },
        { maxDecompressedBytes: 2048 },
      ),
      onSessionEnd(end) {
        ends.push(end);
      },
    }).connect();

    const frame = await compressPayload(packBatch(['one', 'two']), { minBytes: 0 });
    broker.deliverRaw('work', frame, 1, Uint8Array.of(7, 8));
    await vi.waitFor(() => {
      expect(order).toEqual(['start:one']);
    });
    // PUBACK must not be sent while item 1 is still pending.
    expect(broker.ackedMessageIds).toEqual([]);
    gate.resolve();
    await vi.waitFor(() => {
      expect(order).toEqual(['start:one', 'end:one', 'start:two', 'end:two']);
      expect(broker.ackedMessageIds).toHaveLength(1);
    });

    // Zip bomb frame ends the session with ERR_MQTT_RECEIVE_LIMIT without acknowledging.
    const bomb = await compressPayload(new Uint8Array(64 * 1024));
    broker.deliverRaw('work', bomb, 1);
    await vi.waitFor(() => {
      expect(ends).toHaveLength(1);
    });
    const end = ends[0];
    assert.ok(end?.kind === 'error');
    expect(isMqttError(end.error, 'ERR_MQTT_RECEIVE_LIMIT')).toBe(true);
    expect(broker.ackedMessageIds).toHaveLength(1);
    await session.disconnect().catch(() => {});
  });

  test('unpackMessages rejects corrupt compact frames with ERR_MQTT_PROTOCOL without acknowledging', async () => {
    const broker = createLoopbackBroker();
    const ends: SessionEnd[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-corrupt',
      onMessage: unpackMessages(() => {}),
      onSessionEnd(end) {
        ends.push(end);
      },
    }).connect();

    broker.deliverRaw('bad', Uint8Array.of(0x01, 0xff, 0xfe, 0xfd), 1);
    await vi.waitFor(() => {
      expect(ends).toHaveLength(1);
    });
    const end = ends[0];
    assert.ok(end?.kind === 'error');
    expect(isMqttError(end.error, 'ERR_MQTT_PROTOCOL')).toBe(true);
    expect(broker.ackedMessageIds).toEqual([]);
    await session.disconnect().catch(() => {});
  });

  test('end-to-end over local TCP socket reduces wire bytes dramatically', async () => {
    let brokerBytes = 0;
    const server = createServer((socket) => {
      const decoder = new PacketDecoder();
      let nextId = 1;
      socket.on('data', (chunk: ReadonlyBytes) => {
        brokerBytes += chunk.byteLength;
        for (const packet of decoder.push(chunk)) {
          if (packet.cmd === 'connect') {
            socket.write(encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0 }));
          } else if (packet.cmd === 'subscribe') {
            socket.write(
              encodePacket({
                cmd: 'suback',
                messageId: packet.messageId,
                granted: packet.topics.map(() => packet.qos ?? 0),
              }),
            );
          } else if (packet.cmd === 'publish') {
            if (packet.qos === 1) {
              socket.write(encodePacket({ cmd: 'puback', messageId: packet.messageId, reasonCode: 0 }));
              socket.write(
                encodePacket({
                  cmd: 'publish',
                  topic: packet.topic,
                  payload: packet.payload,
                  qos: 1,
                  dup: false,
                  retain: false,
                  messageId: nextId++,
                }),
              );
            }
          }
        }
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('Expected TCP address');

    const received: ReceivedMessage[] = [];
    const session: ClientSession = await createTcpClient({
      host: '127.0.0.1',
      port: address.port,
      clientId: 'compact-tcp-e2e',
      onMessage: unpackMessages((message) => {
        received.push(message);
      }),
    }).connect();

    try {
      await session.subscribe('sites/campus-1/sensors/telemetry', { qos: 1 });
      const publisher = createCompactPublisher(session, { maxItems: 32, maxWaitMs: 50, compress: true });
      const totalMessages = 64;
      const payloads: string[] = [];
      const pending: Promise<PublishResult>[] = [];
      for (let index = 0; index < totalMessages; index++) {
        const body = JSON.stringify({
          seq: index,
          site: 'campus-1',
          sensor: 'temp-42',
          celsius: 21.5 + (index % 5) * 0.1,
          humidity: 55.2,
          status: 'ok',
        });
        payloads.push(body);
        pending.push(publisher.publish('sites/campus-1/sensors/telemetry', body, { qos: 1 }));
      }
      await Promise.all(pending);
      await vi.waitFor(() => {
        expect(received).toHaveLength(totalMessages);
      });
      expect(received.map((entry) => textDecoder.decode(entry.payload))).toEqual(payloads);
      // Uncompressed 64 MQTT PUBLISH frames would exceed 10,000 bytes; compact batches fit well under 2,000 bytes.
      expect(brokerBytes).toBeLessThan(2000);
      await publisher.close();
    } finally {
      await session.disconnect();
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    }
  });

  test('cancels in-flight batch only when every item in the batch aborts and preserves wait option', async () => {
    const broker = createLoopbackBroker({ holdPuback: true });
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-inflight-abort',
      maxPendingPublishes: 1,
    }).connect();

    const publisher = createCompactPublisher(session, { maxItems: 2, maxWaitMs: 500, compress: false });
    const c1 = new AbortController();
    const c2 = new AbortController();
    // Fill the single pending publish slot with batch 1.
    const b1a = publisher.publish('slot', 'a1', { qos: 1, wait: true });
    const b1b = publisher.publish('slot', 'a2', { qos: 1, wait: true });
    // Batch 2 queues in session.publish waiting for room because wait: true.
    const b2a = publisher.publish('slot', 'b1', { qos: 1, wait: true, signal: c1.signal }).catch((error: unknown) => error);
    const b2b = publisher.publish('slot', 'b2', { qos: 1, wait: true, signal: c2.signal }).catch((error: unknown) => error);

    await flushMicrotasks();
    expect(broker.received).toHaveLength(1);
    // Abort both items in batch 2 while batch 2 is queued waiting on backpressure.
    c1.abort(new Error('cancel-1'));
    c2.abort(new Error('cancel-2'));
    expect(await b2a).toEqual(new Error('cancel-1'));
    expect(await b2b).toEqual(new Error('cancel-2'));

    broker.releasePubacks();
    const [r1a, r1b] = await Promise.all([b1a, b1b]);
    expect(r1a.reasonCode).toBe(0);
    expect(r1b.reasonCode).toBe(0);
    // Batch 2 was withdrawn before writing, so broker never received a second PUBLISH.
    expect(broker.received).toHaveLength(1);

    await publisher.close();
    await session.disconnect();
  });

  test('unpackMessages preserves arrival order across concurrent QoS 0 compressed and raw batches', async () => {
    const broker = createLoopbackBroker();
    const received: number[] = [];
    const session = await createTransportClient(broker.transport, {
      clientId: 'compact-qos0-order',
      onMessage: unpackMessages((message) => {
        received.push(Number(textDecoder.decode(message.payload).split(':')[0]));
      }),
    }).connect();

    const publisher = createCompactPublisher(session, { maxItems: 8, maxWaitMs: 50, compress: true });
    const total = 160;
    const pending: Promise<void>[] = [];
    for (let index = 0; index < total; index++) {
      // Alternate large compressible payloads and short raw payloads so batches mix compressed and raw frames.
      const body = index % 16 < 8 ? `${String(index)}:${'telemetry-value-'.repeat(6)}` : `${String(index)}:x`;
      pending.push(publisher.publish('qos0/stream', body, { qos: 0 }));
    }
    await publisher.flush();
    await Promise.all(pending);
    await vi.waitFor(() => {
      expect(received).toHaveLength(total);
    });
    expect(received).toEqual(Array.from({ length: total }, (_, index) => index));
    await publisher.close();
    await session.disconnect();
  });

  test('validates handler and unpackMessages options', () => {
    expect(() => unpackMessages(() => {}, { maxDecompressedBytes: 0 })).toThrow(
      expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }),
    );
    expect(() => unpackMessages(() => {}, { maxItems: 0 })).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
    expect(new MqttError('ERR_MQTT_PROTOCOL', 'test').code).toBe('ERR_MQTT_PROTOCOL');
  });
});

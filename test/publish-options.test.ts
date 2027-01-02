import { acknowledge, exchangeBroker } from './experiments/exchange-broker.js';
import { createTransportClient } from '../src/portableClient.js';
import { expect, test, vi } from 'vitest';
import { encodePacket, PacketDecoder, type ClientPacket } from '../src/codec.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { capturePublication, type PublishProperties } from '../src/publication.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

// Accepts CONNECT and answers every QoS 1 PUBLISH with a successful PUBACK. Records the packets the session sends.
async function connected(limits: Readonly<{ maxPendingPublishBytes?: number }> = {}, retainAvailable = true) {
  let deliver: Parameters<PacketTransport['listen']>[0] | undefined;
  const sent: ReadonlyDeep<ClientPacket>[] = [];
  const transport: PacketTransport = {
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet);
      if (packet.cmd === 'connect') deliver?.({ cmd: 'connack', sessionPresent: false, reasonCode: 0, retainAvailable });
      if (packet.cmd === 'publish' && packet.qos === 1) deliver?.({ cmd: 'puback', messageId: packet.messageId, reasonCode: 0 });
      return Promise.resolve();
    },
    listen(onPacket) {
      deliver = onPacket;
      return () => {};
    },
    async close() {},
  };
  const session = await connectPortable(transport, { clientId: 'publish-options', ...limits });
  return {
    session,
    count: () => sent.length,
    lastPublish: () => {
      for (let index = sent.length - 1; index >= 0; index--) {
        const packet = sent[index];
        if (packet?.cmd === 'publish') return packet;
      }
      throw new Error('Expected a PUBLISH');
    },
  };
}

const properties = {
  retain: true,
  payloadFormatIndicator: 0,
  messageExpiryInterval: 60,
  contentType: 'application/octet-stream',
  responseTopic: 'reply/7',
  correlationData: Uint8Array.of(0xc0, 0xff, 0xee),
  userProperties: [
    ['k', '1'],
    ['k', '2'],
  ],
} as const;

test('publishes a byte payload unchanged', async () => {
  const { session, lastPublish } = await connected();
  const payload = Uint8Array.of(0, 1, 0xfe, 0xff);
  await session.publish('bytes', payload);
  expect(lastPublish()).toEqual({ cmd: 'publish', topic: 'bytes', payload, retain: false });
});

test.each([0, 1] as const)('sends retain and every MQTT 5 PUBLISH property at QoS %i', async (qos) => {
  const { session, lastPublish } = await connected();
  await session.publish('props', 'hello', { qos, ...properties });
  expect(lastPublish()).toMatchObject({
    topic: 'props',
    payload: new TextEncoder().encode('hello'),
    ...properties,
    ...(qos === 1 ? { qos: 1, dup: false } : {}),
  });
});

test('treats null options like no options', async () => {
  const { session, lastPublish } = await connected();
  const none: unknown = null;
  // @ts-expect-error A JavaScript caller can pass null.
  await session.publish('t', 'x', none);
  expect(lastPublish()).toMatchObject({ cmd: 'publish', topic: 't', retain: false });
});

test('a PUBLISH property getter supplies the same value for validation, sizing and writing', async () => {
  const { session, lastPublish } = await connected();
  let reads = 0;
  await session.publish('request', 'x', {
    qos: 1,
    get responseTopic() {
      reads++;
      return reads === 1 ? 'reply/7' : 'invalid/#';
    },
  });
  expect(reads).toBe(1);
  expect(lastPublish()).toMatchObject({ responseTopic: 'reply/7' });
});

test('encodes and decodes each PUBLISH property, a byte payload and retain on the wire', () => {
  const packet: ClientPacket = { cmd: 'publish', topic: 't', payload: Uint8Array.of(0, 255), ...properties };
  // The encoder writes User Properties first, then the other properties in identifier order.
  const propertyBytes = [
    0x26,
    0,
    1,
    0x6b,
    0,
    1,
    0x31,
    0x26,
    0,
    1,
    0x6b,
    0,
    1,
    0x32,
    0x01,
    0,
    0x02,
    0,
    0,
    0,
    60,
    0x03,
    0,
    24,
    ...new TextEncoder().encode('application/octet-stream'),
    0x08,
    0,
    7,
    ...new TextEncoder().encode('reply/7'),
    0x09,
    0,
    3,
    0xc0,
    0xff,
    0xee,
  ];
  const bytes = encodePacket(packet);
  expect([...bytes]).toEqual([0x31, 3 + 1 + propertyBytes.length + 2, 0, 1, 0x74, propertyBytes.length, ...propertyBytes, 0, 255]);
  const [decoded] = new PacketDecoder().push(bytes);
  expect(decoded).toMatchObject({ cmd: 'publish', topic: 't', payload: Uint8Array.of(0, 255), ...properties });
});

test.each([
  ['a lone high surrogate', 'a\uD800b'],
  ['a lone low surrogate', '\uDC00'],
])('rejects a text payload with %s before any write', async (_name, payload) => {
  const { session, count } = await connected();
  const before = count();
  await expect(session.publish('t', payload)).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
  expect(count()).toBe(before);
  await session.publish('t', 'still active');
});

test.each([
  ['an unsupported Payload Format Indicator', (): Record<string, unknown> => ({ payloadFormatIndicator: 2 })],
  ['a Message Expiry Interval above 32 bits', (): Record<string, unknown> => ({ messageExpiryInterval: 2 ** 32 })],
  ['a fractional Message Expiry Interval', (): Record<string, unknown> => ({ messageExpiryInterval: 1.5 })],
  ['a Content Type with U+0000', (): Record<string, unknown> => ({ contentType: 'a\u0000b' })],
  ['a wildcard Response Topic', (): Record<string, unknown> => ({ responseTopic: 'reply/#' })],
  ['an empty Response Topic', (): Record<string, unknown> => ({ responseTopic: '' })],
  ['Correlation Data that is not bytes', (): Record<string, unknown> => ({ correlationData: 'abc' })],
  ['Correlation Data over 65,535 bytes', (): Record<string, unknown> => ({ correlationData: new Uint8Array(65_536) })],
  ['a User Property that is not a pair', (): Record<string, unknown> => ({ userProperties: [['k']] })],
  ['a User Property with an unpaired surrogate', (): Record<string, unknown> => ({ userProperties: [['k', '\uD800']] })],
  ['a retain flag that is not a boolean', (): Record<string, unknown> => ({ retain: 'yes' })],
  ['a signal that is not an AbortSignal at QoS 0', (): Record<string, unknown> => ({ signal: {} })],
  ['a signal that is not an AbortSignal at QoS 1', (): Record<string, unknown> => ({ qos: 1, signal: {} })],
  [
    'a byte payload marked as UTF-8 that is not UTF-8',
    (): Record<string, unknown> => ({ payloadFormatIndicator: 1, payload: Uint8Array.of(0xff) }),
  ],
])('rejects %s before any write and keeps the session usable', async (_name, make) => {
  const { session, count } = await connected();
  const before = count();
  const { payload = 'x', ...options } = make();
  const failure: unknown = await session
    // The test passes untyped values, as a JavaScript caller could.
    .publish('t', payload instanceof Uint8Array ? payload : 'x', options)
    .catch((error: unknown) => error);
  expect(failure).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
  expect(count()).toBe(before);
  await session.publish('t', 'still active');
});

test('rejects retain when the broker does not support retained messages', async () => {
  const { session, count } = await connected({}, false);
  const before = count();
  await expect(session.publish('t', 'x', { retain: true })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'Broker does not support retained messages',
  });
  expect(count()).toBe(before);
  await session.publish('t', 'x', { retain: false });
});

test('counts property bytes against the publication byte limit', async () => {
  const correlationData = new Uint8Array(100);
  // PUBLISH 'a': fixed header 2 bytes, topic 3, property length 1, Correlation Data 3 + 100, payload 1.
  const exact = 2 + 3 + 1 + 103 + 1;
  const fits = await connected({ maxPendingPublishBytes: exact });
  await fits.session.publish('a', 'x', { correlationData });
  const tight = await connected({ maxPendingPublishBytes: exact - 1 });
  await expect(tight.session.publish('a', 'x', { correlationData })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
});

test('a QoS 0 publish honors a signal that is already aborted and ignores a later abort', async () => {
  const { session, count } = await connected();
  const reason = new Error('caller gave up');
  const aborted = new AbortController();
  aborted.abort(reason);
  const before = count();
  await expect(session.publish('t', 'x', { signal: aborted.signal })).rejects.toBe(reason);
  expect(count()).toBe(before);
  const live = new AbortController();
  await session.publish('t', 'x', { signal: live.signal });
  live.abort();
  expect(count()).toBe(before + 1);
});

test('republishes a received message with its properties', async () => {
  const { session, lastPublish } = await connected();
  const received = {
    cmd: 'publish',
    topic: 'in',
    payload: Uint8Array.of(1, 2),
    qos: 0,
    dup: false,
    retain: false,
    contentType: 'c',
    subscriptionIdentifiers: [3],
  } as const;
  await session.publish('out', received.payload, received);
  expect(lastPublish()).toEqual({
    cmd: 'publish',
    topic: 'out',
    payload: Uint8Array.of(1, 2),
    retain: false,
    contentType: 'c',
  });
});

test.each([
  ['no property', (): PublishProperties => ({})],
  ['every property', (): PublishProperties => properties],
  [
    'non-ASCII strings',
    (): PublishProperties => ({ contentType: 'tëxt/π', responseTopic: 'réply/😀', userProperties: [['ключ', '値']] }),
  ],
  [
    'a property section over 127 bytes',
    (): PublishProperties => ({ correlationData: new Uint8Array(200), userProperties: [['k', 'v'.repeat(20_000)]] }),
  ],
])('admission sizes the property section the encoder writes, with %s', (_name, make) => {
  const options = make();
  const topic = 'sized';
  const payload = Uint8Array.of(1, 2, 3);
  const publication = capturePublication(topic, payload, options, true, Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, 0);
  const { retain: _retain, ...propertyFields } = options;
  const frame = encodePacket({ cmd: 'publish', topic, payload, ...propertyFields });
  let remaining = 0;
  let headerBytes = 1;
  for (let shift = 0; ; shift += 7) {
    const digit = frame[headerBytes++] ?? 0;
    remaining += (digit & 127) * 2 ** shift;
    if (digit < 128) break;
  }
  expect(headerBytes + remaining).toBe(frame.length);
  expect(publication.propertyBytes).toBe(remaining - (2 + topic.length) - payload.length);
});

test('capture keeps the QoS 2 level without adding it to a QoS 1 publication', () => {
  for (const options of [undefined, { retain: true }]) {
    expect(capturePublication('a', 'b', options, true, 100, 100, 2).qos).toBe(2);
    expect(capturePublication('a', 'b', options, true, 100, 100, 1)).not.toHaveProperty('qos');
  }
});

test('checked topic lengths agree with the wire through the MQTT string limit', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, { clientId: 'topic' }).connect();
  const payload = Uint8Array.of(1, 2, 3);
  const longest = 'a'.repeat(65_531) + '🚀';
  const wire = broker.connection(0);
  try {
    for (const topic of ['', '+', 'meter/#', 'a\u0000b', '\ud800', '\udc00', '\ud800x', '\ud800\ud800', longest + 'a']) {
      await expect(session.publish(topic, payload)).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    }
    expect(wire.frames).toHaveLength(0);
    for (const topic of ['\u0001\u007f\u0080\u07ff\u0800\ud7ff\ue000\uffff', 'a/温度/🚀/é', longest]) {
      const expected = encodePacket({ cmd: 'publish', topic, payload });
      const sent = session.publish(topic, payload);
      expect(session.status().publishing.pendingBytes).toBe(expected.length);
      await sent;
      expect(Uint8Array.from(wire.frames.at(-1) ?? [])).toEqual(expected);
    }
    const topic = 'meter/温度/🚀';
    for (const qos of [1, 2] as const) {
      const expected = encodePacket({ cmd: 'publish', topic, payload, qos, messageId: qos });
      const frame = wire.frames.length;
      const sent = session.publish(topic, payload, { qos });
      expect(session.status().publishing.pendingBytes).toBe(expected.length);
      await sent;
      expect(Uint8Array.from(wire.frames[frame] ?? [])).toEqual(expected);
    }
  } finally {
    await session.disconnect();
  }
});

test('direct QoS 0 encoding matches encodePacket across repeated topics, boundaries and UTF-8 fallbacks', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, { clientId: 'direct-qos0' }).connect();
  const wire = broker.connection(0);
  try {
    // Reject invalid topics before and after priming the single-entry topic cache.
    for (const invalid of ['', '\u0000', 'a/+', 'a/#']) {
      await expect(session.publish(invalid, 'x')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    }
    const cases: readonly (readonly [string, string | Uint8Array])[] = [
      ['bench/qos0', ''],
      ['bench/qos0', '1234567890abcdef'],
      ['bench/qos0', 'a'.repeat(128)],
      ['bench/qos0', 'b'.repeat(16_384)],
      ['bench/qos0', 'héllo/温度/🚀'],
      ['bench/qos0', 'ascii-then-€'],
      ['meter/温度/🚀', 'ascii-payload'],
      ['meter/温度/🚀', Uint8Array.of(0, 1, 2, 255)],
      ['other/topic', Uint8Array.of(9, 8, 7).subarray(1, 3)],
      ['bench/qos0', new Uint8Array(130).fill(0x5a)],
    ];
    for (const [topic, payload] of cases) {
      const bytes = typeof payload === 'string' ? new TextEncoder().encode(payload) : payload;
      const expected = encodePacket({ cmd: 'publish', topic, payload: bytes });
      await session.publish(topic, payload);
      expect(Uint8Array.from(wire.frames.at(-1) ?? [])).toEqual(expected);
    }
    for (const invalid of ['', '\u0000', 'a/+', 'a/#']) {
      await expect(session.publish(invalid, 'x')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    }
    await expect(session.publish('bench/qos0', 'ok\uD800')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    await expect(session.publish('bench/qos0', '\uDC00')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    await session.publish('bench/qos0', 'still-active');
    expect(Uint8Array.from(wire.frames.at(-1) ?? [])).toEqual(
      encodePacket({ cmd: 'publish', topic: 'bench/qos0', payload: new TextEncoder().encode('still-active') }),
    );
  } finally {
    await session.disconnect();
  }
});

test('an invalid topic is refused each time it is published without options', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, { clientId: 'invalid-topic' }).connect();
  try {
    for (let attempt = 0; attempt < 2; attempt++)
      await expect(session.publish('a/+', 'x')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    expect(broker.connection(0).frames).toEqual([]);
  } finally {
    await session.disconnect();
  }
});

test('a diagnostic observer sees a QoS 0 PUBLISH without options', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const events: unknown[] = [];
  const session = await createTransportClient(broker.transport, {
    clientId: 'observed-qos0',
    onDiagnostic(event) {
      events.push(event);
    },
  }).connect();
  try {
    events.length = 0;
    await session.publish('a', 'x');
    expect(events).toEqual([{ kind: 'packet', direction: 'outbound', command: 'publish' }]);
  } finally {
    await session.disconnect();
  }
});

test('direct QoS 0 path enforces admission and native write budget limits', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, {
    clientId: 'direct-limits',
    maxPendingPublishBytes: 100,
    maxBufferedBytes: 50,
  }).connect();
  try {
    // 2 (header) + 3 (topic 'a') + 1 (props) + 95 (payload) = 101 > 100 admission limit.
    await expect(session.publish('a', 'x'.repeat(95))).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    await expect(session.publish('a', new Uint8Array(95))).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    // 2 + 3 + 1 + 45 = 51 > 50 native write budget, <= 100 admission limit.
    await expect(session.publish('a', 'x'.repeat(45))).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    await expect(session.publish('a', new Uint8Array(45))).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    await session.publish('a', 'ok');
  } finally {
    await session.disconnect();
  }
});

test('acknowledgment fast path preserves 4-byte, 5-byte and empty-property encodings', () => {
  for (const [cmd, header, reason] of [
    ['puback', 0x40, 0x97],
    ['pubrec', 0x50, 0x97],
    ['pubrel', 0x62, 0x92],
    ['pubcomp', 0x70, 0x92],
  ] as const) {
    expect(encodePacket({ cmd, messageId: 0x0102, reasonCode: 0 })).toEqual(Uint8Array.of(header, 2, 1, 2));
    expect(encodePacket({ cmd, messageId: 0x0102, reasonCode: 0, userProperties: [] })).toEqual(Uint8Array.of(header, 2, 1, 2));
    expect(encodePacket({ cmd, messageId: 0x0102, reasonCode: reason })).toEqual(Uint8Array.of(header, 3, 1, 2, reason));
    expect(encodePacket({ cmd, messageId: 0x0102, reasonCode: reason, userProperties: [] })).toEqual(
      Uint8Array.of(header, 3, 1, 2, reason),
    );
  }
});

test.each([
  ['publish(topic, payload)', undefined],
  ['publish(topic, payload, { qos: 0 })', { qos: 0 }],
] as const)('%s keeps its admission until a refused native write has settled', async (_name, options) => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, {
    clientId: 'refused-write',
    maxBufferedBytes: 50,
    maxPendingPublishes: 1,
  }).connect();
  try {
    for (const large of ['x'.repeat(45), new Uint8Array(45)]) {
      // The first PUBLISH has 51 bytes, one more than the write budget. Its place is not free in the same turn.
      const results = await Promise.allSettled([session.publish('a', large, options), session.publish('a', 'y', options)]);
      expect(results.map((result) => (result.status === 'rejected' ? String(result.reason) : result.status))).toEqual([
        'MqttError: Exchange broker write budget exceeded',
        'MqttError: MQTT publication capacity exceeded: maxPendingPublishes. Pass wait: true to wait for a place',
      ]);
    }
    expect(broker.connection(0).frames).toEqual([]);
    await session.publish('a', 'later', options);
    expect(broker.connection(0).frames).toHaveLength(1);
  } finally {
    await session.disconnect();
  }
});

test('encodes text of up to 64 UTF-16 code units itself and longer text with TextEncoder', async () => {
  const broker = exchangeBroker({ answer: acknowledge });
  const session = await createTransportClient(broker.transport, { clientId: 'text-limit' }).connect();
  const wire = broker.connection(0);
  const encode = vi.spyOn(TextEncoder.prototype, 'encode');
  try {
    const cases: readonly (readonly [string, number])[] = [
      ['', 0],
      ['a'.repeat(63), 0],
      ['b'.repeat(64), 0],
      ['c'.repeat(65), 1],
      ['d'.repeat(4096), 1],
      ['e'.repeat(63) + 'é', 1],
      ['é' + 'f'.repeat(20), 1],
      ['g'.repeat(64) + '€', 1],
      ['😀'.repeat(32), 1],
    ];
    for (const options of [undefined, { qos: 0 }, { qos: 1 }] as const) {
      for (const [text, calls] of cases) {
        // The expected bytes come first, so that their use of TextEncoder does not count.
        const payload = new TextEncoder().encode(text);
        const qos = options?.qos ?? 0;
        encode.mockClear();
        await session.publish('limit', text, options);
        expect([text.length, qos, encode.mock.calls.length]).toEqual([text.length, qos, calls]);
        const frame = Uint8Array.from(wire.frames.at(-1) ?? []);
        const [sent] = new PacketDecoder().push(frame);
        if (sent?.cmd !== 'publish') throw new Error('Expected a PUBLISH');
        expect(sent.qos ?? 0).toBe(qos);
        // The session chose the Packet Identifier, so the expected QoS 1 frame takes it from the wire.
        expect(frame).toEqual(
          encodePacket(
            sent.qos === 1
              ? { cmd: 'publish', topic: 'limit', payload, qos: 1, messageId: sent.messageId, dup: false }
              : { cmd: 'publish', topic: 'limit', payload },
          ),
        );
      }
      for (const lone of ['h'.repeat(10) + '\uD800', 'i'.repeat(64) + '\uD800', '\uDC00' + 'j'.repeat(80)]) {
        await expect(session.publish('limit', lone, options)).rejects.toMatchObject({
          code: 'ERR_MQTT_INVALID_ARGUMENT',
          message: 'MQTT publish payload is not well-formed UTF-16',
        });
      }
    }
  } finally {
    encode.mockRestore();
    await session.disconnect();
  }
});

test('short text payloads of consecutive publications do not share bytes', () => {
  const first = capturePublication('t', 'first', undefined, true, 1000, 1000, 1).payload;
  const second = capturePublication('t', 'other', undefined, true, 1000, 1000, 1).payload;
  expect(new TextDecoder().decode(first)).toBe('first');
  expect(new TextDecoder().decode(second)).toBe('other');
  expect(first.buffer).not.toBe(second.buffer);
  expect(first.buffer.byteLength).toBe(5);
});

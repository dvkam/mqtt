import { crc32 } from 'node:zlib';
import { expect, test } from 'vitest';
import { encodePacket } from '../src/codec.js';
import {
  compactionDue,
  compactionThreshold,
  continuedJournalState,
  emptyJournalState,
  encodeFrame,
  encodeSegmentStart,
  frameBytes,
  frameHeaderBytes,
  journalFormatVersion,
  journalMirror,
  readSegment,
  recordBytes,
  recoverSegment,
  segmentBytesBound,
  segmentPrefix,
  segmentPrefixBytes,
  snapshotRecords,
  type JournalRecord,
  type JournalState,
  type SegmentOwner,
  type SegmentRecovery,
} from '../src/journalFormat.js';
import { capturePublication } from '../src/publication.js';
import { publishSize } from '../src/publicationAdmission.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';
import { utf8Length } from '../src/util/utf8.js';
import {
  below,
  canonical,
  crc,
  generateSegment,
  joined,
  random,
  randomBytes,
  rawFrame,
  rawFrameOf,
  rawPrefix,
  rawRecord,
  snapshotOf,
  type GeneratedSegment,
} from './experiments/journal-segments.js';

const generation = 7;
const nonce = Uint8Array.of(0xa1, 0xb2, 0xc3, 0xd4, 0xe5, 0xf6, 0x07, 0x18);
const otherNonce = Uint8Array.of(1, 2, 3, 4, 5, 6, 7, 8);
const owner: SegmentOwner = { processId: 4242, uptime: 360, host: 'sensor-7', token: 'c0ffee' };
const empty = emptyJournalState('sensor-7', 'mqtts://broker.example:8883');
const time = 1_764_000_000_000;

function qosOne(topic: string, payload: string | ReadonlyBytes) {
  return capturePublication(topic, payload, undefined, true, 300_000_000, 300_000_000, 1);
}

function qosTwo(topic: string, payload: string) {
  return { ...capturePublication(topic, payload, undefined, true, 1_000_000, 1_000_000, 2), qos: 2 as const };
}

function frame(batch: number, epoch: number, records: readonly JournalRecord[]): Uint8Array<ArrayBuffer> {
  return encodeFrame({ nonce, batch, epoch, time: time + batch, records });
}

/** A segment of the snapshot of `state` and one frame for each list of records, all in the epoch of `state`. */
function segment(state: JournalState, ...batches: readonly (readonly JournalRecord[])[]): Uint8Array<ArrayBuffer> {
  return joined(
    encodeSegmentStart(generation, nonce, owner, state, time),
    ...batches.map((records, index) => frame(index + 2, state.epoch, records)),
  );
}

function recovered(bytes: ReadonlyBytes, generationOf = generation): Extract<SegmentRecovery, { outcome: 'recovered' }> {
  const result = recoverSegment(bytes, generationOf);
  if (result.outcome !== 'recovered') throw new Error('Expected a recovered segment, got ' + JSON.stringify(result));
  return result;
}

function hex(bytes: ReadonlyBytes): string {
  return Buffer.from(bytes).toString('hex');
}

test('a frame and a prefix have the documented bytes', () => {
  const bytes = encodeFrame({
    nonce,
    batch: 2,
    epoch: 3,
    time: 0x01_0203_0405,
    records: [{ kind: 'delivered', messageId: 0x1234 }],
  });
  expect([...bytes]).toEqual([
    ...[0x4d, 0x51, 0x4a, 0x46], // The ASCII text MQJF.
    ...[0, 0, 0, 7], // The length of the records.
    ...[0x13, 0xa0, 0xc5, 0xeb], // The CRC-32 of every byte after it.
    ...[0xa1, 0xb2, 0xc3, 0xd4, 0xe5, 0xf6, 0x07, 0x18], // The nonce of the segment.
    ...[0, 0, 0, 2], // The batch number.
    ...[0, 0, 0, 3], // The epoch.
    ...[0, 0, 0, 1, 2, 3, 4, 5], // The time.
    ...[7, 0, 0, 0, 2, 0x12, 0x34], // One record: type 7 for delivered, a body of 2 bytes, the Packet Identifier.
  ]);
  expect(crc32('123456789')).toBe(0xcbf4_3926);
  expect(crc(Buffer.from('123456789'))).toBe(0xcbf4_3926);
  expect(bytes).toEqual(rawFrame(nonce, 2, 3, 0x01_0203_0405, rawRecord(7, [0x12, 0x34])));
  expect([...segmentPrefix(nonce)]).toEqual([0x4d, 0x51, 0x54, 0x54, 0x4a, 0x4e, 0x4c, journalFormatVersion, ...nonce]);
  expect(segmentPrefix(nonce)).toHaveLength(segmentPrefixBytes);
});

// A segment of format version 1 as this release writes it. Reading these bytes must work for as long as version 1 is
// read, whatever the PUBLISH encoder writes by then. The second assertion pins what the encoder writes today, and it is
// the one to update when the encoder changes the order of its properties.
const goldenSegment = [
  '4d5154544a4e4c01a1b2c3d4e5f607184d514a4600000116acfdd952a1b2c3d4e5f6071800000001000000030000019ab697e8000100000056000000',
  '0000000007000010920000016800000003010000000000000009000873656e736f722d370006633066666565000873656e736f722d37001b6d717474',
  '733a2f2f62726f6b65722e6578616d706c653a383838330b0000000400000e100c000000080000019ab697e7fb0d0000000302010102000000690000',
  '000000000004355f000e6f72646572732f63726561746564010242260005747261636500026162260005747261636500026364010102000151800300',
  '0a746578742f706c61696e08000e6f72646572732f7265706c696573090002cafec3a4207061796c6f61640200000012000000000000000832080001',
  '6100010000ff090000000c0007000872656c6561736564070000000200054d514a4600000068b2f351d3a1b2c3d4e5f6071800000002000000030000',
  '019ab697e8010b000000040000003c040000000201020300000002000105000000020007080000000200050200000011000000000000000932070001',
  '620001007806000000020001070000000200060d000000030202000c000000080000019ab697e8010a0000000500000004004d514a4600000005c22a',
  'bf2aa1b2c3d4e5f6071800000003000000040000019ab697e8020e00000000',
].join('');

test('a golden segment with every PUBLISH property reads to its state and is what the encoder writes', () => {
  const full = {
    ...capturePublication(
      'orders/created',
      'ä payload',
      {
        retain: true,
        payloadFormatIndicator: 1,
        messageExpiryInterval: 86_400,
        contentType: 'text/plain',
        responseTopic: 'orders/replies',
        correlationData: Uint8Array.of(0xca, 0xfe),
        userProperties: [
          ['trace', 'ab'],
          ['trace', 'cd'],
        ],
      },
      true,
      1000,
      1000,
      2,
    ),
    qos: 2 as const,
  };
  const state: JournalState = {
    ...empty,
    epoch: 3,
    established: true,
    nextSequence: 9,
    publications: [
      { sequence: 4, messageId: 258, publication: full },
      { sequence: 8, messageId: 1, publication: qosOne('a', Uint8Array.of(0, 255)) },
    ],
    releases: [{ messageId: 7, topic: 'released' }],
    delivered: [5],
    requestedQos: 2,
    grantedQos: 1,
    subscribed: true,
    connection: { sessionExpiryInterval: 3600, endedAt: time - 5 },
  };
  const later: JournalRecord[] = [
    { kind: 'connected', sessionExpiryInterval: 60 },
    { kind: 'received', messageId: 258 },
    { kind: 'acknowledged', messageId: 1 },
    { kind: 'completed', messageId: 7 },
    { kind: 'released', messageId: 5 },
    { kind: 'publication', sequence: 9, messageId: 1, publication: qosOne('b', 'x') },
    { kind: 'withdrawn', messageId: 1 },
    { kind: 'delivered', messageId: 6 },
    { kind: 'fact', requestedQos: 2, grantedQos: 2, subscribed: false },
    { kind: 'ended', time: time + 1 },
    { kind: 'epoch', epoch: 4, established: false },
  ];
  const written = joined(
    encodeSegmentStart(generation, nonce, owner, state, time),
    encodeFrame({ nonce, batch: 2, epoch: 3, time: time + 1, records: later }),
    encodeFrame({ nonce, batch: 3, epoch: 4, time: time + 2, records: [{ kind: 'closed' }] }),
  );
  const golden = Uint8Array.from(Buffer.from(goldenSegment, 'hex'));
  const snapshotEnd = encodeSegmentStart(generation, nonce, owner, state, time).length;
  expect(recovered(golden.subarray(0, snapshotEnd))).toEqual({
    outcome: 'recovered',
    nonce,
    owner,
    state,
    batches: 1,
    time,
    tail: 'clean',
    bytes: snapshotEnd,
  });
  expect(recovered(golden)).toMatchObject({
    batches: 3,
    time: time + 2,
    state: { ...empty, epoch: 4, nextSequence: 10, closed: true },
  });
  expect(hex(written)).toBe(goldenSegment);
  const byHand = joined(
    rawPrefix(nonce),
    rawFrameOf(nonce, 1, 3, time, snapshotOf(generation, owner, state)),
    rawFrameOf(nonce, 2, 3, time + 1, later),
    rawFrameOf(nonce, 3, 4, time + 2, [{ kind: 'closed' }]),
  );
  expect(hex(byHand)).toBe(goldenSegment);
});

test('a publication is stored as the PUBLISH packet the encoder writes', () => {
  const captured = capturePublication(
    'orders/created',
    Uint8Array.of(1, 2, 3),
    { retain: true, contentType: 'x', correlationData: Uint8Array.of(9) },
    true,
    1000,
    1000,
    2,
  );
  const publication = { ...captured, qos: 2 as const };
  const bytes = frame(2, 0, [{ kind: 'publication', sequence: 5, messageId: 258, publication }]);
  const packet = encodePacket({
    cmd: 'publish',
    topic: 'orders/created',
    payload: Uint8Array.of(1, 2, 3),
    qos: 2,
    messageId: 258,
    dup: false,
    retain: true,
    contentType: 'x',
    correlationData: Uint8Array.of(9),
  });
  expect(bytes.subarray(frameHeaderBytes + 5 + 8)).toEqual(packet);
  expect([...bytes.subarray(frameHeaderBytes, frameHeaderBytes + 13)]).toEqual([
    2,
    0,
    0,
    0,
    8 + packet.length,
    0,
    0,
    0,
    0,
    0,
    0,
    0,
    5,
  ]);
});

test('a stored PUBLISH with its properties in another order is read', () => {
  const start = encodeSegmentStart(generation, nonce, owner, empty, time);
  // Content Type before the User Property, where the encoder writes the User Property first.
  const reordered = Uint8Array.of(0x32, 17, 0, 1, 97, 0, 9, 11, 0x03, 0, 1, 120, 0x26, 0, 1, 107, 0, 1, 118);
  const encoded = encodePacket({
    cmd: 'publish',
    topic: 'a',
    payload: new Uint8Array(),
    qos: 1,
    messageId: 9,
    dup: false,
    retain: false,
    contentType: 'x',
    userProperties: [['k', 'v']],
  });
  expect(encoded).not.toEqual(reordered);
  expect(encoded).toHaveLength(reordered.length);
  const bytes = joined(start, rawFrame(nonce, 2, 0, time, rawRecord(2, joined(new Uint8Array(8), reordered))));
  const expected = capturePublication('a', new Uint8Array(), { contentType: 'x', userProperties: [['k', 'v']] }, true, 100, 100, 1);
  expect(recovered(bytes).state.publications).toEqual([{ sequence: 0, messageId: 9, publication: expected }]);
});

test('a recovered publication has the fields and byte counts the session resume code compares with the broker limits', () => {
  const next = random(11);
  const stored = Array.from({ length: 40 }, (_, index) => {
    const options = {
      ...(index % 2 === 0 ? {} : { retain: true, contentType: 'text/' + String(index) }),
      ...(index % 3 === 0 ? { userProperties: [['a', 'ä'.repeat(index)] as const], messageExpiryInterval: index } : {}),
      ...(index % 5 === 0 ? { correlationData: randomBytes(next, index), responseTopic: 'r' } : {}),
    };
    const qos: 1 | 2 = index % 4 === 0 ? 2 : 1;
    // Sizes on both sides of the one-byte and two-byte Remaining Length.
    const captured = capturePublication(
      'topic/' + 'µ'.repeat(index),
      randomBytes(next, index * 9),
      options,
      true,
      1_000_000,
      1_000_000,
      qos,
    );
    return { sequence: index, messageId: index + 1, publication: qos === 2 ? { ...captured, qos } : captured };
  });
  const state: JournalState = { ...empty, nextSequence: 40, publications: stored };
  const start = encodeSegmentStart(generation, nonce, owner, state, time);
  const { publications } = recovered(start).state;
  expect(publications).toEqual(stored);
  for (const { messageId, publication } of publications) {
    const { topic, payloadBytes, propertyBytes, qos = 1 } = publication;
    const packet = encodePacket({
      cmd: 'publish',
      topic,
      payload: publication.payload,
      qos,
      messageId,
      dup: false,
      retain: publication.retain,
      ...publication.properties,
    });
    expect(publishSize(utf8Length(topic), payloadBytes, propertyBytes, qos)).toBe(packet.length);
  }
  // The state holds copies, so the caller may reuse or drop the segment bytes.
  start.fill(0);
  expect(publications).toEqual(stored);
});

test('every record kind survives a frame, and each has the size recordBytes gives', () => {
  const publication = qosTwo('a/b', 'payload');
  const records: JournalRecord[] = [
    {
      kind: 'segment',
      generation: 2 ** 40 + 5,
      owner,
      clientId: 'sensor-7',
      broker: 'b',
      epoch: 2,
      established: true,
      nextSequence: 9,
    },
    { kind: 'publication', sequence: 3, messageId: 4, publication },
    { kind: 'acknowledged', messageId: 1 },
    { kind: 'received', messageId: 2 },
    { kind: 'completed', messageId: 3 },
    { kind: 'withdrawn', messageId: 4 },
    { kind: 'delivered', messageId: 5 },
    { kind: 'released', messageId: 65_535 },
    { kind: 'releasing', messageId: 6, topic: 'größe' },
    { kind: 'epoch', epoch: 3, established: false },
    { kind: 'connected', sessionExpiryInterval: 4_294_967_295 },
    { kind: 'ended', time: Number.MAX_SAFE_INTEGER },
    { kind: 'fact', requestedQos: 2, grantedQos: 1, subscribed: true },
    { kind: 'closed' },
  ];
  const bytes = encodeFrame({ nonce, batch: 1, epoch: 2, time, records });
  expect(bytes).toHaveLength(frameBytes(records));
  expect(bytes).toEqual(rawFrameOf(nonce, 1, 2, time, records));
  expect(frameBytes(records)).toBe(frameHeaderBytes + records.reduce((size, record) => size + recordBytes(record), 0));
  expect(readSegment(joined(segmentPrefix(nonce), bytes))).toEqual({
    outcome: 'read',
    nonce,
    frames: [{ nonce, batch: 1, epoch: 2, time, records }],
    offsets: [segmentPrefixBytes],
    tail: 'clean',
    bytes: segmentPrefixBytes + bytes.length,
  });
});

test('the encoder refuses a value the format cannot hold with a RangeError and with no other error', () => {
  const refused = (records: readonly JournalRecord[]): unknown => {
    try {
      frame(2, 0, records);
    } catch (error) {
      return error;
    }
    return undefined;
  };
  const publication = qosOne('a', 'b');
  const notText = {
    ...capturePublication('a', 'b', { payloadFormatIndicator: 1 }, true, 100, 100, 1),
    payload: Uint8Array.of(0xff),
  };
  const properties = {
    payloadFormatIndicator: undefined,
    messageExpiryInterval: undefined,
    contentType: undefined,
    responseTopic: 'r/+',
    correlationData: undefined,
    userProperties: undefined,
  };
  for (const records of [
    [{ kind: 'delivered', messageId: 0 }],
    [{ kind: 'delivered', messageId: 65_536 }],
    [{ kind: 'releasing', messageId: 1, topic: 'a\u0000' }],
    [{ kind: 'releasing', messageId: 1, topic: 'x'.repeat(65_536) }],
    [{ kind: 'epoch', epoch: -1, established: true }],
    [{ kind: 'ended', time: 2 ** 53 }],
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...qosTwo('a', 'b'), payloadBytes: 9 } }],
    [{ kind: 'publication', sequence: 0, messageId: 0, publication }],
    // The PUBLISH encoder refuses these with an Error or a ProtocolInputError of its own.
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, topic: 'a/#' } }],
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, topic: '' } }],
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, topic: 'a\u0000' } }],
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, properties, propertyBytes: 7 } }],
    // Byte counts that are wrong and add up, and a payload that is marked as text and is not UTF-8.
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, payloadBytes: 0, propertyBytes: 2 } }],
    [{ kind: 'publication', sequence: 0, messageId: 1, publication: notText }],
  ] satisfies JournalRecord[][]) {
    const error = refused(records);
    expect(error).toBeInstanceOf(RangeError);
    expect(Object.getPrototypeOf(error)).toBe(RangeError.prototype);
  }
  const wildcard = refused([{ kind: 'publication', sequence: 0, messageId: 1, publication: { ...publication, topic: 'a/#' } }]);
  expect(wildcard).toMatchObject({ message: 'Journal publication is not one the PUBLISH encoder writes' });
  expect(wildcard instanceof Error && wildcard.cause instanceof Error).toBe(true);
  expect(() => encodeFrame({ nonce, batch: 1.5, epoch: 0, time, records: [] })).toThrow(RangeError);
  expect(() => encodeFrame({ nonce: Uint8Array.of(1, 2, 3), batch: 2, epoch: 0, time, records: [] })).toThrow(RangeError);
  expect(() => segmentPrefix(new Uint8Array(9))).toThrow(RangeError);
  expect(() => recoverSegment(segmentPrefix(nonce), -1)).toThrow(RangeError);
});

const busy: JournalState = {
  clientId: 'sensor-7',
  broker: 'mqtts://broker.example:8883',
  epoch: 4,
  established: true,
  nextSequence: 12,
  publications: [
    { sequence: 3, messageId: 9, publication: qosTwo('a/b', 'payload') },
    { sequence: 8, messageId: 2, publication: qosOne('q1', 'x') },
  ],
  releases: [
    { messageId: 7, topic: 'released/first' },
    { messageId: 1, topic: 'released/second' },
  ],
  delivered: [5, 3],
  requestedQos: 2,
  grantedQos: 1,
  subscribed: true,
  connection: { sessionExpiryInterval: 3600, endedAt: time - 5 },
  closed: false,
};

test('a snapshot of a state recovers to that state, and a snapshot of a recovered state equals the history', () => {
  const start = encodeSegmentStart(generation, nonce, owner, busy, time);
  expect(recoverSegment(start, generation)).toEqual({
    outcome: 'recovered',
    nonce,
    owner,
    state: busy,
    batches: 1,
    time,
    tail: 'clean',
    bytes: start.length,
  });
  expect(snapshotRecords(generation, owner, busy)).toEqual(snapshotOf(generation, owner, busy));
  expect(snapshotRecords(generation, owner, busy).map((record) => record.kind)).toEqual([
    'segment',
    'connected',
    'ended',
    'fact',
    'publication',
    'publication',
    'releasing',
    'releasing',
    'delivered',
    'delivered',
  ]);
  expect(recovered(encodeSegmentStart(generation, nonce, owner, empty, time)).state).toEqual(empty);
  expect(recovered(encodeSegmentStart(generation, nonce, owner, { ...empty, closed: true }, time)).state).toEqual({
    ...empty,
    closed: true,
  });
  const next = random(3);
  for (let round = 0; round < 20; round++) {
    const generated = generateSegment(next, 6);
    const end = recovered(generated.bytes, generated.generation);
    const compacted = encodeSegmentStart(generated.generation + 1, otherNonce, generated.owner, end.state, time);
    expect(canonical(recoverSegment(compacted, generated.generation + 1))).toBe(
      canonical({ ...end, nonce: otherNonce, batches: 1, time, bytes: compacted.length }),
    );
  }
});

test('records change the state as documented', () => {
  const second = qosTwo('second', '2');
  const first = qosOne('first', '1');
  const bytes = segment(
    empty,
    [
      { kind: 'connected', sessionExpiryInterval: 60 },
      { kind: 'publication', sequence: 0, messageId: 1, publication: first },
      { kind: 'publication', sequence: 1, messageId: 2, publication: second },
      { kind: 'publication', sequence: 2, messageId: 3, publication: second },
      { kind: 'delivered', messageId: 1 },
      { kind: 'delivered', messageId: 9 },
    ],
    [],
    [
      { kind: 'received', messageId: 3 },
      { kind: 'received', messageId: 2 },
      { kind: 'acknowledged', messageId: 1 },
      { kind: 'released', messageId: 1 },
      { kind: 'fact', requestedQos: 2, grantedQos: 2, subscribed: true },
      { kind: 'publication', sequence: 3, messageId: 1, publication: first },
      { kind: 'ended', time: time + 2 },
    ],
  );
  expect(recovered(bytes)).toMatchObject({
    batches: 4,
    time: time + 4,
    state: {
      ...empty,
      established: true,
      nextSequence: 4,
      publications: [{ sequence: 3, messageId: 1, publication: first }],
      releases: [
        { messageId: 3, topic: 'second' },
        { messageId: 2, topic: 'second' },
      ],
      delivered: [9],
      requestedQos: 2,
      grantedQos: 2,
      subscribed: true,
      connection: { sessionExpiryInterval: 60, endedAt: time + 2 },
    },
  });
  const later = joined(
    bytes,
    frame(5, 0, [
      { kind: 'completed', messageId: 3 },
      { kind: 'epoch', epoch: 1, established: true },
      { kind: 'delivered', messageId: 4 },
    ]),
    frame(6, 1, []),
    frame(7, 1, [{ kind: 'closed' }]),
  );
  expect(recovered(later).state).toEqual({ ...empty, epoch: 1, established: true, nextSequence: 4, delivered: [4], closed: true });
});

test('a mirror accepts the records recovery accepts and refuses the records recovery refuses', () => {
  const next = random(8);
  for (let round = 0; round < 20; round++) {
    const generated = generateSegment(next, 6);
    const [start] = generated.states;
    if (start === undefined) throw new Error('A generated segment has a snapshot');
    const mirror = journalMirror(start.closed ? { ...start, closed: false } : start);
    for (const [index, { records }] of generated.frames.entries()) {
      if (index === 0) continue;
      for (const record of records) mirror.apply(record);
      expect(canonical(mirror.state())).toBe(canonical(generated.states[index]));
    }
  }
  const mirror = journalMirror(busy);
  expect(mirror.state()).toEqual(busy);
  const before = canonical(mirror.state());
  for (const record of [
    { kind: 'acknowledged', messageId: 99 },
    { kind: 'received', messageId: 2 },
    { kind: 'completed', messageId: 9 },
    { kind: 'released', messageId: 4 },
    { kind: 'delivered', messageId: 5 },
    { kind: 'publication', sequence: 12, messageId: 9, publication: qosOne('a', 'b') },
    { kind: 'publication', sequence: 13, messageId: 40, publication: qosOne('a', 'b') },
    { kind: 'releasing', messageId: 40, topic: 't' },
    { kind: 'ended', time },
    { kind: 'epoch', epoch: 6, established: true },
    { kind: 'segment', generation, owner, clientId: 'c', broker: 'b', epoch: 4, established: true, nextSequence: 12 },
  ] satisfies JournalRecord[]) {
    expect(() => {
      mirror.apply(record);
    }).toThrow(RangeError);
    expect(canonical(mirror.state())).toBe(before);
    // Recovery refuses the same record at the same place.
    expect(recoverSegment(segment(busy, [record]), generation)).toMatchObject({ outcome: 'unreadable' });
  }
  mirror.apply({ kind: 'closed' });
  expect(() => {
    mirror.apply({ kind: 'delivered', messageId: 40 });
  }).toThrow(RangeError);
  expect(() => journalMirror({ ...empty, closed: true })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, delivered: [5, 5] })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, releases: [{ messageId: 9, topic: 't' }] })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, nextSequence: 8 })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, delivered: [0] })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, epoch: -1 })).toThrow(RangeError);
  expect(() => journalMirror({ ...busy, clientId: 'a\u0000' })).toThrow(RangeError);
});

/** Records with values that the format cannot hold, and records that are fine when `state` allows them. */
function candidates(state: JournalState): readonly unknown[] {
  const publication = qosOne('n', 'x');
  const text = capturePublication('n', 'x', { payloadFormatIndicator: 1 }, true, 100, 100, 1);
  const next = { kind: 'publication', sequence: state.nextSequence, messageId: 40 };
  return [
    { kind: 'delivered', messageId: 0 },
    { kind: 'delivered', messageId: 70_000 },
    { kind: 'delivered', messageId: 1.5 },
    { kind: 'delivered', messageId: 41 },
    { kind: 'released', messageId: 65_536 },
    { kind: 'acknowledged', messageId: -1 },
    { kind: 'connected', sessionExpiryInterval: -1 },
    { kind: 'connected', sessionExpiryInterval: 2 ** 32 },
    { kind: 'connected', sessionExpiryInterval: 60 },
    { kind: 'ended', time: -1 },
    { kind: 'ended', time: 2 ** 53 },
    { kind: 'ended', time: 5 },
    { kind: 'fact', requestedQos: 3, grantedQos: 0, subscribed: false },
    { kind: 'fact', requestedQos: 0, grantedQos: -1, subscribed: false },
    { kind: 'fact', requestedQos: 2, grantedQos: 1, subscribed: true },
    { kind: 'epoch', epoch: state.epoch + 1, established: true },
    { kind: 'epoch', epoch: 2 ** 32, established: true },
    { ...next, publication },
    { ...next, publication: text },
    { ...next, publication: { ...publication, topic: 'a/#' } },
    { ...next, publication: { ...publication, payloadBytes: 99 } },
    { ...next, publication: { ...publication, payloadBytes: 0, propertyBytes: 2 } },
    { ...next, publication: { ...text, payload: Uint8Array.of(0xff) } },
    { ...next, messageId: 0, publication },
    { ...next, sequence: state.nextSequence + 0.5, publication },
    { kind: 'closed' },
  ];
}

test('a mirror accepts a record exactly when a frame can hold it and recovery accepts that frame', () => {
  const next = random(12);
  const wrong: string[] = [];
  let accepted = 0;
  let refused = 0;
  for (let round = 0; round < 12; round++) {
    const generated = generateSegment(next, 5);
    for (const [index, reached] of generated.states.entries()) {
      if (reached.closed) continue;
      const start = encodeSegmentStart(generation, nonce, owner, reached, time);
      for (const [number, record] of candidates(reached).entries()) {
        const mirror = journalMirror(reached);
        let taken = true;
        try {
          // The mirror takes a typed record. Reflect.apply hands it a value the type would not allow.
          Reflect.apply(mirror.apply, undefined, [record]);
        } catch (error) {
          taken = false;
          if (!(error instanceof RangeError)) wrong.push('not a RangeError');
          else if (canonical(mirror.state()) !== canonical(reached)) wrong.push('a refused record changed the mirror');
        }
        let held = false;
        try {
          const written: unknown = Reflect.apply(encodeFrame, undefined, [
            { nonce, batch: 2, epoch: reached.epoch, time, records: [record] },
          ]);
          held = written instanceof Uint8Array && recoverSegment(joined(start, written), generation).outcome === 'recovered';
        } catch (error) {
          if (!(error instanceof RangeError)) wrong.push('not a RangeError');
        }
        if (taken) accepted++;
        else refused++;
        if (taken !== held) wrong.push('round ' + String(round) + ' frame ' + String(index) + ' candidate ' + String(number));
        // A mirror that took the record still has a state that a snapshot can hold.
        if (taken && !mirror.state().closed) encodeSegmentStart(generation, nonce, owner, mirror.state(), time);
      }
    }
  }
  expect(wrong).toEqual([]);
  expect(accepted).toBeGreaterThan(100);
  expect(refused).toBeGreaterThan(500);
});

test('each value out of range is refused by the encoder and by the mirror', () => {
  const publication = qosOne('n', 'x');
  const segmentRecord = {
    kind: 'segment',
    generation,
    owner,
    clientId: 'c',
    broker: 'b',
    epoch: 0,
    established: false,
    nextSequence: 0,
  };
  const stored = { kind: 'publication', sequence: 0, messageId: 1, publication };
  const outOfRange: readonly unknown[] = [
    { kind: 'delivered', messageId: 0 },
    { kind: 'released', messageId: 65_536 },
    { kind: 'acknowledged', messageId: 1.5 },
    { kind: 'received', messageId: -1 },
    { kind: 'completed', messageId: Number.NaN },
    { kind: 'withdrawn', messageId: 2 ** 32 + 1 },
    { kind: 'releasing', messageId: 0, topic: 't' },
    { kind: 'releasing', messageId: 1, topic: 'a\u0000' },
    { kind: 'releasing', messageId: 1, topic: '\ud800' },
    { kind: 'epoch', epoch: -1, established: true },
    { kind: 'epoch', epoch: 2 ** 32, established: true },
    { kind: 'connected', sessionExpiryInterval: -1 },
    { kind: 'connected', sessionExpiryInterval: 2 ** 32 },
    { kind: 'connected', sessionExpiryInterval: 0.5 },
    { kind: 'ended', time: -1 },
    { kind: 'ended', time: 2 ** 53 },
    { kind: 'fact', requestedQos: 3, grantedQos: 0, subscribed: false },
    { kind: 'fact', requestedQos: 0, grantedQos: 3, subscribed: false },
    { ...stored, sequence: -1 },
    { ...stored, sequence: 2 ** 53 },
    { ...stored, messageId: 0 },
    { ...stored, messageId: 65_536 },
    { ...stored, publication: { ...publication, topic: 'a/#' } },
    { ...stored, publication: { ...publication, payloadBytes: 99 } },
    { ...stored, publication: { ...publication, propertyBytes: 2 } },
    { ...segmentRecord, generation: -1 },
    { ...segmentRecord, generation: 2 ** 53 },
    { ...segmentRecord, owner: { ...owner, processId: -1 } },
    { ...segmentRecord, owner: { ...owner, uptime: 2 ** 32 } },
    { ...segmentRecord, owner: { ...owner, host: 'a\u0000' } },
    { ...segmentRecord, owner: { ...owner, token: 'x'.repeat(65_536) } },
    { ...segmentRecord, clientId: '\ud800' },
    { ...segmentRecord, broker: 'a\u0000' },
    { ...segmentRecord, epoch: 2 ** 32 },
    { ...segmentRecord, nextSequence: -1 },
  ];
  const accepted: string[] = [];
  for (const record of outOfRange) {
    const mirror = journalMirror(empty);
    for (const call of [
      () => {
        Reflect.apply(encodeFrame, undefined, [{ nonce, batch: 1, epoch: 0, time, records: [record] }]);
      },
      () => {
        Reflect.apply(mirror.apply, undefined, [record]);
      },
    ]) {
      let error: unknown;
      try {
        call();
      } catch (thrown) {
        error = thrown;
      }
      if (!(error instanceof RangeError)) accepted.push(JSON.stringify(record));
    }
    expect(mirror.state()).toEqual(empty);
  }
  expect(accepted).toEqual([]);
  // A record with its value at the end of the range is written.
  expect(
    encodeFrame({ nonce, batch: 1, epoch: 0, time, records: [{ kind: 'connected', sessionExpiryInterval: 2 ** 32 - 1 }] }),
  ).toHaveLength(frameHeaderBytes + 9);
});

test('a mirror keeps its own bytes of a publication', () => {
  const payload = Uint8Array.of(1, 2, 3, 4);
  const correlationData = Uint8Array.of(9, 9);
  const captured = capturePublication('a', payload, { correlationData }, true, 100, 100, 1);
  const expected = [
    {
      sequence: 0,
      messageId: 1,
      publication: capturePublication('a', Uint8Array.of(1, 2, 3, 4), { correlationData: Uint8Array.of(9, 9) }, true, 100, 100, 1),
    },
  ];
  const mirror = journalMirror(empty);
  mirror.apply({ kind: 'publication', sequence: 0, messageId: 1, publication: captured });
  const loaded = journalMirror({ ...empty, nextSequence: 1, publications: [{ sequence: 0, messageId: 1, publication: captured }] });
  // The application reuses its buffers once the publish settled, for example after a connection loss.
  payload.fill(0xee);
  correlationData.fill(0xee);
  for (const state of [mirror.state(), loaded.state()]) {
    expect(state.publications).toEqual(expected);
    expect(recovered(encodeSegmentStart(generation, nonce, owner, state, time)).state.publications).toEqual(expected);
  }
});

test('a new writer continues a journal after a clean close and after a kill', () => {
  const connected: JournalRecord = { kind: 'connected', sessionExpiryInterval: 300 };
  // The first writer opens a connection and is killed. No ended record and no closed record follow.
  const killed = recovered(segment(empty, [connected]));
  expect(killed.state.connection).toEqual({ sessionExpiryInterval: 300, endedAt: undefined });
  // A snapshot of that state as it is cannot take the next CONNACK.
  expect(
    recoverSegment(
      joined(
        encodeSegmentStart(8, otherNonce, owner, killed.state, time),
        encodeFrame({ nonce: otherNonce, batch: 2, epoch: 0, time, records: [connected] }),
      ),
      8,
    ),
  ).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  const afterKill = continuedJournalState(killed.state, killed.time);
  expect(afterKill).toEqual({ ...killed.state, connection: { sessionExpiryInterval: 300, endedAt: time + 2 } });
  // The first writer ends the connection and closes the journal.
  const closed = recovered(segment(empty, [connected], [{ kind: 'ended', time: time + 3 }, { kind: 'closed' }]));
  expect(closed.state).toMatchObject({ closed: true, connection: { sessionExpiryInterval: 300, endedAt: time + 3 } });
  const afterClose = continuedJournalState(closed.state, closed.time);
  expect(afterClose).toEqual({ ...closed.state, closed: false });
  for (const state of [afterKill, afterClose]) {
    const next = joined(
      encodeSegmentStart(8, otherNonce, owner, state, time + 10),
      encodeFrame({ nonce: otherNonce, batch: 2, epoch: 0, time: time + 11, records: [connected] }),
    );
    expect(recovered(next, 8).state).toEqual({ ...state, connection: { sessionExpiryInterval: 300, endedAt: undefined } });
    const mirror = journalMirror(state);
    mirror.apply(connected);
    expect(mirror.state().connection).toEqual({ sessionExpiryInterval: 300, endedAt: undefined });
  }
  expect(continuedJournalState(empty, time)).toEqual(empty);
});

test('a torn tail is dropped', () => {
  const batches: JournalRecord[][] = [[{ kind: 'delivered', messageId: 1 }], [{ kind: 'delivered', messageId: 2 }]];
  const bytes = segment(empty, ...batches);
  expect(recovered(bytes)).toMatchObject({ tail: 'clean', batches: 3, bytes: bytes.length, state: { delivered: [1, 2] } });
  const secondFrame = bytes.length - frameBytes(batches[1] ?? []);
  for (const cut of [secondFrame + 1, secondFrame + frameHeaderBytes, bytes.length - 1])
    expect(recovered(bytes.subarray(0, cut))).toMatchObject({
      tail: 'torn',
      batches: 2,
      bytes: secondFrame,
      time: time + 2,
      state: { delivered: [1] },
    });
  expect(recovered(bytes.subarray(0, secondFrame))).toMatchObject({ tail: 'clean', batches: 2, bytes: secondFrame });
  const damaged = Uint8Array.from(bytes);
  damaged[bytes.length - 1] = (damaged[bytes.length - 1] ?? 0) ^ 1;
  expect(recovered(damaged)).toMatchObject({ tail: 'torn', batches: 2, state: { delivered: [1] } });
  expect(recovered(joined(bytes, new Uint8Array(4096)))).toMatchObject({ tail: 'torn', batches: 3, bytes: bytes.length });
  // A second copy of the last frame does not continue the batch numbers, and nothing valid follows it.
  expect(recovered(joined(bytes, bytes.subarray(secondFrame)))).toMatchObject({ tail: 'torn', batches: 3, bytes: bytes.length });
});

test('a segment without a valid snapshot, or of another generation, is incomplete', () => {
  const start = encodeSegmentStart(generation, nonce, owner, empty, time);
  expect(recoverSegment(new Uint8Array(), generation)).toEqual({ outcome: 'incomplete' });
  expect(recoverSegment(segmentPrefix(nonce), generation)).toEqual({ outcome: 'incomplete' });
  for (const cut of [5, 8, 12, segmentPrefixBytes + 20, start.length - 1])
    expect(recoverSegment(start.subarray(0, cut), generation)).toEqual({ outcome: 'incomplete' });
  expect(recoverSegment(new Uint8Array(4096), generation)).toEqual({ outcome: 'incomplete' });
  expect(readSegment(start.subarray(0, start.length - 1))).toEqual({ outcome: 'incomplete' });
  // A whole segment under the file name of another generation holds no state of that generation.
  const whole = segment(empty, [{ kind: 'delivered', messageId: 1 }]);
  expect(recovered(whole).batches).toBe(2);
  expect(recoverSegment(whole, generation + 1)).toEqual({ outcome: 'incomplete' });
  expect(recoverSegment(whole, generation + 2 ** 32)).toEqual({ outcome: 'incomplete' });
});

test('a damaged frame before a valid frame makes the segment unreadable', () => {
  const batches: JournalRecord[][] = [[{ kind: 'delivered', messageId: 1 }], [{ kind: 'delivered', messageId: 2 }]];
  const bytes = segment(empty, ...batches);
  const secondFrame = bytes.length - frameBytes(batches[1] ?? []);
  const firstFrame = secondFrame - frameBytes(batches[0] ?? []);
  const flipped = (offset: number) => {
    const damaged = Uint8Array.from(bytes);
    damaged[offset] = (damaged[offset] ?? 0) ^ 0x10;
    return recoverSegment(damaged, generation);
  };
  expect(flipped(firstFrame + frameHeaderBytes)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: firstFrame });
  expect(flipped(firstFrame + 5)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: firstFrame });
  expect(flipped(firstFrame + 13)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: firstFrame });
  expect(flipped(segmentPrefixBytes + 20)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: segmentPrefixBytes });
  // One frame is missing, so the frame after it has a batch number above the expected one.
  expect(recoverSegment(joined(bytes.subarray(0, firstFrame), bytes.subarray(secondFrame)), generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'damaged',
    offset: firstFrame,
  });
  // Half of batch 3, then batch 3 whole. The whole frame has the expected number, and it is not at the expected place.
  const third = bytes.subarray(secondFrame);
  expect(recoverSegment(joined(bytes.subarray(0, secondFrame), third.subarray(0, 20), third), generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'damaged',
    offset: secondFrame,
  });
  // Zeros before the snapshot move it away from its place, and the prefix nonce still names it.
  expect(
    recoverSegment(
      joined(bytes.subarray(0, segmentPrefixBytes), new Uint8Array(3), bytes.subarray(segmentPrefixBytes)),
      generation,
    ),
  ).toMatchObject({
    outcome: 'unreadable',
    reason: 'damaged',
    offset: segmentPrefixBytes,
  });
});

test('a damaged prefix is damage when the snapshot stands and incomplete when it does not', () => {
  const bytes = segment(empty, [{ kind: 'delivered', messageId: 1 }], [{ kind: 'delivered', messageId: 2 }]);
  const snapshot = encodeSegmentStart(generation, nonce, owner, empty, time);
  const withPrefix = (prefix: ReadonlyBytes, from: ReadonlyBytes = bytes) =>
    recoverSegment(joined(prefix, from.subarray(segmentPrefixBytes)), generation);
  // The text or the nonce of the prefix is damaged, and the snapshot passes its checks with the nonce it carries.
  for (const prefix of [
    new Uint8Array(16),
    joined(new Uint8Array(8), nonce),
    rawPrefix(otherNonce),
    rawPrefix(new Uint8Array(8)),
  ]) {
    expect(withPrefix(prefix)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: 0 });
    expect(withPrefix(prefix, snapshot)).toMatchObject({ outcome: 'unreadable', reason: 'damaged', offset: 0 });
  }
  // The prefix and the snapshot are both gone. The frames after them prove nothing, because the nonce is unknown.
  const headless = Uint8Array.from(bytes);
  headless.fill(0, 0, snapshot.length);
  expect(recoverSegment(headless, generation)).toEqual({ outcome: 'incomplete' });
  // A frame at the place of the snapshot that is not batch 1 is no snapshot, so it does not vouch for a nonce.
  const second = rawFrame(otherNonce, 2, 0, time, rawRecord(7, [0, 1]));
  expect(recoverSegment(joined(new Uint8Array(16), second), generation)).toEqual({ outcome: 'incomplete' });
  expect(recoverSegment(joined(segmentPrefix(nonce), second), generation)).toEqual({ outcome: 'incomplete' });
  // The prefix stands and the snapshot is damaged. The frames after it carry the nonce of the prefix.
  const snapshotless = Uint8Array.from(bytes);
  snapshotless.fill(0, segmentPrefixBytes, snapshot.length);
  expect(recoverSegment(snapshotless, generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'damaged',
    offset: segmentPrefixBytes,
  });
});

test('bytes that carry another nonce are never a frame of the segment', () => {
  const bytes = segment(empty, [{ kind: 'delivered', messageId: 1 }]);
  // The frames a deleted segment of the same generation left in reused blocks, with the next batch numbers.
  const stale = joined(
    rawFrame(otherNonce, 3, 0, time, rawRecord(7, [0, 2])),
    rawFrame(otherNonce, 4, 0, time, rawRecord(7, [0, 3])),
    rawFrame(otherNonce, 0xffff_ffff, 0, time, new Uint8Array()),
  );
  expect(recovered(joined(bytes, stale))).toMatchObject({
    tail: 'torn',
    batches: 2,
    bytes: bytes.length,
    state: { delivered: [1] },
  });
  // Zeros to the end of a block, then a block of that segment.
  expect(recovered(joined(bytes, new Uint8Array(4096 - bytes.length), stale))).toMatchObject({ tail: 'torn', batches: 2 });
  // A whole segment of another journal in the place of a snapshot that was never written reads as that segment, and
  // its generation says that it is not the one that was asked for.
  expect(recoverSegment(encodeSegmentStart(generation - 1, otherNonce, owner, empty, time), generation)).toEqual({
    outcome: 'incomplete',
  });
});

test('a frame planted in a payload does not turn a torn tail into damage', () => {
  // A party that supplies payloads can compute everything in a frame except the nonce of the segment.
  const guesses: readonly ReadonlyBytes[] = [new Uint8Array(8), Uint8Array.of(0, 0, 0, 0, 0, 0, 0, generation), otherNonce];
  const planted = joined(
    ...guesses.flatMap((guess) => [
      rawFrame(guess, 0xffff_ffff, 0, 0, new Uint8Array()),
      rawFrame(guess, 3, 0, 0, new Uint8Array()),
    ]),
  );
  const payload = new Uint8Array(6000);
  payload.set(planted, 10);
  const publication = qosOne('t', payload);
  const stored: JournalRecord = { kind: 'publication', sequence: 0, messageId: 1, publication };
  const bytes = segment(empty, [stored]);
  const snapshotEnd = encodeSegmentStart(generation, nonce, owner, empty, time).length;
  // The process dies while it writes batch 2, at each place a write can stop.
  for (let cut = snapshotEnd + 1; cut < bytes.length; cut += 97)
    expect(recoverSegment(bytes.subarray(0, cut), generation)).toMatchObject({ outcome: 'recovered', tail: 'torn', batches: 1 });
  expect(recovered(bytes).state.publications).toEqual([{ sequence: 0, messageId: 1, publication }]);
  // The publication is still stored when the next generation is written, and the process dies in that write.
  const nextNonce = Uint8Array.of(9, 8, 7, 6, 5, 4, 3, 2);
  const next = encodeSegmentStart(generation + 1, nextNonce, owner, recovered(bytes).state, time);
  for (let cut = 1; cut < next.length; cut += 97)
    expect(recoverSegment(next.subarray(0, cut), generation + 1)).toEqual({ outcome: 'incomplete' });
  expect(recovered(next, generation + 1).state.publications).toHaveLength(1);
  // A copy of the segment's own earlier frames in a payload carries the right nonce and lower batch numbers.
  const copy: JournalRecord = { kind: 'publication', sequence: 1, messageId: 2, publication: qosOne('backup', bytes) };
  const withCopy = joined(bytes, frame(3, 0, [copy]));
  for (let cut = bytes.length + 1; cut < withCopy.length; cut += 97)
    expect(recoverSegment(withCopy.subarray(0, cut), generation)).toMatchObject({ outcome: 'recovered', tail: 'torn', batches: 2 });
});

test('the search for a later frame does not compute a CRC-32 for bytes with another nonce', () => {
  // Units of 20 bytes that each look like the start of a frame that reaches to the end of the payload.
  const size = 4 * 1024 * 1024;
  const payload = new Uint8Array(size);
  const view = new DataView(payload.buffer);
  for (let offset = 0; offset + 20 <= size; offset += 20) {
    view.setUint32(offset, 0x4d51_4a46);
    view.setUint32(offset + 4, Math.max(0, size - offset - frameHeaderBytes - 64));
    view.setUint32(offset + 16, generation);
  }
  const bytes = segment(empty, [{ kind: 'publication', sequence: 0, messageId: 1, publication: qosOne('t', payload) }]);
  const started = performance.now();
  const result = recoverSegment(bytes.subarray(0, bytes.length - 1), generation);
  const elapsed = performance.now() - started;
  expect(result).toMatchObject({ outcome: 'recovered', tail: 'torn', batches: 1 });
  // One comparison for each unit takes a few milliseconds. A CRC-32 for each unit took 111 seconds for this payload.
  expect(elapsed).toBeLessThan(5000);
});

test('an unknown format version makes the segment unreadable', () => {
  const bytes = segment(empty, [{ kind: 'delivered', messageId: 1 }]);
  for (const version of [0, 2, 255]) {
    const other = Uint8Array.from(bytes);
    other[7] = version;
    expect(recoverSegment(other, generation)).toMatchObject({ outcome: 'unreadable', reason: 'version', offset: 0 });
    expect(recoverSegment(other.subarray(0, 8), generation)).toMatchObject({ outcome: 'unreadable', reason: 'version' });
    expect(recoverSegment(rawPrefix(nonce, version), generation)).toMatchObject({ outcome: 'unreadable', reason: 'version' });
  }
});

test('an unknown or malformed record makes the segment unreadable', () => {
  const start = encodeSegmentStart(generation, nonce, owner, empty, time);
  const withRecords = (...records: readonly ReadonlyBytes[]) =>
    recoverSegment(joined(start, rawFrame(nonce, 2, 0, time, joined(...records))), generation);
  expect(withRecords(rawRecord(7, [0, 1]))).toMatchObject({ outcome: 'recovered', state: { delivered: [1] } });
  for (const records of [
    [rawRecord(0)],
    [rawRecord(15)],
    [rawRecord(255, [1, 2, 3])],
    // A body that is longer or shorter than the fields of its type.
    [rawRecord(7, [0, 1, 0])],
    [rawRecord(7, [0])],
    [rawRecord(14, [0])],
    // A length that reaches past the frame.
    [Uint8Array.of(7, 0, 0, 0, 9, 0, 1)],
    [Uint8Array.of(7, 0, 0)],
    // Field values outside their range.
    [rawRecord(7, [0, 0])],
    [rawRecord(13, [3, 0, 0])],
    [rawRecord(13, [0, 0, 2])],
    [rawRecord(10, [0, 0, 0, 1, 2])],
    [rawRecord(12, [0, 0x20, 0, 0, 0, 0, 0, 0])],
    [rawRecord(9, [0, 1, 0, 1, 0xff])],
    [rawRecord(9, [0, 1, 0, 1, 0])],
  ])
    expect(withRecords(...records)).toMatchObject({ outcome: 'unreadable', reason: 'record', offset: start.length });
  expect(recoverSegment(joined(start, rawFrame(nonce, 2, 0, 2 ** 53, new Uint8Array())), generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'record',
  });
});

test('a stored packet that is not a first PUBLISH of the session makes the segment unreadable', () => {
  const start = encodeSegmentStart(generation, nonce, owner, empty, time);
  const withPacket = (packet: ReadonlyBytes) =>
    recoverSegment(joined(start, rawFrame(nonce, 2, 0, time, rawRecord(2, joined(new Uint8Array(8), packet)))), generation);
  const packet = encodePacket({
    cmd: 'publish',
    topic: 'a',
    payload: Uint8Array.of(1),
    qos: 1,
    messageId: 1,
    dup: false,
    retain: false,
  });
  expect(withPacket(packet)).toMatchObject({ outcome: 'recovered', state: { publications: [{ sequence: 0, messageId: 1 }] } });
  const changed = (index: number, value: number) => {
    const copy = Uint8Array.from(packet);
    copy[index] = value;
    return copy;
  };
  for (const stored of [
    new Uint8Array(),
    encodePacket({ cmd: 'publish', topic: 'a', payload: Uint8Array.of(1), retain: false }),
    encodePacket({ cmd: 'publish', topic: 'a', payload: Uint8Array.of(1), qos: 1, messageId: 1, dup: true, retain: false }),
    encodePacket({ cmd: 'puback', messageId: 1, reasonCode: 0 }),
    // A Topic Alias of 1 in the property section.
    Uint8Array.of(0x32, 9, 0, 1, 97, 0, 1, 3, 0x23, 0, 1, 1),
    // A Subscription Identifier, which only a broker sends.
    Uint8Array.of(0x32, 8, 0, 1, 97, 0, 1, 2, 0x0b, 1, 1),
    // The same two with the Remaining Length the packet would have without them, so only its length gives them away.
    Uint8Array.of(0x32, 7, 0, 1, 97, 0, 1, 3, 0x23, 0, 7, 1),
    Uint8Array.of(0x32, 7, 0, 1, 97, 0, 1, 2, 0x0b, 1, 1),
    // A payload that is marked as text and is not UTF-8.
    Uint8Array.of(0x32, 9, 0, 1, 97, 0, 1, 2, 0x01, 1, 0xff),
    // A Remaining Length that is not the length of the packet.
    changed(1, (packet[1] ?? 0) + 1),
    changed(1, (packet[1] ?? 0) - 1),
    // A topic with a wildcard, which the encoder refuses.
    changed(4, 0x23),
    joined(packet, Uint8Array.of(0)).subarray(0, packet.length - 1),
    packet.subarray(0, 3),
  ])
    expect(withPacket(stored)).toMatchObject({ outcome: 'unreadable', reason: 'record', offset: start.length });
});

test('a record that does not apply to the state before it makes the segment unreadable', () => {
  const publication = qosOne('a', 'b');
  const state: JournalState = {
    ...empty,
    nextSequence: 5,
    publications: [{ sequence: 2, messageId: 1, publication }],
    releases: [{ messageId: 2, topic: 'r' }],
    delivered: [3],
  };
  const segmentRecord = snapshotRecords(generation, owner, state)[0];
  if (segmentRecord === undefined) throw new Error('A snapshot starts with the segment record');
  for (const records of [
    [{ kind: 'acknowledged', messageId: 9 }],
    [{ kind: 'withdrawn', messageId: 2 }],
    [{ kind: 'received', messageId: 9 }],
    // The stored publication has QoS 1, so no PUBREC answers it.
    [{ kind: 'received', messageId: 1 }],
    [{ kind: 'completed', messageId: 1 }],
    [{ kind: 'delivered', messageId: 3 }],
    [{ kind: 'released', messageId: 4 }],
    [{ kind: 'publication', sequence: 5, messageId: 1, publication }],
    [{ kind: 'publication', sequence: 5, messageId: 2, publication }],
    [{ kind: 'publication', sequence: 4, messageId: 7, publication }],
    [{ kind: 'publication', sequence: 6, messageId: 7, publication }],
    [{ kind: 'releasing', messageId: 7, topic: 't' }],
    [{ kind: 'ended', time }],
    [
      { kind: 'connected', sessionExpiryInterval: 1 },
      { kind: 'connected', sessionExpiryInterval: 1 },
    ],
    [{ kind: 'closed' }, { kind: 'delivered', messageId: 8 }],
    [segmentRecord],
  ] satisfies JournalRecord[][])
    expect(recoverSegment(segment(state, records), generation)).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  const closed = segment(state, [{ kind: 'closed' }], [{ kind: 'delivered', messageId: 8 }]);
  expect(recoverSegment(closed, generation)).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  const snapshot = (records: readonly JournalRecord[]) =>
    recoverSegment(joined(segmentPrefix(nonce), encodeFrame({ nonce, batch: 1, epoch: 0, time, records })), generation);
  expect(snapshot([segmentRecord, { kind: 'releasing', messageId: 4, topic: 't' }])).toMatchObject({ outcome: 'recovered' });
  // A snapshot without the segment record, with it in second place, and with publications out of order.
  expect(snapshot([])).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  expect(snapshot([{ kind: 'delivered', messageId: 1 }, segmentRecord])).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  for (const sequences of [[3, 3], [3, 2], [5]])
    expect(
      snapshot([
        segmentRecord,
        ...sequences.map((sequence, index) => ({ kind: 'publication' as const, sequence, messageId: index + 1, publication })),
      ]),
    ).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  // A releasing record that repeats the identifier of a publication, and one that repeats another releasing record.
  expect(
    snapshot([
      segmentRecord,
      { kind: 'publication', sequence: 0, messageId: 1, publication },
      { kind: 'releasing', messageId: 1, topic: 't' },
    ]),
  ).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  expect(
    snapshot([segmentRecord, { kind: 'releasing', messageId: 4, topic: 't' }, { kind: 'releasing', messageId: 4, topic: 'u' }]),
  ).toMatchObject({ outcome: 'unreadable', reason: 'record' });
  expect(
    snapshot([
      segmentRecord,
      { kind: 'releasing', messageId: 1, topic: 't' },
      { kind: 'publication', sequence: 0, messageId: 1, publication },
    ]),
  ).toMatchObject({ outcome: 'unreadable', reason: 'record' });
});

test('a frame or an epoch record of the wrong epoch makes the segment unreadable', () => {
  const state: JournalState = { ...empty, epoch: 3 };
  const start = encodeSegmentStart(generation, nonce, owner, state, time);
  const next = frame(2, 3, [
    { kind: 'epoch', epoch: 4, established: true },
    { kind: 'delivered', messageId: 1 },
  ]);
  expect(recovered(joined(start, next, frame(3, 4, []))).state).toMatchObject({ epoch: 4, delivered: [1] });
  for (const epoch of [2, 4])
    expect(recoverSegment(joined(start, frame(2, epoch, [])), generation)).toMatchObject({
      outcome: 'unreadable',
      reason: 'epoch',
      offset: start.length,
    });
  expect(recoverSegment(joined(start, next, frame(3, 3, [])), generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'epoch',
    offset: start.length + next.length,
  });
  for (const epoch of [3, 5, 0])
    expect(recoverSegment(joined(start, frame(2, 3, [{ kind: 'epoch', epoch, established: true }])), generation)).toMatchObject({
      outcome: 'unreadable',
      reason: 'epoch',
    });
  const snapshot = joined(segmentPrefix(nonce), frame(1, 2, snapshotRecords(generation, owner, state)));
  expect(recoverSegment(snapshot, generation)).toMatchObject({
    outcome: 'unreadable',
    reason: 'epoch',
    offset: segmentPrefixBytes,
  });
});

test('a writer that compacts when the rule says so keeps a segment within the bound', () => {
  expect(compactionThreshold(0)).toBe(1024 * 1024);
  expect(compactionThreshold(1024 * 1024)).toBe(4 * 1024 * 1024);
  expect(compactionDue(1024 * 1024, 100)).toBe(false);
  expect(compactionDue(1024 * 1024 + 1, 100)).toBe(true);
  expect(compactionDue(2 * 1024 * 1024, 600_000)).toBe(false);
  const next = random(5);
  const largestFrame = 300_000;
  let largest = 0;
  for (let round = 0; round < 200; round++) {
    const snapshotBytes = below(next, 800_000);
    let segmentBytes = snapshotBytes;
    while (!compactionDue(segmentBytes, snapshotBytes)) {
      segmentBytes += 1 + below(next, largestFrame);
      largest = Math.max(largest, segmentBytes - segmentBytesBound(snapshotBytes, largestFrame));
    }
  }
  expect(largest).toBeLessThanOrEqual(0);
  expect(largest).toBeGreaterThan(-largestFrame);
});

// The property tests below use fixed seeds. Their segments come from test/experiments/journal-segments.ts, which writes
// the bytes itself and shares no code with the module. MQTT_TEST_JOURNAL_SEGMENTS sets the number of generated segments,
// and with it every bit of every byte is flipped where the default run flips one bit of each byte:
//   MQTT_TEST_JOURNAL_SEGMENTS=300 pnpm -s test test/journal-format.test.ts
const requested = Number(process.env['MQTT_TEST_JOURNAL_SEGMENTS'] ?? 0);
const exhaustive = Number.isSafeInteger(requested) && requested > 0;
const segmentCount = exhaustive ? requested : 10;
const propertyTimeout = exhaustive ? 3_600_000 : 20_000;

function generated(seed: number): GeneratedSegment[] {
  const next = random(seed);
  return Array.from({ length: segmentCount }, () => generateSegment(next, 2 + below(next, 7)));
}

/** What a recovery must return when the first `frames` frames of `generatedSegment` are intact and the rest is a torn tail. */
function prefixOf(generatedSegment: GeneratedSegment, frames: number, clean: boolean): string {
  if (frames === 0) return canonical({ outcome: 'incomplete' });
  return canonical({
    outcome: 'recovered',
    nonce: generatedSegment.nonce,
    owner: generatedSegment.owner,
    state: generatedSegment.states[frames - 1],
    batches: frames,
    time: generatedSegment.frames[frames - 1]?.time,
    tail: clean ? 'clean' : 'torn',
    bytes: generatedSegment.ends[frames - 1],
  });
}

function outcome(bytes: ReadonlyBytes, generationOf: number): string {
  const result = recoverSegment(bytes, generationOf);
  return canonical(result.outcome === 'unreadable' ? { ...result, detail: undefined } : result);
}

/** Whether `result` is one of the states a commit of `generatedSegment` made durable, or a refusal. */
function committed(result: SegmentRecovery, generatedSegment: GeneratedSegment): boolean {
  if (result.outcome !== 'recovered') return true;
  return (
    canonical(result.state) === canonical(generatedSegment.states[result.batches - 1]) &&
    result.bytes === generatedSegment.ends[result.batches - 1]
  );
}

test('the encoder writes the bytes of a writer that follows the document', () => {
  let frames = 0;
  for (const generatedSegment of generated(9)) {
    const [first, ...later] = generatedSegment.frames;
    const [state] = generatedSegment.states;
    if (first === undefined || state === undefined) throw new Error('A generated segment has a snapshot');
    const parts = [
      encodeSegmentStart(generatedSegment.generation, generatedSegment.nonce, generatedSegment.owner, state, first.time),
      ...later.map((value) => encodeFrame({ nonce: generatedSegment.nonce, ...value })),
    ];
    frames += parts.length;
    expect(hex(joined(...parts))).toBe(hex(generatedSegment.bytes));
  }
  expect(frames).toBeGreaterThan(segmentCount * 2);
});

test('every truncation of a segment recovers the frames that are whole', { timeout: propertyTimeout }, () => {
  const wrong: string[] = [];
  let cases = 0;
  for (const [index, generatedSegment] of generated(1).entries()) {
    expect(outcome(generatedSegment.bytes, generatedSegment.generation)).toBe(
      prefixOf(generatedSegment, generatedSegment.ends.length, true),
    );
    for (let cut = 0; cut <= generatedSegment.bytes.length; cut++) {
      const frames = generatedSegment.ends.filter((end) => end <= cut).length;
      const clean = frames > 0 && generatedSegment.ends[frames - 1] === cut;
      cases++;
      if (
        outcome(generatedSegment.bytes.subarray(0, cut), generatedSegment.generation) !== prefixOf(generatedSegment, frames, clean)
      )
        wrong.push('segment ' + String(index) + ' cut at ' + String(cut));
    }
  }
  expect(wrong).toEqual([]);
  expect(cases).toBeGreaterThan(segmentCount * 300);
});

test('a flipped bit is a torn tail in the last frame and a refusal anywhere else', { timeout: propertyTimeout }, () => {
  const next = random(2);
  const wrong: string[] = [];
  let cases = 0;
  for (const [index, generatedSegment] of generated(2).entries()) {
    const last = generatedSegment.ends.length;
    for (let offset = 0; offset < generatedSegment.bytes.length; offset++) {
      const at = generatedSegment.ends.findIndex((end) => offset < end) + 1;
      const start = at === 1 ? segmentPrefixBytes : (generatedSegment.ends[at - 2] ?? 0);
      let expected: string;
      // A flip in the text or the nonce of the prefix leaves a snapshot that passes its checks with its own nonce.
      if (offset < segmentPrefixBytes && offset !== 7)
        expected = canonical({ outcome: 'unreadable', reason: 'damaged', offset: 0 });
      else if (offset === 7) expected = canonical({ outcome: 'unreadable', reason: 'version', offset: 0 });
      else if (at < last) expected = canonical({ outcome: 'unreadable', reason: 'damaged', offset: start });
      else expected = prefixOf(generatedSegment, last - 1, false);
      for (const bit of exhaustive ? [0, 1, 2, 3, 4, 5, 6, 7] : [below(next, 8)]) {
        const damaged = Uint8Array.from(generatedSegment.bytes);
        damaged[offset] = (damaged[offset] ?? 0) ^ (1 << bit);
        cases++;
        if (outcome(damaged, generatedSegment.generation) !== expected)
          wrong.push('segment ' + String(index) + ' byte ' + String(offset) + ' bit ' + String(bit));
      }
    }
  }
  expect(wrong).toEqual([]);
  expect(cases).toBeGreaterThan(segmentCount * 300);
});

test('zeros, noise and frames of another segment after a frame are a torn tail', { timeout: propertyTimeout }, () => {
  const next = random(4);
  const wrong: string[] = [];
  const segments = generated(4);
  for (const [index, generatedSegment] of segments.entries()) {
    const other = segments[(index + 1) % segments.length] ?? generatedSegment;
    for (let frames = 0; frames <= generatedSegment.ends.length; frames++) {
      const kept = generatedSegment.bytes.subarray(0, frames === 0 ? segmentPrefixBytes : generatedSegment.ends[frames - 1]);
      const noise = randomBytes(next, 1 + below(next, 600));
      const tails = [
        new Uint8Array(1 + below(next, 5000)),
        noise,
        // The frames of another segment from the same place on, as a file system may leave them in blocks it reused.
        other === generatedSegment ? noise : joined(noise.subarray(0, 1), other.bytes.subarray(segmentPrefixBytes)),
        // The same frames with the batch numbers this segment would continue with.
        joined(...[1, 2, 3].map((ahead) => rawFrame(other.nonce, frames + ahead, 0, 1, rawRecord(7, [0, ahead])))),
        // The header of the next frame cut short, then zeros.
        joined(
          generatedSegment.bytes.subarray(kept.length, kept.length + below(next, frameHeaderBytes)),
          new Uint8Array(below(next, 100)),
        ),
      ];
      for (const [kind, tail] of tails.entries()) {
        // A whole frame of another segment at the place of the snapshot would need a prefix and a frame header that
        // one write of 52 bytes tore apart, which the format does not defend against.
        if (kind === 3 && (other === generatedSegment || frames === 0)) continue;
        const clean = tail.length === 0;
        if (outcome(joined(kept, tail), generatedSegment.generation) !== prefixOf(generatedSegment, frames, clean))
          wrong.push('segment ' + String(index) + ' after frame ' + String(frames) + ' tail ' + String(kind));
      }
    }
    if (generatedSegment.ends.length > 2) {
      // Zeros stand in place of a frame in the middle. The frames after it prove that a commit covered it.
      const [first = 0, second = 0] = generatedSegment.ends;
      const holed = Uint8Array.from(generatedSegment.bytes);
      holed.fill(0, first, second);
      if (outcome(holed, generatedSegment.generation) !== canonical({ outcome: 'unreadable', reason: 'damaged', offset: first }))
        wrong.push('segment ' + String(index) + ' hole');
    }
  }
  expect(wrong).toEqual([]);
});

test('no damage recovers a state that no commit made durable', { timeout: propertyTimeout }, () => {
  const next = random(6);
  const wrong: string[] = [];
  for (const [index, generatedSegment] of generated(6).entries()) {
    for (let round = 0; round < (exhaustive ? 2000 : 400); round++) {
      const damaged = Uint8Array.from(generatedSegment.bytes);
      const kind = below(next, 4);
      const from = below(next, damaged.length);
      const to = Math.min(damaged.length, from + 1 + below(next, 64));
      if (kind === 0) for (let offset = from; offset < to; offset++) damaged[offset] = below(next, 256);
      else if (kind === 1) damaged.fill(0, from, to);
      else if (kind === 2) damaged.copyWithin(from, below(next, damaged.length), damaged.length);
      else
        for (let flips = 1 + below(next, 4); flips > 0; flips--) {
          const offset = below(next, damaged.length);
          damaged[offset] = (damaged[offset] ?? 0) ^ (1 << below(next, 8));
        }
      const cut = next() < 0.3 ? damaged.subarray(0, below(next, damaged.length + 1)) : damaged;
      if (!committed(recoverSegment(cut, generatedSegment.generation), generatedSegment))
        wrong.push('segment ' + String(index) + ' round ' + String(round));
    }
  }
  expect(wrong).toEqual([]);
});

import { encodePacket } from '../../src/codec.js';
import type { JournalRecord, JournalState, SegmentOwner, StoredPublication, StoredRelease } from '../../src/journalFormat.js';
import { capturePublication } from '../../src/publication.js';
import type { ReadonlyBytes } from '../../src/util/bytes.js';

// Test support for the journal format. The package does not export it.
//
// This file writes segments byte by byte from docs/journal.md and keeps the state each frame must lead to. It imports
// only types from the module under test, so an error that the module's encoder and decoder share cannot pass here. The
// PUBLISH packets come from the client's codec, which the format names as their encoding.

/** A source of numbers in [0, 1) that repeats for a seed (mulberry32). */
export function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), state | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 0x1_0000_0000;
  };
}

/** A whole number from 0 up to and without `limit`. */
export function below(next: () => number, limit: number): number {
  return Math.floor(next() * limit);
}

function pick<Item>(next: () => number, items: readonly Item[]): Item | undefined {
  return items[below(next, items.length)];
}

/** `count` bytes from `next`. */
export function randomBytes(next: () => number, count: number): Uint8Array<ArrayBuffer> {
  return Uint8Array.from({ length: count }, () => below(next, 256));
}

const crcTable = Uint32Array.from({ length: 256 }, (_, index) => {
  let value = index;
  for (let bit = 0; bit < 8; bit++) value = (value & 1) === 1 ? 0xedb8_8320 ^ (value >>> 1) : value >>> 1;
  return value >>> 0;
});

/** CRC-32 with the polynomial 0xEDB88320, computed here and not by the function the module calls. */
export function crc(bytes: ReadonlyBytes): number {
  let value = 0xffff_ffff;
  for (const byte of bytes) value = (crcTable[(value ^ byte) & 255] ?? 0) ^ (value >>> 8);
  return (value ^ 0xffff_ffff) >>> 0;
}

/** `parts` one after the other. */
export function joined(...parts: readonly ReadonlyBytes[]): Uint8Array<ArrayBuffer> {
  const bytes = new Uint8Array(parts.reduce((size, part) => size + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.length;
  }
  return bytes;
}

function uint16(value: number): Uint8Array<ArrayBuffer> {
  return Uint8Array.of(value >>> 8, value & 255);
}

function uint32(value: number): Uint8Array<ArrayBuffer> {
  return Uint8Array.of(Math.floor(value / 2 ** 24) & 255, (value >>> 16) & 255, (value >>> 8) & 255, value & 255);
}

function uint64(value: number): Uint8Array<ArrayBuffer> {
  return joined(uint32(Math.floor(value / 2 ** 32)), uint32(value % 2 ** 32));
}

const encoder = new TextEncoder();

function text(value: string): Uint8Array<ArrayBuffer> {
  const bytes = encoder.encode(value);
  return joined(uint16(bytes.length), bytes);
}

/** One raw record: the type byte, the length of the body and the body. */
export function rawRecord(type: number, body: readonly number[] | ReadonlyBytes = []): Uint8Array<ArrayBuffer> {
  return joined(Uint8Array.of(type), uint32(body.length), Uint8Array.from(body));
}

/** The sixteen bytes that start a segment. */
export function rawPrefix(nonce: ReadonlyBytes, version = 1): Uint8Array<ArrayBuffer> {
  return joined(Uint8Array.of(0x4d, 0x51, 0x54, 0x54, 0x4a, 0x4e, 0x4c, version), nonce);
}

/** A frame from raw record bytes. A test also uses it for frames the module refuses to write. */
export function rawFrame(
  nonce: ReadonlyBytes,
  batch: number,
  epoch: number,
  time: number,
  records: ReadonlyBytes,
): Uint8Array<ArrayBuffer> {
  const checked = joined(nonce, uint32(batch), uint32(epoch), uint64(time), records);
  return joined(Uint8Array.of(0x4d, 0x51, 0x4a, 0x46), uint32(records.length), uint32(crc(checked)), checked);
}

/** The PUBLISH packet of a first transmission, from the client's encoder. */
export function publishPacket({
  publication,
  messageId,
}: Pick<StoredPublication, 'publication' | 'messageId'>): Uint8Array<ArrayBuffer> {
  const { topic, payload, retain, properties, qos = 1 } = publication;
  return encodePacket({ cmd: 'publish', topic, payload, qos, messageId, dup: false, retain, ...properties });
}

/** The raw bytes of `record`, written from the record table in docs/journal.md. */
export function rawRecordOf(record: JournalRecord): Uint8Array<ArrayBuffer> {
  let type: number;
  let body: ReadonlyBytes;
  switch (record.kind) {
    case 'segment':
      type = 1;
      body = joined(
        uint64(record.generation),
        uint32(record.owner.processId),
        uint32(record.owner.uptime),
        uint32(record.epoch),
        Uint8Array.of(record.established ? 1 : 0),
        uint64(record.nextSequence),
        text(record.owner.host),
        text(record.owner.token),
        text(record.clientId),
        text(record.broker),
      );
      break;
    case 'publication':
      type = 2;
      body = joined(uint64(record.sequence), publishPacket(record));
      break;
    case 'acknowledged':
      type = 3;
      body = uint16(record.messageId);
      break;
    case 'received':
      type = 4;
      body = uint16(record.messageId);
      break;
    case 'completed':
      type = 5;
      body = uint16(record.messageId);
      break;
    case 'withdrawn':
      type = 6;
      body = uint16(record.messageId);
      break;
    case 'delivered':
      type = 7;
      body = uint16(record.messageId);
      break;
    case 'released':
      type = 8;
      body = uint16(record.messageId);
      break;
    case 'releasing':
      type = 9;
      body = joined(uint16(record.messageId), text(record.topic));
      break;
    case 'epoch':
      type = 10;
      body = joined(uint32(record.epoch), Uint8Array.of(record.established ? 1 : 0));
      break;
    case 'connected':
      type = 11;
      body = uint32(record.sessionExpiryInterval);
      break;
    case 'ended':
      type = 12;
      body = uint64(record.time);
      break;
    case 'fact':
      type = 13;
      body = Uint8Array.of(record.requestedQos, record.grantedQos, record.subscribed ? 1 : 0);
      break;
    case 'closed':
      type = 14;
      body = new Uint8Array();
      break;
  }
  return rawRecord(type, body);
}

/** The raw frame of `records`. */
export function rawFrameOf(
  nonce: ReadonlyBytes,
  batch: number,
  epoch: number,
  time: number,
  records: readonly JournalRecord[],
): Uint8Array<ArrayBuffer> {
  return rawFrame(nonce, batch, epoch, time, joined(...records.map(rawRecordOf)));
}

/** The records of a snapshot in the order docs/journal.md gives. */
export function snapshotOf(generation: number, owner: SegmentOwner, state: JournalState): JournalRecord[] {
  const { clientId, broker, epoch, established, nextSequence, connection, requestedQos, grantedQos, subscribed } = state;
  const records: JournalRecord[] = [{ kind: 'segment', generation, owner, clientId, broker, epoch, established, nextSequence }];
  if (connection !== undefined) records.push({ kind: 'connected', sessionExpiryInterval: connection.sessionExpiryInterval });
  if (connection?.endedAt !== undefined) records.push({ kind: 'ended', time: connection.endedAt });
  if (requestedQos > 0 || grantedQos > 0 || subscribed) records.push({ kind: 'fact', requestedQos, grantedQos, subscribed });
  for (const { sequence, messageId, publication } of state.publications)
    records.push({ kind: 'publication', sequence, messageId, publication });
  for (const { messageId, topic } of state.releases) records.push({ kind: 'releasing', messageId, topic });
  for (const messageId of state.delivered) records.push({ kind: 'delivered', messageId });
  return records;
}

/** A segment with the state a recovery must return after each of its frames. */
export interface GeneratedSegment {
  readonly generation: number;
  readonly nonce: ReadonlyBytes;
  readonly owner: SegmentOwner;
  readonly bytes: ReadonlyBytes;
  /** The offset after frame k, at index k - 1. */
  readonly ends: readonly number[];
  /** The state after frame k, at index k - 1. */
  readonly states: readonly JournalState[];
  /** The frames as the values the module's encoder takes, for a comparison of its bytes with `bytes`. */
  readonly frames: readonly Readonly<{ batch: number; epoch: number; time: number; records: readonly JournalRecord[] }>[];
}

/** The session state as plain values. It follows the record meanings in docs/journal.md. */
interface Model {
  clientId: string;
  broker: string;
  epoch: number;
  established: boolean;
  nextSequence: number;
  publications: StoredPublication[];
  releases: StoredRelease[];
  delivered: number[];
  requestedQos: 0 | 1 | 2;
  grantedQos: 0 | 1 | 2;
  subscribed: boolean;
  connection: { sessionExpiryInterval: number; endedAt: number | undefined } | undefined;
  closed: boolean;
}

function snapshot(model: JournalState): JournalState {
  return {
    ...model,
    publications: [...model.publications],
    releases: [...model.releases],
    delivered: [...model.delivered],
    connection: model.connection === undefined ? undefined : { ...model.connection },
  };
}

function qosLevel(next: () => number): 0 | 1 | 2 {
  const value = below(next, 3);
  return value === 0 ? 0 : value === 1 ? 1 : 2;
}

const topics = ['a', 'sensor/7/temperature', 'größe/µ', 'x'.repeat(130)];

/**
 * Generate a segment of `frames` frames. The snapshot holds the state after some earlier history, so it has gaps in its
 * sequence numbers, releases and inbound identifiers. Some payloads hold bytes that look like frames. One kind is a frame
 * with another nonce and a high or the next batch number, as a party that supplies payloads could plant it. The other is
 * a copy of an earlier frame of this segment, as an application that publishes its own journal file would store it.
 */
export function generateSegment(next: () => number, frames: number): GeneratedSegment {
  const generation = 1 + below(next, 2 ** 40);
  const nonce = randomBytes(next, 8);
  const owner: SegmentOwner = {
    processId: below(next, 2 ** 22),
    uptime: below(next, 2 ** 20),
    host: 'host-' + String(below(next, 99)),
    token: String(below(next, 2 ** 31)),
  };
  const model: Model = {
    clientId: 'client-' + String(below(next, 99)),
    broker: 'mqtts://broker.example:8883',
    epoch: below(next, 4),
    established: false,
    nextSequence: 0,
    publications: [],
    releases: [],
    delivered: [],
    requestedQos: 0,
    grantedQos: 0,
    subscribed: false,
    connection: undefined,
    closed: false,
  };
  const parts: ReadonlyBytes[] = [];

  function payload(): string | Uint8Array {
    const kind = next();
    if (kind < 0.3) return 'payload ' + String(below(next, 1000));
    const filler = randomBytes(next, below(next, 200));
    if (kind < 0.45) return joined(filler, rawFrame(randomBytes(next, 8), 0xffff_ffff, model.epoch, 0, new Uint8Array()), filler);
    if (kind < 0.6) return joined(filler, rawFrame(randomBytes(next, 8), parts.length + 1, model.epoch, 0, rawRecord(7, [0, 1])));
    if (kind < 0.7) return joined(filler, pick(next, parts.slice(1)) ?? filler);
    return filler;
  }

  function publication(): StoredPublication['publication'] {
    const content = payload();
    const options =
      next() < 0.5
        ? {}
        : {
            ...(next() < 0.5 ? { retain: true } : {}),
            ...(typeof content === 'string' && next() < 0.5 ? { payloadFormatIndicator: 1 as const } : {}),
            ...(next() < 0.4 ? { messageExpiryInterval: below(next, 100_000) } : {}),
            ...(next() < 0.4 ? { contentType: 'application/octet-stream' } : {}),
            ...(next() < 0.3 ? { responseTopic: 'replies/' + String(below(next, 9)) } : {}),
            ...(next() < 0.3 ? { correlationData: randomBytes(next, 1 + below(next, 8)) } : {}),
            ...(next() < 0.3 ? { userProperties: [['key', 'value ' + String(below(next, 9))] as const, ['k', ''] as const] } : {}),
          };
    const qos = next() < 0.5 ? 1 : 2;
    const captured = capturePublication(pick(next, topics) ?? 'a', content, options, true, 1_000_000, 1_000_000, qos);
    return qos === 2 ? { ...captured, qos } : captured;
  }

  /** One change the model allows in its current state, applied to the model and returned as the record a writer appends. */
  function step(time: number): JournalRecord | undefined {
    const choice = below(next, 12);
    const stored = pick(next, model.publications);
    const release = pick(next, model.releases);
    const inbound = pick(next, model.delivered);
    if (choice <= 2) {
      // A small identifier range makes freed identifiers return soon.
      const messageId = 1 + below(next, 24);
      if (
        model.publications.some((entry) => entry.messageId === messageId) ||
        model.releases.some((entry) => entry.messageId === messageId)
      )
        return undefined;
      const entry = { sequence: model.nextSequence, messageId, publication: publication() };
      model.nextSequence += 1;
      model.publications.push(entry);
      return { kind: 'publication', ...entry };
    }
    if (choice === 3 && stored !== undefined) {
      model.publications = model.publications.filter((entry) => entry !== stored);
      return { kind: next() < 0.8 ? 'acknowledged' : 'withdrawn', messageId: stored.messageId };
    }
    if (choice === 4 && stored?.publication.qos === 2) {
      model.publications = model.publications.filter((entry) => entry !== stored);
      model.releases.push({ messageId: stored.messageId, topic: stored.publication.topic });
      return { kind: 'received', messageId: stored.messageId };
    }
    if (choice === 5 && release !== undefined) {
      model.releases = model.releases.filter((entry) => entry !== release);
      return { kind: 'completed', messageId: release.messageId };
    }
    if (choice === 6) {
      const messageId = 1 + below(next, 6);
      if (model.delivered.includes(messageId)) return undefined;
      model.delivered.push(messageId);
      return { kind: 'delivered', messageId };
    }
    if (choice === 7 && inbound !== undefined) {
      model.delivered = model.delivered.filter((messageId) => messageId !== inbound);
      return { kind: 'released', messageId: inbound };
    }
    if (choice === 8) {
      if (model.connection !== undefined && model.connection.endedAt === undefined) {
        model.connection = { ...model.connection, endedAt: time };
        return { kind: 'ended', time };
      }
      const sessionExpiryInterval = below(next, 5000);
      model.established = true;
      model.connection = { sessionExpiryInterval, endedAt: undefined };
      return { kind: 'connected', sessionExpiryInterval };
    }
    if (choice === 9) {
      model.requestedQos = qosLevel(next);
      model.grantedQos = qosLevel(next);
      model.subscribed = next() < 0.5;
      return { kind: 'fact', requestedQos: model.requestedQos, grantedQos: model.grantedQos, subscribed: model.subscribed };
    }
    if (choice === 10 && next() < 0.3) {
      model.epoch += 1;
      model.established = next() < 0.5;
      model.publications = [];
      model.releases = [];
      model.delivered = [];
      model.requestedQos = 0;
      model.grantedQos = 0;
      model.subscribed = false;
      model.connection = undefined;
      return { kind: 'epoch', epoch: model.epoch, established: model.established };
    }
    return undefined;
  }

  let time = 1_764_000_000_000 + below(next, 1_000_000);
  for (let index = below(next, 30); index > 0; index--) step(time);
  const first = snapshotOf(generation, owner, model);
  parts.push(rawPrefix(nonce), rawFrameOf(nonce, 1, model.epoch, time, first));
  const ends = [parts.reduce((size, part) => size + part.length, 0)];
  const states = [snapshot(model)];
  const frameValues = [{ batch: 1, epoch: model.epoch, time, records: first }];
  for (let batch = 2; batch <= frames; batch++) {
    time += 1 + below(next, 5000);
    const { epoch } = model;
    const records: JournalRecord[] = [];
    for (let index = below(next, 7); index > 0; index--) {
      const record = step(time);
      if (record !== undefined) records.push(record);
    }
    if (batch === frames && next() < 0.2) {
      model.closed = true;
      records.push({ kind: 'closed' });
    }
    const frame = rawFrameOf(nonce, batch, epoch, time, records);
    parts.push(frame);
    ends.push((ends.at(-1) ?? 0) + frame.length);
    states.push(snapshot(model));
    frameValues.push({ batch, epoch, time, records });
  }
  return { generation, nonce, owner, bytes: joined(...parts), ends, states, frames: frameValues };
}

/** A text that is equal for equal values, whatever the order of their keys. A key with the value undefined is left out. */
export function canonical(value: unknown): string {
  if (value instanceof Uint8Array) return 'bytes:' + Buffer.from(value).toString('hex');
  if (Array.isArray(value)) {
    const items: readonly unknown[] = value;
    return '[' + items.map(canonical).join(',') + ']';
  }
  if (typeof value === 'object' && value !== null) {
    const fields = new Map<string, unknown>(Object.entries(value));
    const parts: string[] = [];
    for (const key of [...fields.keys()].sort()) {
      const field = fields.get(key);
      if (field !== undefined) parts.push(key + ':' + canonical(field));
    }
    return '{' + parts.join(',') + '}';
  }
  return value === undefined ? 'undefined' : JSON.stringify(value);
}

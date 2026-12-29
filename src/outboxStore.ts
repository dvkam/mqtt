import { createHash, randomUUID } from 'node:crypto';
import type { DatabaseSync, SQLOutputValue } from 'node:sqlite';
import { crc32 } from 'node:zlib';
import { outboxTime, type BoxBatch, type BoxCommand, type BoxCounts, type BoxReply, type BoxResponse } from './outboxProtocol.ts';
import type { OutboxReceipt, OutboxResult } from './outbox.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';

// Version 3 has one template per live entry. An outgoing link carries the sequence and no duplicate packet.
// WITHOUT ROWID keeps the 64-bit entry sequence out of node:sqlite’s numeric lastInsertRowid.
export const boxSchema = [
  'CREATE TABLE box (slot INTEGER PRIMARY KEY CHECK(slot=1), next INTEGER NOT NULL CHECK(next>0), items INTEGER NOT NULL CHECK(items>=0), bytes INTEGER NOT NULL CHECK(bytes>=0), guard TEXT) STRICT',
  `CREATE TABLE entry (
    seq INTEGER PRIMARY KEY CHECK(seq>0), id TEXT NOT NULL UNIQUE CHECK(length(CAST(id AS BLOB)) BETWEEN 1 AND 256),
    added INTEGER NOT NULL CHECK(added>=0), expiry INTEGER CHECK(expiry>=added),
    digest BLOB NOT NULL CHECK(length(digest)=32), charge INTEGER NOT NULL CHECK(charge>256),
    prior INTEGER NOT NULL CHECK(prior IN (0,1)), checksum INTEGER NOT NULL,
    topic TEXT, retained INTEGER NOT NULL CHECK(retained IN (0,1)), ready INTEGER NOT NULL CHECK(ready IN (0,1)), body BLOB,
    result TEXT CHECK(result IN ('accepted','refused','unsendable','expired')), reason ANY, finished INTEGER,
    CHECK((result IS NULL AND topic IS NOT NULL AND body IS NOT NULL AND finished IS NULL AND reason IS NULL)
       OR (result IS NOT NULL AND topic IS NULL AND body IS NULL AND finished IS NOT NULL AND ready=0 AND retained=0))
  ) STRICT, WITHOUT ROWID`,
  'CREATE INDEX dispatchable ON entry(seq) WHERE ready=1',
  'CREATE INDEX retained_live ON entry(topic,seq) WHERE retained=1 AND result IS NULL',
  'CREATE INDEX live_expiry ON entry(expiry,seq) WHERE result IS NULL AND expiry IS NOT NULL',
  'CREATE INDEX live_added ON entry(added) WHERE result IS NULL',
  'CREATE INDEX terminal ON entry(seq) WHERE result IS NOT NULL',
  `CREATE TABLE outgoing (
    sequence INTEGER PRIMARY KEY, id INTEGER UNIQUE NOT NULL CHECK(id BETWEEN 1 AND 65535),
    topic TEXT, tag TEXT, packet BLOB, checksum INTEGER NOT NULL,
    boxSeq INTEGER UNIQUE REFERENCES entry(seq) ON DELETE RESTRICT, ceiling INTEGER,
    kind TEXT GENERATED ALWAYS AS (CASE WHEN boxSeq IS NOT NULL THEN 'box' WHEN packet IS NULL THEN 'release' ELSE 'publish' END) STORED,
    CHECK((boxSeq IS NULL AND topic IS NOT NULL AND ceiling IS NULL)
       OR (boxSeq IS NOT NULL AND packet IS NULL AND topic IS NULL AND tag IS NULL))
  ) STRICT`,
];

type Row = ReadonlyDeep<Record<string, SQLOutputValue>>;
function broken(): never {
  throw new Error('Invalid MQTT outbox data');
}

function integer(n: unknown): number {
  return typeof n === 'number' && n >= 0 && Number.isSafeInteger(n) ? n : broken();
}

function digest(packet: ReadonlyBytes): Buffer {
  return createHash('sha256').update(packet).digest();
}

function checksum(sequence: string, receipt: OutboxReceipt, charge: number, hash: ReadonlyBytes, finished: number | null): number {
  return crc32(JSON.stringify([sequence, receipt.id, receipt.addedAt, receipt.expiresAt, charge, finished]), crc32(hash));
}

// A live row splits the canonical QoS 1 packet after the placeholder Packet Identifier.
// Reconstruct only a row being checked or used. The offline backlog never enters a snapshot.
function packetFor(topic: string, body: ReadonlyBytes): Buffer {
  const size = Buffer.byteLength(topic);
  let length = size + 4 + body.byteLength;
  const header = [0x32];
  do {
    const low = length % 128;
    length = Math.floor(length / 128);
    header.push(low + (length ? 128 : 0));
  } while (length);
  header.push(size >> 8, size & 255);
  return Buffer.concat([Buffer.from(header), Buffer.from(topic), Buffer.from([0, 1]), body]);
}

function stored(row: Row) {
  const { sequence, id, topic, body, digest: hash, checksum: sum, expiry, result, reason, prior, retained, ready, finished } = row;
  if (
    typeof sequence !== 'string' ||
    typeof id !== 'string' ||
    !(hash instanceof Uint8Array) ||
    prior !== 0 ||
    retained !== 0 ||
    reason !== null
  )
    return broken();
  const addedAt = integer(row['added']);
  const receipt: OutboxReceipt = { id, addedAt, ...(expiry === null ? {} : { expiresAt: integer(expiry) }) };
  const charge = integer(row['charge']);
  const metadata = 256 + Buffer.byteLength(id);
  if (sum !== checksum(sequence, receipt, charge, hash, finished === null ? null : integer(finished))) return broken();
  if (result === null) {
    if (typeof topic !== 'string' || !(body instanceof Uint8Array) || ready !== 1) return broken();
    const packet = packetFor(topic, body);
    if (charge !== packet.length + metadata || !digest(packet).equals(hash)) return broken();
    return { sequence, receipt, charge, hash, packet, terminal: undefined };
  }
  if (result !== 'expired' || charge !== metadata || expiry === null) return broken();
  const terminal: OutboxResult = { ...receipt, kind: 'expired', finishedAt: integer(finished), priorDeliveryPossible: false };
  return { sequence, receipt, charge, hash, terminal, packet: undefined };
}

export function openBox(db: Pick<DatabaseSync, 'exec' | 'prepare'>) {
  const meta = db.prepare('SELECT CAST(next AS TEXT) AS sequence, items, bytes FROM box WHERE slot=1');
  const advance = db.prepare('UPDATE box SET next=next+1,items=items+1,bytes=bytes+? WHERE slot=1');
  const release = db.prepare('UPDATE box SET items=items-?,bytes=bytes-? WHERE slot=1');
  const read =
    'SELECT CAST(seq AS TEXT) AS sequence, id, added, expiry, digest, charge, prior, checksum, topic, retained, ready, body, result, reason, finished FROM entry';
  const byId = db.prepare(read + ' WHERE id=?');
  const next = db.prepare(read + ' WHERE result IS NOT NULL ORDER BY seq LIMIT 64');
  const due = db.prepare(read + ' WHERE result IS NULL AND expiry IS NOT NULL AND expiry<=? ORDER BY expiry,seq LIMIT 1');
  const firstExpiry = db.prepare('SELECT MIN(expiry) AS deadline FROM entry WHERE result IS NULL AND expiry IS NOT NULL');
  const oldest = db.prepare('SELECT MIN(added) AS oldest FROM entry WHERE result IS NULL');
  const insert = db.prepare('INSERT INTO entry VALUES(?,?,?,?,?,?,0,?,?,0,?,?,?,NULL,?)');
  const finish = db.prepare(
    "UPDATE entry SET ready=0,topic=NULL,body=NULL,result='expired',finished=?,charge=?,checksum=? WHERE seq=?",
  );
  const collect = db.prepare('DELETE FROM entry WHERE seq=? AND id=? AND result IS NOT NULL RETURNING charge');
  const header = meta.get();
  const check = db
    .prepare(
      'SELECT COUNT(*) AS items,COALESCE(SUM(charge),0) AS bytes,MAX(seq)>=next AS reused FROM entry LEFT JOIN box ON slot=1',
    )
    .get();
  if (
    !header ||
    header['items'] !== check?.['items'] ||
    header['bytes'] !== check?.['bytes'] ||
    check?.['reused'] === 1 ||
    db.prepare('PRAGMA foreign_key_check').get() ||
    db.prepare('SELECT 1 FROM outgoing WHERE boxSeq IS NOT NULL LIMIT 1').get()
  )
    return broken();
  let results = integer(db.prepare('SELECT COUNT(*) AS n FROM entry WHERE result IS NOT NULL').get()?.['n']);
  function counts(): BoxCounts {
    const { items, bytes } = meta.get() ?? {};
    const deadline = firstExpiry.get()?.['deadline'];
    const added = oldest.get()?.['oldest'];
    return {
      queued: integer(items) - results,
      linked: 0,
      results,
      bytes: integer(bytes),
      ...(added === null ? {} : { oldestAddedAt: integer(added) }),
      ...(deadline === null ? {} : { nextExpiry: integer(deadline) }),
    };
  }

  function page(): BoxResponse {
    const rows = next.all().map((row) => {
      const { terminal, sequence } = stored(row);
      if (!terminal) return broken();
      return { result: terminal, sequence };
    });
    return rows.length ? { kind: 'next', page: rows } : { kind: 'done' };
  }

  function run(command: ReadonlyDeep<BoxCommand>, now: number): BoxResponse {
    if (command.kind === 'next') return page();
    if (command.kind === 'expire') {
      // Work in bounded pages so protocol commits and shutdown also get turns.
      for (let n = 0; n < 64; n++) {
        const row = due.get(now + 999);
        if (!row) break;
        const { sequence, receipt, charge, hash } = stored(row);
        const smaller = 256 + Buffer.byteLength(receipt.id);
        finish.run(now, smaller, checksum(sequence, receipt, smaller, hash, now), sequence);
        release.run(0, charge - smaller);
        results++;
      }
      return { kind: 'done' };
    }
    if (command.kind === 'lookup') {
      const row = byId.get(command.id);
      if (!row) return { kind: 'lookup' };
      const { receipt, terminal } = stored(row);
      return { kind: 'lookup', entry: terminal ?? { ...receipt, kind: 'queued' } };
    }
    if (command.kind === 'collect') {
      // The next page is selected in this transaction. One disk sync can acknowledge up to 64 results.
      let freed = 0;
      for (const { sequence, id } of command.keys) freed += integer(collect.get(sequence, id)?.['charge']);
      release.run(command.keys.length, freed);
      results -= command.keys.length;
      return page();
    }
    const { topic, addedAt, expiresAt, generated, maxItems, maxBytes } = command;
    let { id } = command;
    const packet = new Uint8Array(command.packet);
    let existing = byId.get(id);
    while (existing && generated) {
      id = randomUUID();
      existing = byId.get(id);
    }
    if (existing) {
      const old = stored(existing);
      if (old.packet) return old.packet.equals(packet) ? { kind: 'receipt', receipt: old.receipt } : { kind: 'conflict' };
      return digest(packet).equals(old.hash) ? { kind: 'settled', result: old.terminal } : { kind: 'conflict' };
    }
    const { sequence, items, bytes } = meta.get() ?? {};
    if (typeof sequence !== 'string') return broken();
    if (integer(items) >= maxItems) return { kind: 'maxItems' };
    const metadata = 256 + Buffer.byteLength(id);
    const expired = expiresAt !== undefined && expiresAt - now < 1000;
    const charge = metadata + (expired ? 0 : packet.length);
    if (charge > maxBytes - integer(bytes)) return { kind: 'maxBytes' };
    const hash = digest(packet);
    const receipt = { id, addedAt, ...(expiresAt === undefined ? {} : { expiresAt }) };
    let offset = 1;
    while ((packet[offset++] ?? 0) >= 128) {}
    const body = packet.subarray(offset + 4 + Buffer.byteLength(topic));
    const sum = checksum(sequence, receipt, charge, hash, expired ? now : null);
    insert.run(
      sequence,
      id,
      addedAt,
      expiresAt ?? null,
      hash,
      charge,
      sum,
      expired ? null : topic,
      Number(!expired),
      expired ? null : body,
      expired ? 'expired' : null,
      expired ? now : null,
    );
    advance.run(charge);
    if (expired) results++;
    return { kind: 'receipt', receipt };
  }

  return {
    counts,
    apply(batch: ReadonlyDeep<BoxBatch>): BoxReply {
      db.exec('BEGIN EXCLUSIVE');
      const now = outboxTime();
      const outbox = batch.outbox.map((command) => run(command, now));
      const snapshot = counts();
      db.exec('COMMIT');
      return { outbox, counts: snapshot };
    },
  };
}

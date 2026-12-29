import { createHash, randomUUID } from 'node:crypto';
import type { DatabaseSync, SQLOutputValue } from 'node:sqlite';
import { crc32 } from 'node:zlib';
import { isPubackReason } from './pubackReason.ts';
import {
  outboxTime,
  remaining,
  type BoxChange,
  type BoxItem,
  type BoxLink,
  type Unsendable,
  type BoxBatch,
  type BoxCommand,
  type BoxCounts,
  type BoxReply,
  type BoxResponse,
} from './outboxProtocol.ts';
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

function checksum(
  sequence: string,
  receipt: OutboxReceipt,
  charge: number,
  hash: ReadonlyBytes,
  finished: number | null,
  prior = false,
  kind?: string,
  reason?: string | number | null,
  retainedTopic?: string,
): number {
  const values: unknown[] = [sequence, receipt.id, receipt.addedAt, receipt.expiresAt, charge, finished];
  // The initial offline layout had only queued and expired rows with no prior delivery.
  if (prior || (kind !== undefined && kind !== 'expired')) values.push(prior, kind, reason);
  if (retainedTopic !== undefined) values.push('retained', retainedTopic);
  return crc32(JSON.stringify(values), crc32(hash));
}

// A live row splits the canonical QoS 1 packet after the placeholder Packet Identifier.
// Reconstruct only a row being checked or used. The offline backlog never enters a snapshot.
function packetFor(topic: string, body: ReadonlyBytes, retained: boolean): Buffer<ArrayBuffer> {
  const size = Buffer.byteLength(topic);
  let length = size + 4 + body.byteLength;
  const header = [retained ? 0x33 : 0x32];
  do {
    const low = length % 128;
    length = Math.floor(length / 128);
    header.push(low + (length ? 128 : 0));
  } while (length);
  header.push(size >> 8, size & 255);
  // An unpooled buffer can transfer its entire backing store without copying unrelated packet bytes.
  const packet = Buffer.allocUnsafeSlow(header.length + size + 2 + body.byteLength);
  packet.set(header);
  packet.write(topic, header.length, size);
  packet.writeUInt16BE(1, header.length + size);
  packet.set(body, header.length + size + 2);
  return packet;
}

// Admission and recovery check the complete template. Once selected under the exclusive lock,
// linking and settling need only its metadata. Reading a large payload again would copy it into JS.
function metadataOf(row: Row) {
  const { sequence, id, digest: hash, checksum: sum, expiry, result, reason, prior, retained, ready, finished } = row;
  if (
    typeof sequence !== 'string' ||
    typeof id !== 'string' ||
    !(hash instanceof Uint8Array) ||
    (prior !== 0 && prior !== 1) ||
    (retained !== 0 && retained !== 1) ||
    (result !== null && typeof result !== 'string') ||
    (reason !== null && typeof reason !== 'string' && typeof reason !== 'number')
  )
    return broken();
  const addedAt = integer(row['added']);
  const receipt: OutboxReceipt = { id, addedAt, ...(expiry === null ? {} : { expiresAt: integer(expiry) }) };
  const charge = integer(row['charge']);
  const metadata = 256 + Buffer.byteLength(id);
  const uncertain = prior === 1;
  const retainedTopic = retained === 1 && typeof row['topic'] === 'string' ? row['topic'] : undefined;
  if (retained === 1 && retainedTopic === undefined) return broken();
  if (
    sum !==
    checksum(
      sequence,
      receipt,
      charge,
      hash,
      finished === null ? null : integer(finished),
      uncertain,
      result ?? undefined,
      reason,
      retainedTopic,
    )
  )
    return broken();
  return { sequence, receipt, charge, hash, uncertain, metadata, retainedTopic, ready: ready === 1, result, reason, finished };
}

function stored(row: Row) {
  const common = metadataOf(row);
  const { topic, body } = row;
  const { result, reason, charge, metadata, hash, receipt, finished, uncertain } = common;
  if (result === null) {
    if (typeof topic !== 'string' || !(body instanceof Uint8Array)) return broken();
    const packet = packetFor(topic, body, common.retainedTopic !== undefined);
    if (charge !== packet.length + metadata || !digest(packet).equals(hash)) return broken();
    return { ...common, topic, packet, terminal: undefined };
  }
  if (charge !== metadata) return broken();
  const base = { ...receipt, finishedAt: integer(finished), priorDeliveryPossible: uncertain };
  let terminal: OutboxResult;
  if (result === 'expired' && receipt.expiresAt !== undefined && reason === null) terminal = { ...base, kind: 'expired' };
  else if (result === 'accepted' && (reason === 0 || reason === 16)) terminal = { ...base, kind: result, reasonCode: reason };
  else if (result === 'refused' && typeof reason === 'number' && reason >= 128 && isPubackReason(reason))
    terminal = { ...base, kind: result, reasonCode: reason };
  else if (
    result === 'unsendable' &&
    (reason === 'maximum-qos' || reason === 'local-limit' || reason === 'packet-size' || reason === 'retain-unavailable')
  )
    terminal = { ...base, kind: result, reason };
  else return broken();
  return { ...common, terminal, topic: undefined, packet: undefined, ready: false };
}

type Entry = ReturnType<typeof metadataOf>;
function linkSum(sequence: string, id: number, ceiling: number | null): number {
  return crc32(JSON.stringify(['box', sequence, id, ceiling]));
}

function identity(entry: ReadonlyDeep<Entry>, ceiling?: number): BoxLink {
  const {
    sequence,
    receipt: { id, expiresAt },
  } = entry;
  return { sequence, id, ...(expiresAt === undefined ? {} : { expiresAt, ceiling }) };
}

export function openBox(db: Pick<DatabaseSync, 'exec' | 'prepare'>) {
  const meta = db.prepare('SELECT CAST(next AS TEXT) AS sequence, items, bytes, guard FROM box WHERE slot=1');
  const fence = db.prepare(
    'SELECT CAST(next AS TEXT) AS boundary, CAST(COALESCE((SELECT MIN(seq) FROM entry),next) AS TEXT) AS first FROM box WHERE slot=1',
  );
  const advance = db.prepare('UPDATE box SET next=next+1,items=items+1,bytes=bytes+? WHERE slot=1');
  const release = db.prepare('UPDATE box SET items=items-?,bytes=bytes-? WHERE slot=1');
  const fields =
    'SELECT CAST(seq AS TEXT) AS sequence, id, added, expiry, digest, charge, prior, checksum, retained, ready, result, reason, finished';
  const read = fields + ', topic, body FROM entry';
  const metadataOnly = db.prepare(fields + ', CASE WHEN retained=1 THEN topic END AS topic FROM entry WHERE seq=?');
  const head = db.prepare(
    'SELECT CAST(seq AS TEXT) AS stamp FROM entry WHERE retained=1 AND result IS NULL AND topic=? ORDER BY seq LIMIT 1',
  );
  const promote = db.prepare(
    'UPDATE entry SET ready=1 WHERE seq=? AND ready=0 AND NOT EXISTS (SELECT 1 FROM outgoing WHERE boxSeq=entry.seq)',
  );
  const byId = db.prepare(read + ' WHERE id=?');
  const next = db.prepare(read + ' WHERE result IS NOT NULL ORDER BY seq LIMIT 64');
  const queued = 'result IS NULL AND expiry IS NOT NULL AND NOT EXISTS (SELECT 1 FROM outgoing WHERE boxSeq=entry.seq)';
  const due = db.prepare(read + ' WHERE ' + queued + ' AND expiry<=? ORDER BY expiry,seq LIMIT 1');
  const firstExpiry = db.prepare('SELECT MIN(expiry) AS deadline FROM entry WHERE ' + queued);
  const oldest = db.prepare('SELECT MIN(added) AS oldest FROM entry WHERE result IS NULL');
  const insert = db.prepare('INSERT INTO entry VALUES(?,?,?,?,?,?,0,?,?,?,?,?,?,NULL,?)');
  const finish = db.prepare(
    'UPDATE entry SET ready=0,retained=0,topic=NULL,body=NULL,prior=?,result=?,reason=?,finished=?,charge=?,checksum=? WHERE seq=?',
  );
  const bySeq = db.prepare(read + ' WHERE seq=?');
  const link = db.prepare('INSERT INTO outgoing(id,checksum,boxSeq,ceiling) VALUES(?,?,?,?)');
  const findLink = db.prepare('SELECT id,checksum,ceiling FROM outgoing WHERE boxSeq=?');
  const unlink = db.prepare('DELETE FROM outgoing WHERE boxSeq=? AND id=?');
  const limit = db.prepare('UPDATE outgoing SET checksum=?,ceiling=? WHERE boxSeq=?');
  const update = db.prepare('UPDATE entry SET ready=?,prior=?,checksum=? WHERE seq=?');
  const guard = db.prepare('UPDATE box SET guard=? WHERE slot=1');
  const select = db.prepare(
    'SELECT CAST(seq AS TEXT) AS stamp,retained,charge-length(CAST(id AS BLOB))-256 AS size FROM entry WHERE ready=1 ORDER BY seq LIMIT ?',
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
    db
      .prepare(
        `SELECT 1 FROM entry e LEFT JOIN outgoing ON boxSeq=e.seq
          WHERE (e.ready=1)<>(boxSeq IS NULL AND e.result IS NULL AND
            (e.retained=0 OR e.seq=(SELECT seq FROM entry WHERE retained=1 AND result IS NULL AND topic=e.topic ORDER BY seq LIMIT 1)))
          OR (boxSeq IS NOT NULL AND (e.result IS NOT NULL OR (e.retained=1 AND e.seq<>(SELECT seq FROM entry WHERE retained=1 AND result IS NULL AND topic=e.topic ORDER BY seq LIMIT 1))))
          LIMIT 1`,
      )
      .get()
  )
    return broken();
  let results = integer(db.prepare('SELECT COUNT(*) AS n FROM entry WHERE result IS NOT NULL').get()?.['n']);
  let linked = integer(db.prepare('SELECT COUNT(*) AS n FROM outgoing WHERE boxSeq IS NOT NULL').get()?.['n']);
  function counts(): BoxCounts {
    const { items, bytes, guard: owner } = meta.get() ?? {};
    if (owner !== null && typeof owner !== 'string') return broken();
    const deadline = firstExpiry.get()?.['deadline'];
    const added = oldest.get()?.['oldest'];
    return {
      queued: integer(items) - results - linked,
      ...(owner === null ? {} : { guard: owner }),
      linked,
      results,
      bytes: integer(bytes),
      ...(added === null ? {} : { oldestAddedAt: integer(added) }),
      ...(deadline === null ? {} : { nextExpiry: integer(deadline) }),
    };
  }

  function decide(entry: ReadonlyDeep<Entry>, decision: number | Unsendable | 'expired', now: number) {
    if (entry.result !== null || findLink.get(entry.sequence)) broken();
    const { sequence, receipt, charge, hash, uncertain } = entry;
    const kind =
      typeof decision === 'number' ? (decision < 128 ? 'accepted' : 'refused') : decision === 'expired' ? 'expired' : 'unsendable';
    const reason = decision === 'expired' ? null : decision;
    const smaller = 256 + Buffer.byteLength(receipt.id);
    // Expiring a blocked update cannot promote a later update past the live head.
    const topic = entry.retainedTopic;
    const advanceHead = topic !== undefined && head.get(topic)?.['stamp'] === sequence;
    finish.run(
      Number(uncertain),
      kind,
      reason,
      now,
      smaller,
      checksum(sequence, receipt, smaller, hash, now, uncertain, kind, reason),
      sequence,
    );
    if (advanceHead) {
      const nextHead = head.get(topic);
      if (nextHead && promote.run(nextHead['stamp'] ?? null).changes !== 1) broken();
    }
    release.run(0, charge - smaller);
    results++;
  }

  function mark(entry: ReadonlyDeep<Entry>, ready: boolean, uncertain: boolean) {
    const { sequence, receipt, charge, hash } = entry;
    update.run(
      Number(ready),
      Number(uncertain),
      checksum(sequence, receipt, charge, hash, null, uncertain, undefined, undefined, entry.retainedTopic),
      sequence,
    );
  }

  function linkedEntry(sequence: string, id: number) {
    const entry = metadataOf(metadataOnly.get(sequence) ?? {});
    const row = findLink.get(sequence);
    const ceiling = row?.['ceiling'] === null ? null : integer(row?.['ceiling']);
    if (
      entry.result !== null ||
      entry.ready ||
      row?.['id'] !== id ||
      row['checksum'] !== linkSum(sequence, id, ceiling) ||
      (entry.receipt.expiresAt === undefined) !== (ceiling === null) ||
      (ceiling !== null && ceiling > 0xffff_ffff)
    )
      return broken();
    return { entry, link: identity(entry, ceiling ?? undefined) };
  }

  function recover(sequence: string, id: number) {
    const { link } = linkedEntry(sequence, id);
    const { packet, topic } = stored(bySeq.get(sequence) ?? {});
    if (!packet) return broken();
    // The canonical template has a fixed identifier of 1. Only this in-memory copy gets the actual identifier.
    let offset = 1;
    while ((packet[offset++] ?? 0) >= 128) {}
    packet.writeUInt16BE(id, offset + 2 + Buffer.byteLength(topic));
    return { id, topic, tag: null, packet, link };
  }

  // A selected row can expire and even be collected while the sender waits for its turn.
  // Never reuse a sequence, even if the application has already reused the same string ID.
  function change(action: Readonly<BoxChange>): boolean {
    const { id, sequence, kind } = action;
    const now = outboxTime();
    if (kind === 'link') {
      const row = metadataOnly.get(sequence);
      if (row?.['result'] !== null) return false;
      const entry = metadataOf(row);
      if (!entry.ready || (entry.retainedTopic !== undefined && head.get(entry.retainedTopic)?.['stamp'] !== sequence))
        return broken();
      const ceiling = remaining(identity(entry), now) ?? null;
      if (ceiling === 0) {
        decide(entry, 'expired', now);
        return false;
      }
      link.run(id, linkSum(sequence, id, ceiling), sequence, ceiling);
      mark(entry, false, entry.uncertain);
      linked++;
      return true;
    }
    const { entry, link: previous } = linkedEntry(sequence, id);
    if (kind === 'resume') {
      const ceiling = remaining(previous, now) ?? null;
      limit.run(linkSum(sequence, id, ceiling), ceiling, sequence);
      mark(entry, false, true);
      return true;
    }
    unlink.run(sequence, id);
    linked--;
    if (action.kind === 'settle') decide(entry, action.code, now);
    else if (action.kind === 'withdraw') decide(entry, action.reason, now);
    else return broken();
    return true;
  }

  function clear(previous: string | null) {
    const now = outboxTime();
    if (previous !== null && integer(meta.get()?.['items']) > 0) guard.run(previous);
    const links = db.prepare('SELECT CAST(boxSeq AS TEXT) AS stamp,id FROM outgoing WHERE boxSeq IS NOT NULL').all();
    for (const row of links) {
      const sequence = row['stamp'];
      if (typeof sequence !== 'string') broken();
      const id = integer(row['id']);
      const { entry, link: previousLink } = linkedEntry(sequence, id);
      unlink.run(sequence, id);
      linked--;
      if (remaining(previousLink, now) === 0) decide({ ...entry, uncertain: true }, 'expired', now);
      else mark(entry, true, true);
    }
  }

  function owner(id: string | null) {
    const counts = meta.get();
    if (id !== null && counts?.['guard'] !== null && counts?.['guard'] !== id) broken();
    if (id !== null || counts?.['items'] === 0) guard.run(null);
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
    if (command.kind === 'pick') {
      const entries: BoxItem[] = [];
      let changed = false;
      let available = command.bytes;
      for (const row of select.all(command.items)) {
        const size = integer(row['size']);
        const key = row['stamp'] ?? null;
        const reason = !command.qosOne
          ? 'maximum-qos'
          : row['retained'] === 1 && !command.retainAvailable
            ? 'retain-unavailable'
            : size > command.packetLimit
              ? 'packet-size'
              : size > command.byteLimit
                ? 'local-limit'
                : undefined;
        if (reason) {
          const entry = metadataOf(metadataOnly.get(key) ?? {});
          if (!entry.ready || size !== entry.charge - entry.metadata) return broken();
          decide(entry, remaining(identity(entry), now) === 0 ? 'expired' : reason, now);
          changed = true;
          continue;
        }
        if (entries.length > 0 && size > available) break;
        const entry = stored(bySeq.get(key) ?? {});
        if (!entry.packet || !entry.ready || size !== entry.packet.length) return broken();
        if (remaining(identity(entry), now) === 0) {
          decide(entry, 'expired', now);
          changed = true;
          continue;
        }
        entries.push({ packet: entry.packet, link: identity(entry) });
        available -= size;
      }
      return { kind: 'pick', entries, changed };
    }
    if (command.kind === 'reject') {
      const row = bySeq.get(command.sequence);
      if (row?.['result'] === null) {
        const entry = stored(row);
        if (!entry.ready) return broken();
        decide(entry, remaining(identity(entry), now) === 0 ? 'expired' : command.reason, now);
      }
      return { kind: 'done' };
    }
    if (command.kind === 'next') return page();
    if (command.kind === 'expire') {
      // Work in bounded pages so protocol commits and shutdown also get turns.
      for (let n = 0; n < 64; n++) {
        const row = due.get(now + 999);
        if (!row) break;
        decide(stored(row), 'expired', now);
      }
      return { kind: 'done' };
    }
    if (command.kind === 'fence') {
      const { boundary, first } = fence.get() ?? {};
      if (typeof boundary !== 'string' || typeof first !== 'string') return broken();
      return { kind: 'fence', next: boundary, first };
    }
    if (command.kind === 'probe') {
      const row = byId.get(command.id);
      if (!row) return { kind: 'missing' };
      const old = stored(row);
      if (Buffer.from(old.hash).toString('hex') !== command.digest) return { kind: 'conflict' };
      return old.terminal ? { kind: 'settled', result: old.terminal } : { kind: 'receipt', receipt: old.receipt };
    }
    if (command.kind === 'lookup') {
      const row = byId.get(command.id);
      if (!row) return { kind: 'lookup' };
      const { sequence, receipt, terminal } = stored(row);
      const attached = findLink.get(sequence);
      if (attached) return { kind: 'lookup', entry: { ...receipt, kind: 'linked', messageId: integer(attached['id']) } };
      return { kind: 'lookup', entry: terminal ?? { ...receipt, kind: 'queued' } };
    }
    if (command.kind === 'collect') {
      // The next page is selected in this transaction. One disk sync can acknowledge up to 64 results.
      let freed = 0;
      for (const { sequence, id } of command.keys) freed += integer(collect.get(sequence, id)?.['charge']);
      release.run(command.keys.length, freed);
      results -= command.keys.length;
      owner(null);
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
    const retained = !expired && packet[0] === 0x33;
    const ready = !expired && (!retained || !head.get(topic));
    const sum = checksum(
      sequence,
      receipt,
      charge,
      hash,
      expired ? now : null,
      false,
      undefined,
      undefined,
      retained ? topic : undefined,
    );
    insert.run(
      sequence,
      id,
      addedAt,
      expiresAt ?? null,
      hash,
      charge,
      sum,
      expired ? null : topic,
      Number(retained),
      Number(ready),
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
    recover,
    change,
    clear,
    owner,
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

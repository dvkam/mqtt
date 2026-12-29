import type { BoxBatch, BoxChange, BoxCommit, BoxCounts, BoxLink, BoxReply } from './outboxProtocol.js';
import { closeSync, existsSync, linkSync, mkdtempSync, openSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';
import { DatabaseSync, type SQLOutputValue } from 'node:sqlite';
import { setTimeout } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { parentPort, workerData } from 'node:worker_threads';
import { crc32 } from 'node:zlib';

export type Change =
  | BoxChange
  | { kind: 'clear' }
  | { kind: 'publish'; id: number; topic: string; tag: string | null; packet: ArrayBuffer }
  | { kind: 'release' | 'remove' | 'released' | 'delivered' | 'complete'; id: number };

export interface Batch {
  readonly client: string | null;
  readonly first: string | null;
  readonly qos: 0 | 1 | 2;
  readonly pending: boolean;
  readonly changes: readonly Change[];
}

export interface Snapshot {
  readonly box?: BoxCounts;
  readonly created: boolean;
  readonly client: string | null;
  readonly first: string | null;
  readonly qos: 0 | 1 | 2;
  readonly pending: boolean;
  readonly exchanges: readonly { id: number; topic: string; tag: string | null; packet: Uint8Array | null; link?: BoxLink }[];
  readonly delivered: readonly number[];
}

export type Reply = BoxCommit | BoxReply | Snapshot | 'committed' | { error: Error; busy: boolean };

// "MQTT". Check both the owner and the layout before doing any work on an existing database.
const application = 0x4d515454;
const settings: unknown = workerData;
const withBox = typeof settings === 'object' && settings !== null && 'outbox' in settings;
const path = withBox ? settings.outbox : settings;
// A plain session never loads the outbox schema or its hashing code.
const layout = withBox ? await import('./outboxStore.ts') : undefined;
const version = withBox ? 3 : 2;
const schema = [
  'CREATE TABLE session (slot INTEGER PRIMARY KEY CHECK(slot=1), client TEXT, first TEXT CHECK(client IS NULL OR first IS NULL), qos INTEGER NOT NULL CHECK(qos BETWEEN 0 AND 2), pending INTEGER NOT NULL CHECK(pending IN (0,1))) STRICT',
  ...(layout
    ? layout.boxSchema
    : [
        'CREATE TABLE outgoing (sequence INTEGER PRIMARY KEY, id INTEGER UNIQUE NOT NULL CHECK(id BETWEEN 1 AND 65535), topic TEXT NOT NULL, tag TEXT, packet BLOB, checksum INTEGER NOT NULL) STRICT',
      ]),
  'CREATE TABLE delivered (id INTEGER PRIMARY KEY CHECK(id BETWEEN 1 AND 65535)) STRICT',
];

class InvalidFile extends Error {}

// SQLite defaults fullfsync to off. On macOS, enable F_FULLFSYNC for every sync, including checkpoints.
// https://sqlite.org/pragma.html#pragma_fullfsync
const durability = 'PRAGMA fullfsync=ON; PRAGMA synchronous=FULL';

function create(path: string): boolean {
  // SQLite can replay an orphaned WAL into a new database with the same page layout.
  const orphan = existsSync(path + '-wal') || existsSync(path + '-journal') || existsSync(path + '-shm');
  if (existsSync(path)) return false;
  if (orphan) throw new InvalidFile('Missing MQTT database beside SQLite recovery files');
  // Make the schema visible in one step. Opening an empty file here could lock out its creator.
  const directory = mkdtempSync(join(dirname(path), '.mqtt-'));
  try {
    const temporary = join(directory, 'session');
    closeSync(openSync(temporary, 'wx', 0o600));
    {
      using db = new DatabaseSync(temporary);
      db.exec(`${durability}; PRAGMA journal_mode=WAL;
        BEGIN EXCLUSIVE; PRAGMA application_id=${String(application)}; PRAGMA user_version=${String(version)};
        ${schema.join(';')}; ${withBox ? 'INSERT INTO box VALUES(1,1,0,0,NULL);' : ''} INSERT INTO session VALUES(1,NULL,NULL,0,0); COMMIT`);
    }
    try {
      linkSync(temporary, path);
      return true;
    } catch (error) {
      if (error instanceof Error && 'code' in error && error.code === 'EEXIST') return false;
      throw error;
    }
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

type Row = ReadonlyDeep<Record<string, SQLOutputValue>>;
function checksum(id: number, topic: string, tag: string | null, packet: ReadonlyBytes | null): number {
  return crc32(tag ?? '', crc32(packet ?? topic, id));
}

function busy(error: unknown): boolean {
  return error instanceof Error && 'errcode' in error && typeof error.errcode === 'number' && (error.errcode & 255) === 5;
}

async function acquire(path: string, send: (snapshot: ReadonlyDeep<Snapshot>) => void) {
  const created = create(path);
  // Two readers can both fail to upgrade their locks. SQLite skips its busy timeout in that case.
  // Drop the read lock before retrying and stagger the attempts so the readers can make progress.
  for (let attempt = 0; ; attempt++) {
    try {
      return open(path, created, send);
    } catch (error) {
      if (!busy(error) || attempt === 3) throw error;
      await setTimeout(1 + Math.floor(Math.random() * (8 << attempt)));
    }
  }
}

function open(path: string, created: boolean, send: (snapshot: ReadonlyDeep<Snapshot>) => void) {
  // A dangling link or a deletion after create() must not let SQLite create an empty database.
  const url = pathToFileURL(path);
  url.searchParams.set('mode', 'rw');
  const db = new DatabaseSync(url, { timeout: 0 });
  try {
    // Set EXCLUSIVE before the first WAL access. The same connection keeps the lock across commits.
    db.exec(`PRAGMA trusted_schema=OFF; PRAGMA locking_mode=EXCLUSIVE; ${durability}`);
    if (
      db.prepare('PRAGMA application_id').get()?.['application_id'] !== application ||
      db.prepare('PRAGMA user_version').get()?.['user_version'] !== version
    )
      throw new InvalidFile('Unknown MQTT session file or version');
    const tables = db.prepare('SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY rowid').all();
    if (
      tables.length !== schema.length ||
      schema.some((sql, i) => tables[i]?.['sql'] !== sql) ||
      db.prepare('PRAGMA quick_check').get()?.['quick_check'] !== 'ok'
    )
      throw new InvalidFile('Invalid MQTT session database');
    if (db.prepare('PRAGMA journal_mode').get()?.['journal_mode'] !== 'wal')
      throw new InvalidFile('MQTT session file requires WAL');
    db.exec('BEGIN EXCLUSIVE');
    const box = layout?.openBox(db);
    const { client, first, qos, pending } = db.prepare('SELECT client,first,qos,pending FROM session WHERE slot=1').get() ?? {};
    if (
      (client !== null && typeof client !== 'string') ||
      (first !== null && typeof first !== 'string') ||
      (qos !== 0 && qos !== 1 && qos !== 2) ||
      (pending !== 0 && pending !== 1)
    )
      throw new InvalidFile('Invalid MQTT session header');
    let previous = client ?? first;
    const exchanges = db
      .prepare(
        box
          ? 'SELECT id,topic,tag,packet,checksum,CAST(boxSeq AS TEXT) AS stamp FROM outgoing ORDER BY sequence'
          : 'SELECT id,topic,tag,packet,checksum FROM outgoing ORDER BY sequence',
      )
      .all()
      .map(({ id, topic, tag, packet, checksum: sum, stamp }: Row) => {
        if (typeof stamp === 'string' && box && typeof id === 'number') return box.recover(stamp, id);
        if (
          typeof id !== 'number' ||
          typeof topic !== 'string' ||
          (tag !== null && typeof tag !== 'string') ||
          (packet !== null && !(packet instanceof Uint8Array)) ||
          checksum(id, topic, tag, packet) !== sum
        )
          throw new InvalidFile('Invalid stored MQTT publication');
        return { id, topic, tag, packet };
      });
    const delivered = db
      .prepare('SELECT id FROM delivered')
      .all()
      .map(({ id }: Row) => {
        if (typeof id !== 'number') throw new InvalidFile('Invalid inbound Packet Identifier');
        return id;
      });
    if (client === null && (exchanges.length || delivered.length || qos || pending))
      throw new InvalidFile('Missing MQTT session owner');
    db.exec('END');
    const update = db.prepare('UPDATE session SET client=?, first=?, qos=?, pending=? WHERE slot=1');
    const insert = db.prepare('INSERT INTO outgoing(id,topic,tag,packet,checksum) VALUES(?,?,?,?,?)');
    const remove = db.prepare('DELETE FROM outgoing WHERE id=? AND packet IS NOT NULL RETURNING topic,tag');
    const released = db.prepare('DELETE FROM outgoing WHERE id=? AND packet IS NULL');
    const deliver = db.prepare('INSERT INTO delivered VALUES(?)');
    const complete = db.prepare('DELETE FROM delivered WHERE id=?');
    send({ created, client, first, qos, pending: pending === 1, exchanges, delivered, ...(box ? { box: box.counts() } : {}) });
    return {
      box,
      close() {
        db.close();
      },
      commit({ client: owner, first: attempt, qos: level, pending: clean, changes }: ReadonlyDeep<Batch>) {
        db.exec('BEGIN EXCLUSIVE');
        const expired: string[] = [];
        const linked: string[] = [];
        update.run(owner, attempt, level, Number(clean));
        for (const change of changes) {
          if (change.kind === 'clear') {
            box?.clear(previous);
            db.exec('DELETE FROM outgoing; DELETE FROM delivered');
            continue;
          }
          if ('sequence' in change) {
            if (!box) throw new InvalidFile('Missing outbox link storage');
            if (!box.change(change)) expired.push(change.sequence);
            else if (change.kind === 'link') linked.push(change.sequence);
            continue;
          }
          const { id, kind } = change;
          if (kind === 'publish') {
            const packet = new Uint8Array(change.packet);
            insert.run(id, change.topic, change.tag, packet, checksum(id, change.topic, change.tag, packet));
          } else if (kind === 'released') released.run(id);
          else if (kind === 'delivered') deliver.run(id);
          else if (kind === 'complete') complete.run(id);
          else {
            const { topic, tag = null } = remove.get(id) ?? {};
            // Reinsertion puts PUBREL in PUBREC order, independent of the order of the PUBLISH packets.
            if (kind === 'release' && typeof topic === 'string' && (tag === null || typeof tag === 'string'))
              insert.run(id, topic, tag, null, checksum(id, topic, tag, null));
          }
        }
        previous = owner ?? attempt;
        box?.owner(owner);
        const committed = box?.counts();
        db.exec('COMMIT');
        return committed ? { committed, expired, linked } : 'committed';
      },
    };
  } catch (error) {
    db.close();
    throw error;
  }
}

const port = parentPort;
if (!port || typeof path !== 'string') throw new InvalidFile('Missing MQTT session file worker arguments');
let store: ReturnType<typeof open> | undefined;
function failed(reason: unknown): void {
  const error = reason instanceof Error ? reason : new InvalidFile('Session file operation failed', { cause: reason });
  port?.postMessage({ error, busy: store === undefined && busy(error) } satisfies Reply);
  end();
}
// Without its listener the port no longer keeps the worker alive. Deno has no close() on this port.
function end(): void {
  port?.off('message', receive);
  store?.close();
}
function receive(batch: ReadonlyDeep<Batch | BoxBatch> | null): void {
  if (batch === null) {
    end();
    return;
  }
  try {
    if ('outbox' in batch) {
      if (!store?.box) throw new InvalidFile('Missing outbox');
      const reply = store.box.apply(batch);
      const transfers: ArrayBuffer[] = [];
      for (const result of reply.outbox)
        if (result.kind === 'pick')
          for (const item of result.entries) if (item.packet.buffer instanceof ArrayBuffer) transfers.push(item.packet.buffer);
      port?.postMessage(reply, transfers);
      return;
    }
    port?.postMessage(store?.commit(batch) ?? 'committed');
  } catch (error) {
    failed(error);
  }
}
try {
  store = await acquire(path, (snapshot) => {
    port.postMessage(snapshot);
  });
  port.on('message', receive);
} catch (error) {
  failed(error);
}

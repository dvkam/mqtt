import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { afterEach, expect, test } from 'vitest';
import { openOutbox, OutboxSettledError, type OutboxResult, type Outbox } from '../src/outbox.js';
import type { ByteTransport } from '../src/byteTransport.js';
import { createTransportClient } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent, type ReconnectingClient } from '../src/reconnect.js';
import { respond } from '../src/request.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import { encodePacket } from '../src/codec.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { setTimeout as delay } from 'node:timers/promises';
import { acknowledge, exchangeBroker } from './experiments/exchange-broker.js';
import { openSessionFile } from '../src/sessionFileEntry.js';

const directories: string[] = [];
async function location(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'mqtt-outbox-'));
  directories.push(directory);
  return join(directory, 'box.db');
}
afterEach(async () => {
  for (const directory of directories.splice(0)) await rm(directory, { force: true, recursive: true });
});
const discard = { onResults() {} };
const invalid = { code: 'ERR_MQTT_INVALID_ARGUMENT' };
const full = { code: 'ERR_MQTT_CAPACITY' };
const corrupt = { code: 'ERR_MQTT_SESSION_STORE' };

test('a live retry returns the original receipt after restart, with all bytes owned before add returns', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  const bytes = Buffer.from('xhello!');
  const correlation = Buffer.from([1, 2, 3]);
  const pair: [string, string] = ['k', 'one'];
  const adding = first.add('é/1', bytes.subarray(1, 6), {
    id: 'é',
    messageExpiryInterval: 60,
    correlationData: correlation.subarray(1),
    userProperties: [pair, ['k', 'two']],
  });
  expect(first.stats()).toMatchObject({ pendingAdds: 1, queued: 0 });
  bytes.fill(0);
  correlation.fill(9);
  pair[1] = 'changed';
  const receipt = await adding;
  expect(receipt.expiresAt).toBe(receipt.addedAt + 60_000);
  expect(first.stats()).toMatchObject({ pendingAdds: 0, pendingBytes: 0, queued: 1, oldestAddedAt: receipt.addedAt });
  await first.close();
  await using box = await openOutbox(path, { ...discard, maxBytes: 1 });
  expect(box.created).toBe(false);
  const options = {
    id: 'é',
    retain: false,
    correlationData: Uint8Array.of(2, 3),
    messageExpiryInterval: 60,
    userProperties: [
      ['k', 'one'],
      ['k', 'two'],
    ],
  } as const;
  await expect(box.add('é/1', 'hello', options)).resolves.toEqual(receipt);
  await expect(box.add('é/1', 'other', options)).rejects.toMatchObject(invalid);
  await expect(
    box.add('é/1', 'hello', { ...options, userProperties: [...options.userProperties].reverse() }),
  ).rejects.toMatchObject(invalid);
  await expect(box.add('é/1', 'hello', { ...options, messageExpiryInterval: 30 })).rejects.toMatchObject(invalid);
  await expect(box.add('é/1', 'hello')).rejects.toMatchObject(full);
  expect(await box.lookup('é')).toEqual({ kind: 'queued', ...receipt });
});

test('one commit preserves capture order, charges duplicates once and refuses only the excess entry', async () => {
  await using box = await openOutbox(await location(), { ...discard, maxItems: 1 });
  const first = box.add('t', 'v', { id: 'a' });
  const same = box.add('t', 'v', { id: 'a' });
  const other = box.add('t', 'v', { id: 'b' });
  const all = await Promise.allSettled([first, same, other]);
  expect(all).toMatchObject([{ status: 'fulfilled' }, { status: 'fulfilled' }, { status: 'rejected', reason: full }]);
  expect(all[1]).toEqual(all[0]);
  expect(box.stats()).toMatchObject({ queued: 1, bytes: 266 });
  expect(await box.lookup('b')).toBeUndefined();
});

test('the byte limits include the full frame and UTF-8 ID and distinguish staged and committed work', async () => {
  await using box = await openOutbox(await location(), { ...discard, maxBytes: 267, maxEntryBytes: 9, maxPendingBytes: 267 });
  const adding = box.add('t', 'v', { id: 'é' });
  expect(box.stats().pendingBytes).toBe(267);
  await expect(box.add('t', 'v', { id: 'é' })).rejects.toMatchObject(full);
  await adding;
  await expect(box.add('t', 'vv', { id: 'x' })).rejects.toMatchObject(full);
  await expect(box.add('t', 'v', { id: 'x' })).rejects.toMatchObject(full);
  expect(box.stats()).toMatchObject({ pendingAdds: 0, pendingBytes: 0, bytes: 267 });
});

test('a result remains available until the callback fulfills and cannot be resubmitted silently', async () => {
  const hold = Promise.withResolvers<void>();
  const calls: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    async onResults(results) {
      calls.push(...results);
      await hold.promise;
    },
  });
  const options = { id: 'a', messageExpiryInterval: 0 };
  const receipt = await box.add('readings', 'hello', options);
  await expect.poll(() => calls.length).toBe(1);
  const result = await box.lookup('a');
  expect(result).toEqual(calls[0]);
  expect(result).toMatchObject({ ...receipt, kind: 'expired', priorDeliveryPossible: false });
  expect(box.stats()).toMatchObject({ bytes: 257, results: 1, reporting: { ids: ['a'], failures: 0 } });
  const error: unknown = await box.add('readings', 'hello', options).catch((reason: unknown) => reason);
  expect(error).toBeInstanceOf(OutboxSettledError);
  expect(error).toMatchObject({ ...invalid, result, fatal: false });
  await expect(box.add('readings', 'different', options)).rejects.toMatchObject(invalid);
  await box.add('readings', 'hello', { id: 'b', messageExpiryInterval: 0 });
  expect(calls).toHaveLength(1);
  hold.resolve();
  await expect.poll(() => box.stats().results).toBe(0);
  expect(calls.map((x) => x.id)).toEqual(['a', 'b']);
  expect(box.stats().bytes).toBe(0);
  expect(await box.lookup('a')).toBeUndefined();
});

test('a hung result handler can close its own file and a late return cannot affect a new handle', async () => {
  const path = await location();
  const stopped = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  const first = await openOutbox(path, {
    async onResults() {
      await first.close();
      stopped.resolve();
      await finish.promise;
    },
  });
  await first.add('t', 'v', { id: 'a', messageExpiryInterval: 0 });
  await stopped.promise;
  const calls: string[] = [];
  await using box = await openOutbox(path, {
    onResults(results) {
      for (const { id } of results) calls.push(id);
    },
  });
  await expect.poll(() => box.stats().results).toBe(0);
  expect(calls).toEqual(['a']);
  await box.add('t', 'other', { id: 'a' });
  finish.resolve();
  expect(await box.lookup('a')).toMatchObject({ id: 'a', kind: 'queued' });
});

test('a rejection backs off while other calls work, and reopening retries immediately', async () => {
  const path = await location();
  const first = await openOutbox(path, {
    onResults() {
      throw new Error('offline');
    },
  });
  await first.add('t', 'v', { messageExpiryInterval: 0, id: 'a' });
  await expect.poll(() => first.stats().reporting?.failures).toBe(1);
  expect(first.stats().reporting?.retryAt).toBeGreaterThan(Date.now());
  await first.add('t', 'other', { id: 'live' });
  await first.close();
  const calls: string[] = [];
  await using box = await openOutbox(path, {
    onResults(results) {
      for (const { id } of results) calls.push(id);
    },
  });
  await expect.poll(() => box.stats().results).toBe(0);
  expect(calls).toEqual(['a']);
  expect(await box.lookup('live')).toMatchObject({ kind: 'queued' });
});

test('the handle owns the file until close and the two file layouts never open each other', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await expect(openOutbox(path, discard)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_IN_USE' });
  const adding = first.add('t', 'v');
  const closing = first.close();
  expect(first.close()).toBe(closing);
  expect(first[Symbol.asyncDispose]()).toBe(closing);
  await expect(first.add('t', 'v')).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  const { id } = await adding;
  expect(id).toMatch(/^[a-f0-9-]{36}$/u);
  await closing;
  await expect(openSessionFile(path)).rejects.toMatchObject(corrupt);
  await using second = await openOutbox(path, discard);
  expect(await second.lookup(id)).toMatchObject({ kind: 'queued' });
  const other = await location();
  await (await openSessionFile(other)).close();
  await expect(openOutbox(other, discard)).rejects.toMatchObject(corrupt);
});

test('invalid options never reach the worker', async () => {
  const path = await location();
  await expect(openOutbox(path, { ...discard, maxInFlight: 65_536 })).rejects.toMatchObject(invalid);
  await using box = await openOutbox(path, discard);
  expect(box.created).toBe(true);
  for (const id of ['', 'a\0b', 'é'.repeat(129), '\ud800']) await expect(box.add('t', 'v', { id })).rejects.toMatchObject(invalid);
  for (const field of ['qos', 'tag', 'signal', 'expiresAt'])
    await expect(box.add('t', 'v', { id: 'a', [field]: true })).rejects.toMatchObject(invalid);
  // @ts-expect-error The JavaScript entry point also checks the wait flag.
  await expect(box.add('t', 'v', { wait: 1 })).rejects.toMatchObject(invalid);
  // @ts-expect-error A signal must have the AbortSignal brand.
  await expect(box.drain({ signal: {} })).rejects.toMatchObject(invalid);
  await expect(box.add('t/+', 'v')).rejects.toMatchObject(invalid);
  await expect(box.add('t', 'v', { messageExpiryInterval: -1 })).rejects.toMatchObject(invalid);
  expect(box.stats()).toMatchObject({ pendingAdds: 0, pendingBytes: 0, queued: 0 });
});

test('opening checks counters and reading a damaged template fails closed', async () => {
  const path = await location();
  const box = await openOutbox(path, discard);
  await box.add('t', 'hello', { id: 'a' });
  await box.close();
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE entry SET body=zeroblob(length(body))');
  }
  const damaged = await openOutbox(path, { ...discard, maxItems: 1 });
  const queued = damaged.add('t', 'later', { wait: true }).catch((error: unknown) => error);
  const drain = damaged.drain().catch((error: unknown) => error);
  await expect(damaged.lookup('a')).rejects.toMatchObject(corrupt);
  await expect(damaged.add('t', 'v')).rejects.toMatchObject(corrupt);
  expect(await Promise.all([queued, drain])).toMatchObject([corrupt, corrupt]);
  expect(damaged.stats().sender).toBe('failed');
  await damaged.close();
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE box SET items=2');
  }
  await expect(openOutbox(path, discard)).rejects.toMatchObject(corrupt);
});

function crash(path: string, cut: string, dispatch = false, mode?: 'retained' | 'clear'): void {
  const loader = new URL('./experiments/session-file-loader.ts', import.meta.url);
  const writer = new URL(dispatch ? './experiments/outbox-dispatch-writer.ts' : './experiments/outbox-writer.ts', import.meta.url);
  const child = spawnSync(process.execPath, [fileURLToPath(writer), path], {
    encoding: 'utf8',
    timeout: 10_000,
    env: {
      ...process.env,
      CUT: cut,
      OUTBOX_MODE: mode,
      NODE_OPTIONS: (process.env['NODE_OPTIONS'] ?? '') + ' --import=' + loader.href,
    },
  });
  if (child.error) throw child.error;
  if (cut === 'full') assert.equal(child.status, 0, child.stderr);
  else if (process.platform === 'win32') assert.notEqual(child.status, 0);
  else assert.equal(child.signal, 'SIGKILL', child.stderr);
}

test.each(['staged', 'before-1', 'after-1', 'effect', 'before-3', 'after-3'])(
  'crashing at %s preserves exactly the outstanding results',
  async (cut) => {
    const path = await location();
    crash(path, cut);
    const expected = ['after-1', 'effect', 'before-3'].includes(cut);
    const calls: string[] = [];
    const box = await openOutbox(path, {
      onResults(results) {
        for (const { id } of results) calls.push(id);
      },
    });
    await expect.poll(() => box.stats().results).toBe(0);
    expect(calls).toEqual(expected ? ['a', 'b'] : []);
    await box.close();
    const effect = await readFile(path + '.effects', 'utf8').catch(() => undefined);
    expect(effect).toBe(['effect', 'before-3', 'after-3'].includes(cut) ? 'a,b' : undefined);
    await using reopened = await openOutbox(path, discard);
    expect(reopened.stats().bytes).toBe(0);
  },
);

test('a disk full rollback preserves earlier work without exposing an uncommitted receipt', async () => {
  const path = await location();
  crash(path, 'full');
  await using box = await openOutbox(path, discard);
  expect(await box.lookup('a')).toMatchObject({ kind: 'queued' });
  expect(await box.lookup('b')).toBeUndefined();
});

test('two creators and two later openers each have one exclusive winner', async () => {
  const path = await location();
  for (let attempt = 0; attempt < 2; attempt++) {
    const results = await Promise.allSettled([openOutbox(path, discard), openOutbox(path, discard)]);
    const winners = results.filter((result) => result.status === 'fulfilled');
    try {
      expect(winners).toHaveLength(1);
      expect(results.find((result) => result.status === 'rejected')).toMatchObject({ reason: { code: 'ERR_MQTT_SESSION_IN_USE' } });
    } finally {
      for (const opened of winners) await opened.value.close();
    }
  }
});

test('one stalled callback leaves expiry, lookup and insertion available and releases template bytes', async () => {
  const path = await location();
  const hold = Promise.withResolvers<void>();
  const first = await openOutbox(path, {
    async onResults() {
      await hold.promise;
    },
  });
  try {
    await first.add('t', 'v', { messageExpiryInterval: 0, id: 'a' });
    const { expiresAt } = await first.add('t', new Uint8Array(16384), { messageExpiryInterval: 2, id: 'b' });
    expect(first.stats().queued).toBe(1);
    expect(first.stats().bytes).toBeGreaterThan(16384);
    await expect.poll(async () => (await first.lookup('b'))?.kind, { interval: 10 }).toBe('expired');
    expect(first.stats()).toMatchObject({ results: 2, bytes: 514, queued: 0, reporting: { ids: ['a'] } });
    expect(await first.lookup('b')).toMatchObject({ expiresAt, kind: 'expired' });
  } finally {
    await first.close();
    hold.resolve();
  }
  using db = new DatabaseSync(path);
  const rows = db.prepare('SELECT topic,body,length(digest) AS size FROM entry ORDER BY seq').all();
  expect(rows).toEqual([
    { topic: null, body: null, size: 32 },
    { topic: null, body: null, size: 32 },
  ]);
});

test('pending calls are bounded even when the options reenter add before capture', async () => {
  await using box = await openOutbox(await location(), { ...discard, maxPendingAdds: 1 });
  let nested: Promise<unknown> | undefined;
  const adding = box.add('a', '1', {
    get id() {
      nested = box.add('b', '2').catch((error: unknown) => error);
      return 'a';
    },
  });
  await expect(nested).resolves.toMatchObject(full);
  await adding;
  const queries = Array.from({ length: 64 }, async () => box.lookup('a'));
  await expect(box.lookup('a')).rejects.toMatchObject(full);
  expect(await Promise.all(queries)).toHaveLength(64);
  expect((await box.lookup('a'))?.kind).toBe('queued');
});

test('a large ID sequence survives collection and another open without being rounded to a JavaScript number', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.close();
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE box SET next=9007199254740993');
  }
  const done = Promise.withResolvers<void>();
  const second = await openOutbox(path, {
    onResults() {
      done.resolve();
    },
  });
  await second.add('t', 'v', { id: 'a', messageExpiryInterval: 0 });
  await done.promise;
  await expect.poll(() => second.stats().results).toBe(0);
  await second.add('t', 'v', { id: 'a' });
  await second.close();
  using db = new DatabaseSync(path);
  expect(db.prepare('SELECT CAST(seq AS TEXT) AS stamp FROM entry').get()).toEqual({ stamp: '9007199254740994' });
});

test('the callback can look up its own result, try the same ID and retry without overlapping another result', async () => {
  const calls: string[] = [];
  const repeated: unknown[] = [];
  const options = { messageExpiryInterval: 0, id: 'a' };
  await using box = await openOutbox(await location(), {
    async onResults(results) {
      const [result] = results;
      assert.ok(result);
      calls.push(result.id);
      repeated.push(await box.lookup(result.id));
      if (calls.length === 1) {
        repeated.push(await box.add('t', 'v', options).catch((error: unknown) => error));
        await box.add('t', 'v', { ...options, id: 'b' });
        throw new Error('Try again');
      }
    },
  });
  await box.add('t', 'v', options);
  await expect.poll(() => box.stats().results).toBe(0);
  expect(calls).toEqual(['a', 'a', 'b']);
  expect(repeated).toMatchObject([
    { id: 'a', kind: 'expired' },
    { result: { id: 'a', kind: 'expired' } },
    { id: 'a', kind: 'expired' },
    { id: 'b', kind: 'expired' },
  ]);
});

test.each(['before-2', 'after-2'])('reopening after %s of an expiry reports exactly the committed outcome', async (cut) => {
  const path = await location();
  crash(path, cut);
  const seen: string[] = [];
  await using box = await openOutbox(path, {
    onResults(results) {
      for (const result of results) seen.push(result.kind);
    },
  });
  await expect.poll(() => seen).toEqual(['expired']);
  await expect.poll(() => box.stats().results).toBe(0);
});

test('one commit can make more than two pages available and each fulfillment collects one complete page', async () => {
  const ids = Array.from({ length: 130 }, (_, i) => String(i));
  const pages: string[][] = [];
  const outstanding: number[] = [];
  await using box = await openOutbox(await location(), {
    maxPendingAdds: ids.length,
    onResults(results) {
      pages.push(results.map((result) => result.id));
      outstanding.push(box.stats().results);
    },
  });
  await Promise.all(ids.map(async (id) => box.add('q', 'v', { id, messageExpiryInterval: 0 })));
  await expect.poll(() => box.stats().results).toBe(0);
  expect(pages).toEqual([ids.slice(0, 64), ids.slice(64, 128), ids.slice(128)]);
  expect(outstanding).toEqual([130, 66, 2]);
  expect(box.stats().bytes).toBe(0);
});

test('retry preserves every member of a rejected page even if the callback changed its copy and added another result', async () => {
  const pages: string[][] = [];
  let rejectedAt = 0;
  await using box = await openOutbox(await location(), {
    async onResults(results) {
      pages.push(results.map((result) => result.id));
      if (pages.length === 1) {
        const [first] = results;
        assert.ok(first);
        Object.assign(first, { id: 'changed' });
        await box.add('q', 'v', { id: 'later', messageExpiryInterval: 0 });
        rejectedAt = Date.now();
        throw new Error('Try again');
      }
    },
  });
  await Promise.all(['a', 'b'].map(async (id) => box.add('q', 'v', { id, messageExpiryInterval: 0 })));
  await expect.poll(() => box.stats().reporting?.failures).toBe(1);
  const { results, reporting } = box.stats();
  expect({ results, ids: reporting?.ids }).toEqual({ results: 3, ids: ['a', 'b'] });
  // The first retry waits 1 second. The poll below allows more, so it would not notice a longer delay.
  const delay = (reporting?.retryAt ?? 0) - rejectedAt;
  expect(delay).toBeGreaterThanOrEqual(1000);
  expect(delay).toBeLessThan(2000);
  await expect.poll(() => box.stats().results).toBe(0);
  expect(pages).toEqual([['a', 'b'], ['a', 'b'], ['later']]);
});
const settings = { clientId: 'gateway', sessionExpiryInterval: 60 };

test('a session sends committed offline work and reports the broker answer after a terminal commit', async () => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  const receipt = await box.add('readings/7', 'value', {
    id: 'r7',
    messageExpiryInterval: 60,
    userProperties: [
      ['x', '1'],
      ['x', '2'],
    ],
  });
  const peer = exchangeBroker({ answer: acknowledge, immediate: true });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => results).toMatchObject([{ ...receipt, kind: 'accepted', reasonCode: 0, priorDeliveryPossible: false }]);
    expect(peer.sent(0)).toEqual(['publish readings/7 qos 1 id 1']);
    await expect.poll(() => box.stats().results).toBe(0);
    expect(box.stats()).toMatchObject({ queued: 0, linked: 0, sender: 'ready', bytes: 0 });
    await expect(box.close()).rejects.toMatchObject(invalid);
    await box.add('readings/8', 'next', { id: 'r8' });
    await expect.poll(() => results.map((r) => r.id)).toEqual(['r7', 'r8']);
  } finally {
    await session.disconnect();
  }
  expect(box.stats().sender).toBe('detached');
});

test.each([true, false])(
  'a restart restores the MQTT send order with smaller credit and Session Present %s',
  async (sessionPresent) => {
    const path = await location();
    const first = await openOutbox(path, { ...discard, maxInFlight: 2 });
    const peer = exchangeBroker();
    await Promise.all(['a', 'b', 'c'].map(async (id) => first.add('t/' + id, id, { id })));
    const start = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
    try {
      await expect.poll(() => peer.sent(0)).toEqual(['publish t/a qos 1 id 1', 'publish t/b qos 1 id 2']);
      expect(first.stats()).toMatchObject({ queued: 1, linked: 2 });
      expect(await first.lookup('a')).toMatchObject({ kind: 'linked', messageId: 1 });
      expect(first.inFlight.map((item) => item.outboxId)).toEqual(['a', 'b']);
    } finally {
      await start.disconnect({ drain: false });
      await first.close();
    }
    {
      using db = new DatabaseSync(path);
      expect(db.prepare('SELECT kind,packet,topic,boxSeq FROM outgoing ORDER BY sequence').all()).toEqual(
        [1, 2].map((boxSeq) => ({ kind: 'box', packet: null, topic: null, boxSeq })),
      );
    }
    const results: OutboxResult[] = [];
    await using box = await openOutbox(path, {
      maxInFlight: 1,
      onResults(page) {
        results.push(...page);
      },
    });
    const after = exchangeBroker({ connack: () => ({ sessionPresent, receiveMaximum: 1 }) });
    const current = await createTransportClient(after.transport, { ...settings, sessionState: box }).connect();
    try {
      const sent: string[] = [];
      for (const [index, id] of ['a', 'b', 'c'].entries()) {
        const messageId = sessionPresent && index === 2 ? 1 : index + 1;
        sent.push('publish t/' + id + ' qos 1 id ' + String(messageId) + (sessionPresent && index < 2 ? ' dup' : ''));
        await expect.poll(() => after.sent(0)).toEqual(sent);
        after.connection(0).deliver({ cmd: 'puback', messageId, reasonCode: index === 0 ? 16 : index === 1 ? 151 : 0 });
      }
      await expect
        .poll(() => results.map(({ kind, id, priorDeliveryPossible }) => [kind, id, priorDeliveryPossible]))
        .toEqual([
          ['accepted', 'a', true],
          ['refused', 'b', true],
          ['accepted', 'c', false],
        ]);
      expect(results).toMatchObject([{ reasonCode: 16 }, { reasonCode: 151 }, { reasonCode: 0 }]);
      await expect.poll(() => box.stats().bytes).toBe(0);
    } finally {
      await current.disconnect({ drain: false });
    }
  },
);

test('a resumed outbox shares credit and acknowledgment reporting with direct QoS 1 and QoS 2', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.add('saved', 'v', { id: 'key' });
  const peer = exchangeBroker({
    answer: (packet) => (packet.cmd === 'publish' && packet.qos === 2 ? acknowledge(packet) : undefined),
  });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  try {
    await expect.poll(() => peer.sent(0)).toEqual(['publish saved qos 1 id 1']);
    void session.publish('direct', 'd', { qos: 1, tag: 'key' }).catch(() => {});
    void session.publish('other', 'e', { qos: 2, tag: 'other' }).catch(() => {});
    await expect
      .poll(() => peer.sent(0))
      .toEqual(['publish saved qos 1 id 1', 'publish direct qos 1 id 2', 'publish other qos 2 id 3', 'pubrel 3']);
  } finally {
    await session.disconnect({ drain: false });
    await first.close();
  }
  await using box = await openOutbox(path, discard);
  const after = exchangeBroker({ connack: () => ({ sessionPresent: true, receiveMaximum: 1 }), answer: acknowledge });
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(after.transport, options),
    { ...settings, sessionState: box },
    {
      resume: true,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  try {
    await client.session();
    await expect.poll(() => box.inFlight.length).toBe(0);
    expect(after.sent(0)).toEqual(['pubrel 3', 'publish saved qos 1 id 1 dup', 'publish direct qos 1 id 2 dup']);
    expect(events.filter(({ kind }) => kind === 'puback')).toEqual([
      { kind: 'puback', messageId: 1, topic: 'saved', outboxId: 'key', reasonCode: 0 },
      { kind: 'puback', messageId: 2, topic: 'direct', tag: 'key', reasonCode: 0 },
    ]);
    expect(events).toContainEqual({ kind: 'pubcomp', messageId: 3, topic: 'other', tag: 'other', reasonCode: 0 });
  } finally {
    await client.disconnect();
  }
});

test('a smaller packet limit on resume cannot settle or replace a linked exchange', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.add('saved', new Uint8Array(300), { id: 'key' });
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  await expect.poll(() => peer.sent(0)).toEqual(['publish saved qos 1 id 1']);
  await session.disconnect({ drain: false });
  await first.close();
  {
    await using box = await openOutbox(path, discard);
    const after = exchangeBroker({ connack: () => ({ sessionPresent: true, maximumPacketSize: 100 }) });
    await expect(createTransportClient(after.transport, { ...settings, sessionState: box }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_SESSION_CONFLICT',
    });
    expect(after.sent(0)).not.toContain('publish saved qos 1 id 1 dup');
    expect(await box.lookup('key')).toMatchObject({ kind: 'linked', messageId: 1 });
  }
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE outgoing SET checksum=checksum+1');
  }
  await expect(openOutbox(path, discard)).rejects.toMatchObject(corrupt);
});

test.each([true, false])(
  'the worker reports a permanent local or broker limit without making a link, QoS 1 available %s',
  async (allowed) => {
    const results: OutboxResult[] = [];
    await using box = await openOutbox(await location(), {
      onResults(page) {
        results.push(...page);
      },
    });
    await box.add('saved', new Uint8Array(300), { id: 'key' });
    const peer = exchangeBroker({ connack: () => (allowed ? {} : { maximumQoS: 0 }) });
    const session = await createTransportClient(peer.transport, {
      ...settings,
      sessionState: box,
      maxPendingPublishBytes: 100,
    }).connect();
    try {
      await expect.poll(() => results).toMatchObject([{ kind: 'unsendable', reason: allowed ? 'local-limit' : 'maximum-qos' }]);
      expect(peer.sent(0)).toEqual([]);
    } finally {
      await session.disconnect();
    }
  },
);

test('a broker limit rejects only work that can never fit the connection', async () => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  await box.add('t', new Uint8Array(300), { id: 'large' });
  await box.add('t', 'v', { id: 'small' });
  const peer = exchangeBroker({ connack: () => ({ maximumPacketSize: 100 }), answer: acknowledge });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect
      .poll(() => results)
      .toMatchObject([
        { id: 'large', kind: 'unsendable', reason: 'packet-size' },
        { id: 'small', kind: 'accepted' },
      ]);
    expect(peer.sent(0)).toEqual(['publish t qos 1 id 1']);
  } finally {
    await session.disconnect({ drain: false });
  }
});

type FileOptions = Readonly<Pick<ByteClientOptions, 'clientId' | 'sessionState' | 'sessionExpiryInterval' | 'cleanStart'>>;

test('a reconnecting sender waits for subscription restoration and rejects a second lease', async () => {
  await using box = await openOutbox(await location(), discard);
  await box.add('reading', 'v', { id: 'a' });
  const peer = exchangeBroker({ withholdSuback: () => true, answer: acknowledge });
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: box },
    { resume: true, subscriptions: [{ topic: 'cmd' }] },
  );
  try {
    await expect.poll(() => peer.sent(0)).toEqual(['subscribe']);
    await expect(createTransportClient(peer.transport, { ...settings, sessionState: box }).connect()).rejects.toMatchObject(
      invalid,
    );
    await expect(box.close()).rejects.toMatchObject(invalid);
    expect(peer.connections).toHaveLength(1);
    expect(box.stats().sender).toBe('connecting');
    peer.connection(0).deliverBytes([...encodePacket({ cmd: 'suback', messageId: 1, granted: [0] })]);
    await client.session();
    await expect.poll(() => peer.sent(0)).toEqual(['subscribe', 'publish reading qos 1 id 2']);
    await expect.poll(() => box.stats().bytes).toBe(0);
  } finally {
    await client.disconnect();
  }
});

test.each(['currentSession', 'respond'])('%s can reply before SUBACK while the outbox waits', async (method) => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  await box.add('reading', 'v', { id: 'a' });
  const peer = exchangeBroker({ withholdSuback: () => true, answer: acknowledge });
  const client: ReconnectingClient = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: box },
    {
      resume: true,
      subscriptions: [
        {
          topic: 'cmd',
          qos: 1,
          onMessage:
            method === 'respond'
              ? respond(
                  () => client,
                  () => 'ok',
                  {
                    allow: (topic) => topic === 'reply',
                    onReplyError(error) {
                      throw error;
                    },
                  },
                )
              : async () => {
                  const session = await client.currentSession();
                  await session.publish('reply', 'ok', { qos: 1 });
                },
        },
      ],
    },
  );
  try {
    await expect.poll(() => peer.sent(0)).toEqual(['subscribe']);
    const wire = peer.connection(0);
    const subscription = wire.packets.find((packet) => packet.cmd === 'subscribe');
    assert(subscription?.subscriptionIdentifier !== undefined);
    wire.deliverBytes([
      ...encodePacket({
        cmd: 'publish',
        topic: 'cmd',
        payload: Uint8Array.of(1),
        messageId: 9,
        qos: 1,
        subscriptionIdentifiers: [subscription.subscriptionIdentifier],
        responseTopic: 'reply',
        correlationData: Uint8Array.of(7),
      }),
    ]);
    const early = ['subscribe', 'publish reply qos 1 id 2', 'puback 9'];
    await expect.poll(() => peer.sent(0)).toEqual(early);
    const reply = wire.packets.find((packet) => packet.cmd === 'publish');
    expect(reply?.correlationData).toEqual(method === 'respond' ? Uint8Array.of(7) : undefined);
    expect(box.stats()).toMatchObject({ sender: 'connecting', queued: 1, linked: 0 });
    expect(results).toEqual([]);
    wire.deliverBytes([...encodePacket({ cmd: 'suback', messageId: 1, granted: [1] })]);
    await client.session();
    await expect.poll(() => results).toMatchObject([{ id: 'a', kind: 'accepted' }]);
    expect(peer.sent(0)).toEqual([...early, 'publish reading qos 1 id 3']);
  } finally {
    await client.disconnect();
  }
});

test('a factory that substitutes its own state never gets an outbox handoff', async () => {
  await using box = await openOutbox(await location(), discard);
  await box.add('t', 'v');
  const peer = exchangeBroker({ answer: acknowledge });
  const client = createReconnectingClient(
    (_options: FileOptions) => createTransportClient(peer.transport, settings),
    { ...settings, sessionState: box },
    { resume: true },
  );
  try {
    const session = await client.session();
    await session.ping();
    expect(peer.sent(0)).toEqual(['pingreq']);
    expect(box.stats()).toMatchObject({ queued: 1, sender: 'waiting' });
  } finally {
    await client.disconnect();
  }
});

test('an accepted ACK is durable even before the native write returns', async () => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  const peer = exchangeBroker({ immediate: true, answer: acknowledge, hold: ({ cmd }) => cmd === 'publish' });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await box.add('t', 'v', { id: 'a' });
    await expect.poll(() => results).toMatchObject([{ id: 'a', kind: 'accepted' }]);
    expect(box.inFlight).toHaveLength(0);
    expect(session.status().publishing.pending).toBe(1);
  } finally {
    peer.releaseWrites();
    await session.disconnect();
  }
});

test('a reset under another Client Identifier keeps the exchanges of the outbox', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.add('t', 'v', { id: 'row' });
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  await expect.poll(() => peer.sent(0).length).toBe(1);
  const direct = session.publish('d', 'direct', { qos: 1 }).catch(() => {});
  await expect.poll(() => peer.sent(0).length).toBe(2);
  await session.disconnect({ drain: false });
  await direct;
  const before = first.inFlight;
  expect(before).toMatchObject([{ topic: 't', outboxId: 'row' }, { topic: 'd' }]);
  for (const requested of [{ clientId: 'other' }, {}]) {
    const client = createReconnectingClient(
      (options: ReadonlyDeep<Partial<ByteClientOptions>>) =>
        createTransportClient(peer.transport, { clientId: 'other', ...options }),
      { sessionExpiryInterval: settings.sessionExpiryInterval, sessionState: first, ...requested },
      { resume: true },
    );
    client.resetSession();
    await expect(client.session()).rejects.toMatchObject(invalid);
    await client.disconnect();
  }
  expect(peer.connections).toHaveLength(1);
  await first.close();
  await using box = await openOutbox(path, discard);
  expect(box.clientId).toBe(settings.clientId);
  expect(box.inFlight).toEqual(before);
  expect(await box.lookup('row')).toMatchObject({ kind: 'linked' });
});

test('a reset keeps the device identity and drops only direct exchanges even when their tag matches an outbox ID', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.add('t', 'v', { id: 'row' });
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  await expect.poll(() => peer.sent(0).length).toBe(1);
  const direct = session.publish('d', 'direct', { qos: 1, tag: 'row' }).catch(() => {});
  await expect.poll(() => peer.sent(0).length).toBe(2);
  await session.disconnect({ drain: false });
  await direct;
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    () => {
      throw new Error('No transport');
    },
    { ...settings, sessionState: first },
    {
      resume: true,
      onReconnect: (event) => {
        events.push(event);
      },
    },
  );
  client.resetSession();
  await expect(client.session()).rejects.toThrow('No transport');
  await client.disconnect();
  await first.close();
  expect(events).toMatchObject([{ kind: 'stopped', dropped: [{ topic: 'd', tag: 'row' }] }]);
  const results: OutboxResult[] = [];
  await using box = await openOutbox(path, {
    onResults(page) {
      results.push(...page);
    },
  });
  expect(box.clientId).toBeUndefined();
  expect(await box.lookup('row')).toMatchObject({ kind: 'queued' });
  const after = exchangeBroker({ answer: acknowledge });
  await expect(
    createTransportClient(after.transport, { ...settings, sessionState: box, clientId: 'other' }).connect(),
  ).rejects.toMatchObject(invalid);
  expect(after.connections).toHaveLength(0);
  const current = await createTransportClient(after.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => results).toMatchObject([{ kind: 'accepted', priorDeliveryPossible: true }]);
  } finally {
    await current.disconnect();
  }
});

test.each([true, false])('a linked deadline only prevents a fresh attempt, Session Present %s', async (sessionPresent) => {
  const path = await location();
  const first = await openOutbox(path, discard);
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  const receipt = await first.add('t', 'v', { id: 'a', messageExpiryInterval: 2 });
  await expect.poll(() => peer.sent(0)).toEqual(['publish t qos 1 id 1']);
  await session.disconnect({ drain: false });
  await first.close();
  assert.ok(receipt.expiresAt !== undefined);
  await delay(Math.max(0, receipt.expiresAt - Date.now() - 950));
  const results: OutboxResult[] = [];
  await using box = await openOutbox(path, {
    onResults(page) {
      results.push(...page);
    },
  });
  expect(box.stats()).toMatchObject({ linked: 1, queued: 0 });
  const after = exchangeBroker({ connack: () => ({ sessionPresent }), answer: acknowledge });
  const current = await createTransportClient(after.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect
      .poll(() => results)
      .toMatchObject([{ kind: sessionPresent ? 'accepted' : 'expired', priorDeliveryPossible: true }]);
    expect(after.sent(0)).toEqual(sessionPresent ? ['publish t qos 1 id 1 dup'] : []);
    const packets = after.connection(0).packets.filter((packet) => packet.cmd === 'publish');
    expect(packets.map((packet) => packet.messageExpiryInterval)).toEqual(sessionPresent ? [1] : []);
  } finally {
    await current.disconnect({ drain: false });
  }
});

test('waiting for native space preserves the deadline at submission and cannot let a later message pass', async () => {
  let reads = 0;
  let holding = false;
  let drained: (() => void) | undefined;
  const peer = exchangeBroker({
    answer: acknowledge,
    buffered: () => (holding && ++reads > 2 ? 256 : 0),
    onDrain(wake) {
      drained = wake;
      return () => {
        drained = undefined;
      };
    },
  });
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box, maxBufferedBytes: 256 }).connect();
  try {
    holding = true;
    const [first] = await Promise.all([box.add('a', '1', { id: 'a', messageExpiryInterval: 2 }), box.add('b', '2', { id: 'b' })]);
    assert.ok(first.expiresAt !== undefined);
    await expect.poll(() => box.stats().linked).toBe(2);
    await expect.poll(() => typeof drained).toBe('function');
    expect(peer.sent(0)).toEqual([]);
    await delay(Math.max(0, first.expiresAt - Date.now() - 950));
    holding = false;
    drained?.();
    await expect
      .poll(() => results)
      .toMatchObject([
        { id: 'a', kind: 'expired' },
        { id: 'b', kind: 'accepted' },
      ]);
    expect(peer.sent(0)).toEqual(['publish b qos 1 id 2']);
    await session.ping();
  } finally {
    holding = false;
    drained?.();
    await session.disconnect({ drain: false });
  }
});

test('an immediate ACK is authoritative when the native write later fails', async () => {
  const results: OutboxResult[] = [];
  const path = await location();
  const box = await openOutbox(path, {
    onResults(page) {
      results.push(...page);
    },
  });
  const peer = exchangeBroker({
    immediate: true,
    answer: acknowledge,
    fail: ({ cmd }) => (cmd === 'publish' ? new Error('lost write') : undefined),
  });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await box.add('reading', 'value', { id: 'r' });
    await expect.poll(() => results).toMatchObject([{ id: 'r', kind: 'accepted' }]);
    await expect.poll(() => box.stats().bytes).toBe(0);
  } finally {
    await session.disconnect().catch(() => {});
    await box.close();
  }
  await using reopened = await openOutbox(path, discard);
  expect(reopened.inFlight).toHaveLength(0);
  expect(reopened.stats().bytes).toBe(0);
});

test('an offline backlog uses both shared admission and broker credit without starving direct work', async () => {
  const peer = exchangeBroker({ connack: () => ({ receiveMaximum: 2 }) });
  await using box = await openOutbox(await location(), { ...discard, maxPendingAdds: 80 });
  await Promise.all(Array.from({ length: 80 }, async (_, index) => box.add('readings/' + String(index), 'v')));
  const session = await createTransportClient(peer.transport, {
    ...settings,
    sessionState: box,
    maxPendingPublishes: 2,
    maxWaitingPublishes: 1,
  }).connect();
  try {
    await expect.poll(() => peer.sent(0).length).toBe(2);
    await expect.poll(() => session.status().publishing.waiting).toBe(1);
    expect(session.status().publishing.pending).toBe(2);
    expect(box.stats()).toMatchObject({ queued: 78, linked: 2 });
    await session.ping();
    expect(peer.sent(0).at(-1)).toBe('pingreq');
    peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
    await expect.poll(() => peer.sent(0).at(-1)).toBe('publish readings/2 qos 1 id 3');
    expect(box.stats()).toMatchObject({ queued: 77, linked: 2 });
  } finally {
    await session.disconnect({ drain: false });
  }
});

test.each([
  ['before-5', 0, 0, ''],
  ['after-5', 2, 0, ''],
  ['between', 2, 0, 't/a'],
  ['before-6', 2, 0, 't/at/b'],
  ['after-6', 0, 2, 't/at/b'],
  ['before-7', 0, 2, 't/at/b'],
  ['after-7', 0, 2, 't/at/b'],
  ['before-8', 0, 2, 't/at/b'],
  ['after-8', 0, 0, 't/at/b'],
] as const)('process death at %s preserves the complete link or result group', async (cut, linked, results, writes) => {
  const path = await location();
  crash(path, cut, true);
  expect(await readFile(path + '.writes', 'utf8').catch(() => '')).toBe(writes);
  const completed = ['after-8', 'before-8'].includes(cut);
  expect(await readFile(path + '.effects', 'utf8').catch(() => '')).toBe(completed ? 'a,b' : '');
  const observed: OutboxResult[] = [];
  const box = await openOutbox(path, {
    onResults(page) {
      observed.push(...page);
    },
  });
  const queued = cut === 'before-5' ? 2 : 0;
  expect(box.stats()).toMatchObject({ queued, linked, results });
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }), answer: acknowledge });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => box.stats().bytes).toBe(0);
    const replay = linked === 2 ? ' dup' : '';
    expect(peer.sent(0)).toEqual(linked + queued ? ['publish t/a qos 1 id 1' + replay, 'publish t/b qos 1 id 2' + replay] : []);
    expect(observed.map(({ id, priorDeliveryPossible }) => [id, priorDeliveryPossible])).toEqual(
      cut === 'after-8'
        ? []
        : [
            ['a', linked === 2],
            ['b', linked === 2],
          ],
    );
  } finally {
    await session.disconnect({ drain: false });
    await box.close();
  }
  await using next = await openOutbox(path, discard);
  expect(next.stats().bytes).toBe(0);
});

test('the broker can answer an active resumed exchange while the preceding replay write is still pending', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await Promise.all(['a', 'b'].map(async (id) => first.add('t/' + id, id, { id })));
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  await expect.poll(() => peer.sent(0).length).toBe(2);
  await session.disconnect({ drain: false });
  await first.close();
  const results: OutboxResult[] = [];
  await using box = await openOutbox(path, {
    onResults(page) {
      results.push(...page);
    },
  });
  const after = exchangeBroker({
    connack: () => ({ sessionPresent: true }),
    hold: ({ topic }) => topic === 't/a',
    answer: acknowledge,
    immediate: true,
  });
  const resumed = await createTransportClient(after.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => after.sent(0)).toEqual(['publish t/a qos 1 id 1 dup']);
    after.connection(0).deliver({ cmd: 'puback', messageId: 2, reasonCode: 151 });
    await expect
      .poll(() => results)
      .toMatchObject([
        { id: 'a', kind: 'accepted' },
        { id: 'b', kind: 'refused', reasonCode: 151 },
      ]);
    after.releaseWrites();
    await box.add('t/c', 'c', { id: 'c' });
    await expect.poll(() => box.stats().bytes).toBe(0);
    expect(after.sent(0)).toEqual(['publish t/a qos 1 id 1 dup', 'publish t/c qos 1 id 1']);
    await resumed.ping();
  } finally {
    after.releaseWrites();
    await resumed.disconnect({ drain: false });
  }
});

async function blockedWriter(box: Readonly<Outbox>, resumed: boolean) {
  let reads = 0;
  let holding = false;
  let drained: (() => void) | undefined;
  const peer = exchangeBroker({
    connack: () => {
      holding = true;
      return { sessionPresent: resumed };
    },
    buffered: () => (holding && ++reads > (resumed ? 0 : 1) ? 256 : 0),
    onDrain(wake) {
      drained = wake;
      return () => {
        drained = undefined;
      };
    },
  });
  const ended = Promise.withResolvers<unknown>();
  const session = await createTransportClient(peer.transport, {
    ...settings,
    sessionState: box,
    maxBufferedBytes: 256,
    onSessionEnd: (end) => {
      ended.resolve(end);
    },
  }).connect();
  function release() {
    holding = false;
    drained?.();
  }
  return {
    session,
    ended: ended.promise,
    release,
    async answer() {
      await expect.poll(() => typeof drained).toBe('function');
      expect(peer.sent(0)).toEqual([]);
      peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
    },
    sent: () => peer.sent(0),
    async [Symbol.asyncDispose]() {
      release();
      await session.disconnect({ drain: false }).catch(() => {});
    },
  };
}

test('a PUBACK during native backpressure completes the original exchange and cancels its pending replay', async () => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  await box.add('value', 'first', { id: 'a' });
  const first = exchangeBroker();
  const current = await createTransportClient(first.transport, { ...settings, sessionState: box }).connect();
  await expect.poll(() => first.sent(0).length).toBe(1);
  await current.disconnect({ drain: false });
  await using writer = await blockedWriter(box, true);
  await writer.answer();
  await expect.poll(() => results).toMatchObject([{ id: 'a', kind: 'accepted', priorDeliveryPossible: true }]);
  writer.release();
  await expect.poll(() => writer.session.status().publishing.activeExchanges).toBe(0);
  expect(writer.sent()).toEqual([]);
  await writer.session.ping();
});

test('a fresh link cannot be acknowledged during native backpressure before its first submission', async () => {
  const results: OutboxResult[] = [];
  await using box = await openOutbox(await location(), {
    onResults(page) {
      results.push(...page);
    },
  });
  await box.add('value', 'first', { id: 'a' });
  await using writer = await blockedWriter(box, false);
  await writer.answer();
  await expect(writer.ended).resolves.toMatchObject({ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL' } });
  expect(results).toEqual([]);
  expect(await box.lookup('a')).toMatchObject({ kind: 'linked' });
});

test('only retained successors wait for the same topic and a stalled result page cannot hold the next head', async () => {
  const block = Promise.withResolvers<void>();
  await using box = await openOutbox(await location(), { maxInFlight: 4, onResults: async () => block.promise });
  await Promise.all([
    box.add('x', 'one', { id: 'a', retain: true }),
    box.add('x', '', { id: 'delete', retain: true }),
    box.add('x', 'event', { id: 'b' }),
    box.add('X', 'other', { id: 'c', retain: true }),
    box.add('x', 'three', { id: 'd', retain: true }),
  ]);
  await expect(box.add('x', 'one', { id: 'a' })).rejects.toMatchObject(invalid);
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  const packets = () =>
    peer
      .connection(0)
      .packets.filter((packet) => packet.cmd === 'publish')
      .map(({ topic, retain, payload }) => [topic, retain, Buffer.from(payload).toString()]);
  try {
    await expect.poll(packets).toEqual([
      ['x', true, 'one'],
      ['x', false, 'event'],
      ['X', true, 'other'],
    ]);
    for (const messageId of [2, 3]) peer.connection(0).deliver({ cmd: 'puback', messageId, reasonCode: 0 });
    await expect.poll(() => box.stats().results).toBe(2);
    expect(await box.lookup('delete')).toMatchObject({ kind: 'queued' });
    expect(packets()).toHaveLength(3);
    peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 151 });
    await expect.poll(() => packets().at(-1)).toEqual(['x', true, '']);
    expect(await box.lookup('a')).toMatchObject({ kind: 'refused', reasonCode: 151 });
    expect(await box.lookup('d')).toMatchObject({ kind: 'queued' });
    peer.connection(0).deliver({ cmd: 'puback', messageId: 4, reasonCode: 0 });
    await expect.poll(() => packets().at(-1)).toEqual(['x', true, 'three']);
    peer.connection(0).deliver({ cmd: 'puback', messageId: 5, reasonCode: 0 });
    await expect.poll(() => box.stats().results).toBe(5);
    block.resolve();
    await expect.poll(() => box.stats().bytes).toBe(0);
  } finally {
    block.resolve();
    await session.disconnect({ drain: false });
  }
});

test.each([true, false])(
  'a blocked delete expires behind a linked head across restart with Session Present %s',
  async (sessionPresent) => {
    const path = await location();
    const first = await openOutbox(path, discard);
    const peer = exchangeBroker();
    await first.add('x', 'first', { id: 'a', retain: true });
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
    await expect.poll(() => peer.sent(0)).toEqual(['publish x qos 1 id 1']);
    const receipt = await first.add('x', '', { id: 'delete', retain: true, messageExpiryInterval: 2 });
    await first.add('x', 'last', { id: 'b', retain: true });
    await session.disconnect({ drain: false });
    await first.close();
    assert.ok(receipt.expiresAt !== undefined);
    await delay(Math.max(0, receipt.expiresAt - Date.now() - 950));
    const results: OutboxResult[] = [];
    await using box = await openOutbox(path, {
      onResults(page) {
        results.push(...page);
      },
    });
    await expect.poll(() => results).toMatchObject([{ id: 'delete', kind: 'expired' }]);
    const after = exchangeBroker({ connack: () => ({ sessionPresent }) });
    const current = await createTransportClient(after.transport, { ...settings, sessionState: box }).connect();
    try {
      await expect.poll(() => after.sent(0)).toEqual(['publish x qos 1 id 1' + (sessionPresent ? ' dup' : '')]);
      expect(await box.lookup('b')).toMatchObject({ kind: 'queued' });
      after.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
      await expect.poll(() => after.sent(0).length).toBe(2);
      const sent = after.connection(0).packets.filter((packet) => packet.cmd === 'publish');
      expect(sent.map((packet) => Buffer.from(packet.payload).toString())).toEqual(['first', 'last']);
      expect(sent.every((packet) => packet.retain === true)).toBe(true);
      const last = sent.at(-1);
      assert.ok(last?.qos === 1);
      after.connection(0).deliver({ cmd: 'puback', messageId: last.messageId, reasonCode: 0 });
      await expect.poll(() => box.stats().bytes).toBe(0);
      expect(results.map((r) => r.id)).toEqual(['delete', 'a', 'b']);
    } finally {
      await current.disconnect({ drain: false });
    }
  },
);

test('Retain Available 0 refuses fresh heads and deletions but cannot erase a mandatory retry', async () => {
  const path = await location();
  const first = await openOutbox(path, discard);
  await first.add('x', 'first', { id: 'a', retain: true });
  await first.add('x', '', { id: 'delete', retain: true });
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: first }).connect();
  await expect.poll(() => peer.sent(0)).toEqual(['publish x qos 1 id 1']);
  await session.disconnect({ drain: false });
  await first.close();
  const results: OutboxResult[] = [];
  await using box = await openOutbox(path, {
    onResults(page) {
      results.push(...page);
    },
  });
  const conflict = exchangeBroker({ connack: () => ({ sessionPresent: true, retainAvailable: false }) });
  await expect(createTransportClient(conflict.transport, { ...settings, sessionState: box }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_SESSION_CONFLICT',
  });
  expect(await box.lookup('a')).toMatchObject({ kind: 'linked' });
  await box.add('x', '', { id: 'normal' });
  const fresh = exchangeBroker({ connack: () => ({ sessionPresent: false, retainAvailable: false }), answer: acknowledge });
  const current = await createTransportClient(fresh.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => box.stats().bytes).toBe(0);
    expect(fresh.sent(0)).toEqual(['publish x qos 1 id 1']);
    expect(results).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ id: 'a', kind: 'unsendable', reason: 'retain-unavailable', priorDeliveryPossible: true }),
        expect.objectContaining({ id: 'delete', kind: 'unsendable', reason: 'retain-unavailable', priorDeliveryPossible: false }),
        expect.objectContaining({ id: 'normal', kind: 'accepted' }),
      ]),
    );
  } finally {
    await current.disconnect();
  }
});

test('the dispatch index skips a long blocked prefix and opening checks the derived ready bits', async () => {
  const path = await location();
  const box = await openOutbox(path, discard);
  for (let page = 0; page < 16; page++)
    await Promise.all(
      Array.from({ length: 64 }, async (_, index) => box.add('x', 'value', { id: String(page * 64 + index), retain: true })),
    );
  await box.add('y', 'independent', { id: 'last', retain: true });
  await box.close();
  {
    using db = new DatabaseSync(path);
    expect(db.prepare('SELECT id FROM entry WHERE ready=1 ORDER BY seq LIMIT 2').all()).toEqual([{ id: '0' }, { id: 'last' }]);
    const plans = db
      .prepare(
        'EXPLAIN QUERY PLAN SELECT CAST(seq AS TEXT) AS stamp,retained,charge-length(CAST(id AS BLOB))-256 AS size FROM entry WHERE ready=1 ORDER BY seq LIMIT 2',
      )
      .all();
    expect(plans.map((row) => String(row['detail'])).join(' ')).toContain('dispatchable');
    const lookup = db
      .prepare(
        'EXPLAIN QUERY PLAN SELECT CAST(seq AS TEXT) AS stamp FROM entry WHERE retained=1 AND result IS NULL AND topic=? ORDER BY seq LIMIT 1',
      )
      .all('x');
    expect(lookup.map((row) => String(row['detail'])).join(' ')).toContain('retained_live');
  }
  {
    await using restored = await openOutbox(path, discard);
    const peer = exchangeBroker();
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: restored }).connect();
    try {
      await expect.poll(() => peer.sent(0)).toEqual(['publish x qos 1 id 1', 'publish y qos 1 id 2']);
    } finally {
      await session.disconnect({ drain: false });
    }
  }
  {
    using db = new DatabaseSync(path);
    db.exec("UPDATE entry SET ready=1 WHERE id='1'");
  }
  await expect(openOutbox(path, discard)).rejects.toMatchObject(corrupt);
});

test.each(['before-6', 'after-6'])('a kill at %s commits both retained settlement and head promotion or neither', async (cut) => {
  const path = await location();
  crash(path, cut, true, 'retained');
  expect(await readFile(path + '.writes', 'utf8')).toBe('x');
  const settled = cut === 'after-6';
  {
    using db = new DatabaseSync(path);
    expect(db.prepare('SELECT id,ready,result FROM entry ORDER BY seq').all()).toEqual([
      { id: 'a', ready: 0, result: settled ? 'accepted' : null },
      { id: 'b', ready: Number(settled), result: null },
    ]);
  }
  await using box = await openOutbox(path, discard);
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }), answer: acknowledge });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
  try {
    await expect.poll(() => box.stats().bytes).toBe(0);
    const sent = peer
      .connection(0)
      .packets.filter((packet) => packet.cmd === 'publish')
      .map((packet) => [Buffer.from(packet.payload).toString(), packet.dup]);
    expect(sent).toEqual(
      settled
        ? [['b', false]]
        : [
            ['a', true],
            ['b', false],
          ],
    );
  } finally {
    await session.disconnect();
  }
});

test.each(['before-1', 'after-1'])(
  'a kill at %s of a lost session cannot promote a retained successor past its predecessor',
  async (cut) => {
    const path = await location();
    crash(path, 'before-6', true, 'retained');
    crash(path, cut, true, 'clear');
    await using box = await openOutbox(path, discard);
    expect(await box.lookup('a')).toMatchObject({ kind: cut === 'before-1' ? 'linked' : 'queued' });
    expect(await box.lookup('b')).toMatchObject({ kind: 'queued' });
    const peer = exchangeBroker({ answer: acknowledge });
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: box }).connect();
    try {
      await expect.poll(() => box.stats().bytes).toBe(0);
      const sent = peer
        .connection(0)
        .packets.filter((packet) => packet.cmd === 'publish')
        .map((packet) => [Buffer.from(packet.payload).toString(), packet.dup]);
      expect(sent).toEqual([
        ['a', false],
        ['b', false],
      ]);
    } finally {
      await session.disconnect();
    }
  },
);

test('a drain waits through collection, including waiting adds, and excludes later work', async () => {
  const gate = Promise.withResolvers<void>();
  const observed: string[] = [];
  await using box = await openOutbox(await location(), {
    maxItems: 1,
    maxPendingAdds: 1,
    async onResults(page) {
      observed.push(...page.map((item) => item.id));
      await gate.promise;
    },
  });
  const a = box.add('x', 'one', { id: 'a', messageExpiryInterval: 0 });
  const b = box.add('x', 'two', { id: 'b', wait: true, messageExpiryInterval: 0 });
  let finished = false;
  const drain = box.drain().then(() => {
    finished = true;
  });
  const c = box.add('x', 'three', { id: 'c', wait: true });
  await a;
  await expect.poll(() => observed).toEqual(['a']);
  expect(box.stats()).toMatchObject({ waitingAdds: 2, results: 1 });
  expect(finished).toBe(false);
  gate.resolve();
  await Promise.all([b, drain, c]);
  expect(observed).toEqual(['a', 'b']);
  expect(await box.lookup('b')).toBeUndefined();
  expect(await box.lookup('c')).toMatchObject({ kind: 'queued' });
  expect(box.stats()).toMatchObject({ waitingAdds: 0, waitingBytes: 0 });
});

test('a repeated ID checks the stored bytes even behind a full queue', async () => {
  const path = await location();
  const first = await openOutbox(path, { ...discard, maxItems: 1 });
  const receipt = await first.add('x', 'a', { id: 'a' });
  await first.close();
  const box = await openOutbox(path, { ...discard, maxItems: 1, maxWaitingAdds: 1 });
  const wait = box.add('x', 'b', { id: 'b', wait: true });
  const closing = wait.catch((error: unknown) => error);
  const drain = box.drain().catch((error: unknown) => error);
  try {
    await expect(box.add('x', 'a', { id: 'a', wait: true })).resolves.toEqual(receipt);
    await expect(box.add('x', 'z', { id: 'a', wait: true })).rejects.toMatchObject(invalid);
    await expect(box.add('x', 'c', { id: 'c', wait: true })).rejects.toMatchObject(full);
    expect(box.stats()).toMatchObject({ waitingAdds: 1, waitingBytes: 266 });
  } finally {
    await box.close();
    expect(await Promise.all([closing, drain])).toMatchObject([{ code: 'ERR_MQTT_CLOSING' }, { code: 'ERR_MQTT_CLOSING' }]);
  }
  await using after = await openOutbox(path, discard);
  expect(await after.lookup('b')).toBeUndefined();
});

test('cancelling the first waiter releases the next one without letting a new small add bypass it', async () => {
  await using box = await openOutbox(await location(), { ...discard, maxBytes: 533, maxWaitingBytes: 534 });
  await box.add('t', 'a', { id: 'a' });
  const controller = new AbortController();
  const large = box.add('t', 'bbb', { wait: true, signal: controller.signal, id: 'b' });
  const small = box.add('t', 'c', { wait: true, id: 'c' });
  await expect(box.add('t', 'd', { id: 'd' })).rejects.toMatchObject({
    ...full,
    message: 'Earlier MQTT outbox additions are waiting for space',
  });
  await expect(box.add('t', 'd', { wait: true })).rejects.toMatchObject(full);
  expect(box.stats()).toMatchObject({ waitingAdds: 2, waitingBytes: 534 });
  const reason = new Error('stop waiting');
  controller.abort(reason);
  await expect(large).rejects.toBe(reason);
  await expect(small).resolves.toMatchObject({ id: 'c' });
  expect(await box.lookup('b')).toBeUndefined();
  const stop = new AbortController();
  const drain = box.drain({ signal: stop.signal });
  stop.abort(reason);
  await expect(drain).rejects.toBe(reason);
  await expect(box.drain({ signal: stop.signal })).rejects.toBe(reason);
  await expect(box.add('t', 'v', { signal: stop.signal, wait: true })).rejects.toBe(reason);
  expect(box.stats()).toMatchObject({ queued: 2, waitingAdds: 0 });
});

test('the wait owns the packet, respects the pending limit and bypasses a held result for a retry', async () => {
  const gate = Promise.withResolvers<void>();
  await using box = await openOutbox(await location(), {
    maxItems: 1,
    maxPendingAdds: 1,
    maxPendingBytes: 271,
    async onResults() {
      await gate.promise;
    },
  });
  const expired = { id: 'a', messageExpiryInterval: 0, wait: true };
  const a = box.add('t', 'a', expired);
  const bytes = Buffer.from('bc');
  const b = box.add('t', bytes, { id: 'b', wait: true });
  bytes.fill(0);
  await a;
  await expect(box.add('t', 'a', expired)).rejects.toBeInstanceOf(OutboxSettledError);
  await expect(box.add('t', 'ccccccc', { id: 'c', wait: true })).rejects.toMatchObject(full);
  expect(box.stats()).toMatchObject({ waitingAdds: 1, results: 1 });
  gate.resolve();
  const receipt = await b;
  await expect(box.add('t', 'bc', { id: 'b', wait: true })).resolves.toEqual(receipt);
});

test('a later retry of a waiting ID sees the insert even behind a blocked add', async () => {
  const gate = Promise.withResolvers<void>();
  await using box = await openOutbox(await location(), {
    maxItems: 1,
    async onResults() {
      await gate.promise;
    },
  });
  await box.add('t', '', { messageExpiryInterval: 0 });
  const first = box.add('t', 'original', { id: 'a', wait: true });
  const controller = new AbortController();
  const blocked = box.add('t', 'blocked', { id: 'b', wait: true, signal: controller.signal });
  const same = box.add('t', 'original', { id: 'a', wait: true });
  const conflict = box.add('t', 'other', { id: 'a', wait: true }).catch((error: unknown) => error);
  gate.resolve();
  await expect(same).resolves.toEqual(await first);
  expect(await conflict).toMatchObject(invalid);
  expect(box.stats()).toMatchObject({ waitingAdds: 1, queued: 1 });
  controller.abort();
  await expect(blocked).rejects.toBe(controller.signal.reason);
});

test('abort cannot undo admission and a packet too large for empty storage never waits', async () => {
  const path = await location();
  await expect(openOutbox(path, { ...discard, maxWaitingBytes: 0 })).rejects.toMatchObject(invalid);
  await expect(openOutbox(path, { ...discard, maxWaitingAdds: 0 })).rejects.toMatchObject(invalid);
  await using box = await openOutbox(path, { ...discard, maxBytes: 266 });
  await expect(box.add('t', 'aa', { id: 'a', wait: true })).rejects.toMatchObject(full);
  const controller = new AbortController();
  const committed = box.add('t', 'a', { id: 'a', wait: true, signal: controller.signal });
  controller.abort();
  await expect(committed).resolves.toMatchObject({ id: 'a' });
  expect(box.stats()).toMatchObject({ waitingAdds: 0, queued: 1 });
});

test('a drain covers reopened rows and waits for the callback to succeed after a rejection', async () => {
  const path = await location();
  const box = await openOutbox(path, {
    async onResults() {
      await new Promise<void>(() => {});
    },
  });
  await box.add('t', 'a', { id: 'a', messageExpiryInterval: 0 });
  await box.close();
  let calls = 0;
  await using again = await openOutbox(path, {
    onResults() {
      if (++calls === 1) throw new Error('again');
    },
  });
  await again.drain({ signal: AbortSignal.timeout(5000) });
  expect(calls).toBe(2);
  expect(again.stats()).toMatchObject({ results: 0, bytes: 0 });
  await again.drain();
});

// A DNS lookup cannot be canceled, so an opener can fail some time after the abort.
const slowOpen = (opening: () => void): ByteTransport => ({
  name: 'slow lookup',
  async open(_inbound, { signal }) {
    opening();
    if (!signal.aborted) await once(signal, 'abort');
    await delay(50);
    throw new Error('lookup canceled');
  },
});

test('close() waits for the canceled attempt of a stopped reconnecting client', async () => {
  const path = await location();
  const box = await openOutbox(path, discard);
  await box.add('readings/7', 'x', { id: 'r7' });
  const opening = Promise.withResolvers<void>();
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(slowOpen(opening.resolve), options),
    { ...settings, sessionState: box },
    { resume: true },
  );
  client.session().catch(() => {});
  await opening.promise;
  await expect(box.close()).rejects.toMatchObject(invalid);
  await client.disconnect();
  expect(box.stats().sender).toBe('connecting');
  // Another client could reset the session while the first one still ends.
  expect(() =>
    createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(slowOpen(opening.resolve), options),
      { ...settings, sessionState: box },
      { resume: true },
    ),
  ).toThrow(expect.objectContaining(invalid));
  await box.close();
  expect(box.stats().sender).toBe('detached');
  await using next = await openOutbox(path, discard);
  expect(next.stats()).toMatchObject({ queued: 1, linked: 0 });
});

test('close() works when an opener stops the client before it returns a promise', async () => {
  const box = await openOutbox(await location(), discard);
  const closed = Promise.withResolvers<void>();
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) =>
      createTransportClient(
        slowOpen(() => {
          void client
            .disconnect()
            .then(async () => box.close())
            .then(closed.resolve, closed.reject);
        }),
        options,
      ),
    { ...settings, sessionState: box },
    { resume: true },
  );
  client.session().catch(() => {});
  await expect(closed.promise).resolves.toBeUndefined();
});

test('close() waits for an aborted attempt without a reconnecting client', async () => {
  const box = await openOutbox(await location(), discard);
  const controller = new AbortController();
  const reason = new Error('signed out');
  const opening = Promise.withResolvers<void>();
  const connecting = createTransportClient(slowOpen(opening.resolve), {
    ...settings,
    sessionState: box,
    signal: controller.signal,
  }).connect();
  const outcome = connecting.catch((error: unknown) => error);
  await opening.promise;
  controller.abort(reason);
  const closing = box.close();
  expect(box.close()).toBe(closing);
  await closing;
  expect(await outcome).toBe(reason);
});

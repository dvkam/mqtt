import assert from 'node:assert/strict';
import { once } from 'node:events';
import { fork, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createTransportClient } from '../src/portableClient.js';
import { acknowledge, exchangeBroker } from './experiments/exchange-broker.js';
import { mkdtemp, readFile, rm, writeFile, stat, truncate } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, expect, test } from 'vitest';
import { MqttError } from '../src/mqttError.js';
import { openSessionStore, type SessionFileStore } from '../src/sessionFile.js';
import { connectionInfo } from './experiments/durable-session.js';
import { testSessionStore, type SessionStore } from './session-store-conformance.js';

const stores = new Set<SessionFileStore>();
const directories: string[] = [];

async function location(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'mqtt-file-'));
  directories.push(directory);
  return join(directory, 'state.db');
}

async function open(path: string) {
  const store = await openSessionStore(path);
  stores.add(store);
  return store;
}

afterEach(async () => {
  for (const store of stores) await store.shutdown();
  stores.clear();
  for (const directory of directories.splice(0)) await rm(directory, { recursive: true, force: true });
});

async function file(path: string): Promise<SessionStore> {
  const store = await open(path);
  return {
    binding: store.binding,
    durable: {
      settle: async () => {
        await store.idle();
      },
      batches: store.batches,
      fail: store.fail,
      async reopen() {
        await store.shutdown();
        return file(path);
      },
    },
  };
}

testSessionStore('a SQLite session in a worker', true, async () => file(await location()));

test('another opener cannot take over a session file, even between commits', async () => {
  const path = await location();
  const first = await open(path);
  expect(first.created).toBe(true);
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_IN_USE' });
  const lease = first.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo(), false);
  await lease.release();
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_IN_USE' });
  await first.shutdown();
  const second = await open(path);
  expect(second.created).toBe(false);
  expect(second.binding.state.clientId).toBe('client');
});

test.each(['empty', 'garbage', 'foreign', 'newer', 'damaged'])('a %s file is never reset or replaced', async (kind) => {
  const path = await location();
  if (kind === 'empty' || kind === 'garbage') await writeFile(path, kind === 'empty' ? '' : 'not a session');
  else {
    if (kind !== 'foreign') await (await open(path)).shutdown();
    using db = new DatabaseSync(path);
    if (kind === 'newer') db.exec('PRAGMA user_version=2');
    else if (kind === 'damaged') db.exec('DELETE FROM session');
    else db.exec("CREATE TABLE notes (value TEXT); INSERT INTO notes VALUES ('keep me')");
  }
  const bytes = await readFile(path);
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  expect(await readFile(path)).toEqual(bytes);
});

test('the file keeps owned bytes, duplicate properties, canonical topics and stable identifiers', async () => {
  const path = await location();
  const first = await open(path);
  const lease = first.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo(), false);
  const payload = Buffer.from([1, 2]);
  const correlationData = Buffer.from([3, 4]);
  lease.record(
    {
      topic: 'a/b',
      payload,
      payloadBytes: 2,
      retain: true,
      qos: 2,
      propertyBytes: 20,
      properties: {
        payloadFormatIndicator: undefined,
        messageExpiryInterval: undefined,
        contentType: undefined,
        responseTopic: undefined,
        correlationData,
        userProperties: [
          ['k', '1'],
          ['k', '2'],
        ],
      },
    },
    65535,
  );
  payload.fill(9);
  correlationData.fill(8);
  await lease.release();
  await first.shutdown();
  const second = await open(path);
  const next = second.binding.claim('client');
  if (next instanceof MqttError) throw next;
  expect(next.resume(connectionInfo({ sessionPresent: true }), false)).toMatchObject([
    [
      65535,
      {
        topic: 'a/b',
        payload: Uint8Array.of(1, 2),
        retain: true,
        qos: 2,
        properties: {
          correlationData: Uint8Array.of(3, 4),
          userProperties: [
            ['k', '1'],
            ['k', '2'],
          ],
        },
      },
      false,
    ],
  ]);
  next.setCleanStartPending(true);
  await next.release();
  await second.shutdown();
  expect((await open(path)).binding.requiresCleanStart()).toBe(true);
});

function writeUntil(path: string, cut: string): void {
  const loader = new URL('./experiments/session-file-loader.ts', import.meta.url);
  const writer = new URL('./experiments/session-file-writer.ts', import.meta.url);
  const child = spawnSync(process.execPath, ['--import', loader.href, fileURLToPath(writer), path], {
    env: { ...process.env, CUT: cut },
    encoding: 'utf8',
    timeout: 10000,
  });
  if (child.error) throw child.error;
  if (cut === 'full') {
    assert.equal(child.status, 0, child.stderr);
    assert.equal(child.stdout, 'disk full');
  } else {
    assert.equal(child.stderr, '');
    if (process.platform === 'win32') assert.notEqual(child.status, 0);
    else assert.equal(child.signal, 'SIGKILL');
  }
}

for (const edge of ['before', 'after']) {
  test.each([1, 2, 3, 4, 5, 6, 7])(
    'SIGKILL ' + edge + ' commit %i recovers the committed exchanges before the next wire action',
    async (batch) => {
      const path = await location();
      writeUntil(path, edge + '-' + String(batch));
      const committed = edge === 'before' ? batch - 1 : batch;
      const store = await open(path);
      expect(store.firstConnectPending).toBe(committed === 1 ? 'client' : undefined);
      expect(store.binding.holdsSession()).toBe(committed >= 2);
      const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }), answer: acknowledge });
      let deliveries = 0;
      const connecting = createTransportClient(peer.transport, {
        clientId: 'client',
        cleanStart: false,
        sessionExpiryInterval: 60,
        sessionState: store.binding.state,
        onMessage() {
          deliveries++;
        },
      }).connect();
      if (committed < 2) {
        await assert.rejects(connecting, { code: 'ERR_MQTT_SESSION_MISSING' });
        return;
      }
      const session = await connecting;
      const expected =
        committed === 3 ? ['publish plant/7 qos 2 id 7 dup', 'pubrel 7'] : committed >= 4 && committed < 7 ? ['pubrel 7'] : [];
      await expect.poll(() => peer.sent(0)).toEqual(expected);
      peer.connections[0]?.deliver({ cmd: 'publish', topic: 'in', qos: 2, messageId: 42, dup: true, payload: 'x' });
      await expect.poll(() => peer.sent(0)).toEqual([...expected, 'pubrec 42']);
      expect(deliveries).toBe(committed === 5 ? 0 : 1);
      await session.disconnect();
    },
  );
}

test('recovery ignores the incomplete final WAL frame but keeps the preceding transaction', async () => {
  const path = await location();
  writeUntil(path, 'after-4');
  const wal = path + '-wal';
  const { size } = await stat(wal);
  await truncate(wal, size - 1);
  expect((await open(path)).binding.state.inFlight).toEqual([{ topic: 'plant/7', messageId: 7, qos: 2, acknowledged: false }]);
});

test('SQLITE_FULL leaves the previous commit readable', async () => {
  const path = await location();
  writeUntil(path, 'full');
  const { binding } = await open(path);
  expect(binding.state.clientId).toBe('client');
  expect(binding.state.inFlight).toEqual([]);
});

test('a caller that times out can read back the later commit, with no second writer', async () => {
  const path = await location();
  const child = fork(new URL('./experiments/session-file-writer.ts', import.meta.url), [path], {
    execArgv: ['--import', new URL('./experiments/session-file-loader.ts', import.meta.url).href],
    env: { ...process.env, CUT: 'timeout' },
    timeout: 10000,
  });
  const exit = once(child, 'exit');
  try {
    await expect(Promise.race([once(child, 'message').then(([message]: readonly unknown[]) => message), exit])).resolves.toBe(
      'timed out',
    );
    await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_IN_USE' });
    child.send('commit');
    await expect(exit).resolves.toEqual([0, null]);
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await exit;
  }
  expect((await open(path)).binding.state.clientId).toBe('client');
});

test('a lost first CONNACK leaves the attempted Client Identifier without assuming a session or resetting it', async () => {
  const path = await location();
  const first = await open(path);
  expect(first.firstConnectPending).toBeUndefined();
  await first.beginFirstConnect('client');
  await first.shutdown();
  const second = await open(path);
  expect(second.created).toBe(false);
  expect(second.firstConnectPending).toBe('client');
  expect(second.binding.holdsSession()).toBe(false);
  expect(second.binding.requiresCleanStart()).toBe(false);
  expect(second.binding.claim('other')).toBeInstanceOf(MqttError);
  const lost = second.binding.claim('client');
  if (lost instanceof MqttError) throw lost;
  expect(lost.resume(connectionInfo({ sessionPresent: true }), false)).toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING' });
  await lost.release();
  await second.shutdown();
  const third = await open(path);
  expect(third.firstConnectPending).toBe('client');
  const fresh = third.binding.claim('client');
  if (fresh instanceof MqttError) throw fresh;
  fresh.resume(connectionInfo(), false);
  await fresh.release();
  await third.shutdown();
  const recovered = await open(path);
  expect(recovered.firstConnectPending).toBeUndefined();
  expect(recovered.binding.state.clientId).toBe('client');
});

test('Session Present false retires stored exchanges on disk before a new session can use their identifiers', async () => {
  const path = await location();
  writeUntil(path, 'after-5');
  const store = await open(path);
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: false }) });
  const session = await createTransportClient(peer.transport, {
    clientId: 'client',
    cleanStart: false,
    sessionExpiryInterval: 60,
    sessionState: store.binding.state,
  }).connect();
  expect(peer.sent(0)).toEqual([]);
  await session.disconnect();
  await store.shutdown();
  const next = await open(path);
  expect(next.binding.state.inFlight).toEqual([]);
  const lease = next.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  expect(lease.inbound.phase(42)).toBeUndefined();
});

test('a publication survives process death after the worker acknowledges its commit and two changes of owner', async () => {
  const path = await location();
  writeUntil(path, 'ack');
  const first = await open(path);
  const old = first.binding.claim('client');
  if (old instanceof MqttError) throw old;
  old.resume(connectionInfo({ sessionPresent: true }), false);
  await first.shutdown();
  const next = await open(path);
  old.forget(7);
  await expect(old.commit?.()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  expect(next.binding.state.inFlight).toEqual([{ topic: 'plant/7', messageId: 7, qos: 2, acknowledged: false }]);
});

test('open rejects a damaged publication even if the SQLite pages are readable', async () => {
  const path = await location();
  writeUntil(path, 'ack');
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE outgoing SET checksum = checksum + 1');
  }
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
});

test.each(['new', 'existing'])('two simultaneous opens of a %s file leave one owner and one busy error', async (kind) => {
  const path = await location();
  if (kind === 'existing') await (await open(path)).shutdown();
  const results = await Promise.allSettled([open(path), open(path)]);
  const owners: SessionFileStore[] = [];
  const failures: unknown[] = [];
  for (const result of results) {
    if (result.status === 'rejected') failures.push(result.reason);
    else owners.push(result.value);
  }
  expect(failures).toMatchObject([{ code: 'ERR_MQTT_SESSION_IN_USE' }]);
  const [owner] = owners;
  if (!owner) throw new Error('Missing owner');
  await owner.beginFirstConnect('client');
  await owner.shutdown();
  expect((await open(path)).firstConnectPending).toBe('client');
});

test('a missing database with a surviving WAL cannot become a new session with the old publications', async () => {
  const path = await location();
  writeUntil(path, 'after-3');
  await rm(path);
  const bytes = await readFile(path + '-wal');
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  await expect(stat(path)).rejects.toMatchObject({ code: 'ENOENT' });
  expect(await readFile(path + '-wal')).toEqual(bytes);
});

test('recovery replays the WAL beside its database even when a crash also left shared memory', async () => {
  const path = await location();
  writeUntil(path, 'after-3');
  writeUntil(path, 'shared');
  expect((await stat(path + '-wal')).size).toBeGreaterThan(0);
  expect((await stat(path + '-shm')).size).toBeGreaterThan(0);
  const { binding } = await open(path);
  expect(binding.requiresCleanStart()).toBe(true);
  expect(binding.state.inFlight).toEqual([{ topic: 'plant/7', messageId: 7, qos: 2, acknowledged: false }]);
});

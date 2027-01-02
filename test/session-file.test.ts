import assert from 'node:assert/strict';
import { once } from 'node:events';
import { fork, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { openSessionFile, type SessionFile } from '../src/sessionFileEntry.js';
import { enhancedAuthentication } from '../src/auth.js';
import { parallel } from '../src/delivery.js';
import { bindSessionState, createSessionState, registerSessionBinding } from '../src/sessionState.js';
import { encodePacket } from '../src/codec.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import { capturePublication } from '../src/publication.js';
import type { ClientDiagnostic } from '../src/diagnostics.js';
import type { ByteClientOptions } from '../src/transportCore.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { createTransportClient } from '../src/portableClient.js';
import { createTcpClient } from '../src/tcpClient.js';
import { acknowledge, exchangeBroker } from './experiments/exchange-broker.js';
import { mkdtemp, readFile, rm, writeFile, stat, symlink, truncate } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, expect, test, vi } from 'vitest';
import { MqttError } from '../src/mqttError.js';
import { openOutbox } from '../src/outbox.js';
import { openSessionStore, type SessionFileStore } from '../src/sessionFile.js';
import { filterIdentifier } from '../src/storedRoutes.js';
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
  lease.resume(connectionInfo());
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
    if (kind === 'newer') db.exec('PRAGMA user_version=3');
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
  lease.resume(connectionInfo());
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
  expect(next.resume(connectionInfo({ sessionPresent: true }))).toMatchObject([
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

function writerEnvironment(cut: string) {
  const loader = new URL('./experiments/session-file-loader.ts', import.meta.url);
  // Preload the fault hook in both the process and its worker, independent of the process's own command line.
  return { ...process.env, CUT: cut, NODE_OPTIONS: (process.env['NODE_OPTIONS'] ?? '') + ' --import=' + loader.href };
}

function writeUntil(path: string, cut: string): void {
  const writer = new URL('./experiments/session-file-writer.ts', import.meta.url);
  const child = spawnSync(process.execPath, [fileURLToPath(writer), path], {
    env: writerEnvironment(cut),
    encoding: 'utf8',
    timeout: 10000,
  });
  if (child.error) throw child.error;
  if (cut === 'full' || cut === 'publish-full') {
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
      {
        using db = new DatabaseSync(path, { readOnly: true });
        expect(db.prepare('SELECT id FROM delivered').all()).toEqual(committed < 5 ? [] : [{ id: committed === 5 ? 42 : 43 }]);
        expect(db.prepare('SELECT id, packet IS NULL AS acknowledged FROM outgoing').all()).toEqual(
          committed >= 3 && committed < 7 ? [{ id: 7, acknowledged: Number(committed >= 4) }] : [],
        );
      }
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
    execArgv: [],
    env: writerEnvironment('timeout'),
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
  const attempt = first.binding.claim('client', true);
  if (attempt instanceof MqttError) throw attempt;
  attempt.setCleanStartPending(true);
  await attempt.release();
  await first.shutdown();
  const second = await open(path);
  expect(second.created).toBe(false);
  expect(second.firstConnectPending).toBe('client');
  expect(second.binding.holdsSession()).toBe(false);
  expect(second.binding.requiresCleanStart()).toBe(false);
  expect(second.binding.claim('other')).toBeInstanceOf(MqttError);
  const lost = second.binding.claim('client');
  if (lost instanceof MqttError) throw lost;
  expect(lost.resume(connectionInfo({ sessionPresent: true }))).toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING' });
  await lost.release();
  await second.shutdown();
  const third = await open(path);
  expect(third.firstConnectPending).toBe('client');
  const fresh = third.binding.claim('client');
  if (fresh instanceof MqttError) throw fresh;
  fresh.resume(connectionInfo());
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
  old.resume(connectionInfo({ sessionPresent: true }));
  await first.shutdown();
  const next = await open(path);
  old.forget(7);
  await expect(old.commit?.()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  expect(next.binding.state.inFlight).toEqual([{ topic: 'plant/7', messageId: 7, qos: 2, acknowledged: false }]);
});

test.each(['checksum = checksum + 1', "tag = 'other'"])('open rejects a publication damaged by %s', async (damage) => {
  const path = await location();
  writeUntil(path, 'ack');
  {
    using db = new DatabaseSync(path);
    db.exec('UPDATE outgoing SET ' + damage);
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

test('opening a dangling link never creates its missing target', async () => {
  const path = await location();
  const target = path + '.missing';
  await symlink(target, path, 'file');
  await expect(open(path)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  await expect(stat(target)).rejects.toMatchObject({ code: 'ENOENT' });
});

test('a session file path keeps spaces, percent signs and number signs', async () => {
  const path = (await location()) + ' #100%';
  const first = await open(path);
  await first.beginFirstConnect('client');
  await first.shutdown();
  expect((await open(path)).firstConnectPending).toBe('client');
});

test('a step for the wrong phase cannot remove or reorder a stored exchange', async () => {
  const path = await location();
  const first = await open(path);
  const lease = first.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo());
  for (const id of [1, 2, 3, 4, 5]) {
    lease.record(
      { topic: 't', payload: Uint8Array.of(id), payloadBytes: 1, propertyBytes: 1, properties: undefined, retain: false, qos: 2 },
      id,
    );
    if (id !== 5) lease.received(id, 0, false);
  }
  lease.received(1, 0, false);
  lease.forget(2);
  lease.settle(3, 0, false);
  lease.received(4, 128, false);
  lease.completed(5, 0, false);
  await lease.release();
  await first.shutdown();
  expect((await open(path)).binding.state.inFlight).toEqual(first.binding.state.inFlight);
});

test.each(['plain', 'granted', 'denied'])('a worker started from --input-type=module keeps %s file access', async (mode) => {
  const path = await location();
  const loader = new URL('./experiments/session-file-loader.ts', import.meta.url);
  const source = new URL('../src/sessionFile.ts', import.meta.url);
  const flags = mode === 'plain' ? [] : ['--permission', '--allow-worker', '--allow-fs-read=*'];
  if (mode === 'granted') flags.push('--allow-fs-write', join(path, '..'));
  const child = spawnSync(
    process.execPath,
    [
      ...flags,
      '--import',
      loader.href,
      '--input-type=module',
      '-e',
      `import { openSessionStore } from ${JSON.stringify(source.href)};
     const store = await openSessionStore(process.argv[1]);
     await store.beginFirstConnect("client");
     await store.shutdown();`,
      path,
    ],
    { encoding: 'utf8', timeout: 10000 },
  );
  if (child.error) throw child.error;
  expect(child.status).toBe(mode === 'denied' ? 1 : 0);
  if (mode === 'denied') {
    assert.match(child.stderr, /ERR_ACCESS_DENIED|Access to this API has been restricted/);
    await assert.rejects(stat(path), { code: 'ENOENT' });
    return;
  }
  expect((await open(path)).firstConnectPending).toBe('client');
});

test('the first open retries when a competing reader releases its lock', async () => {
  const path = await location();
  writeUntil(path, 'busy');
  expect((await open(path)).firstConnectPending).toBe('client');
});

test('a restart preserves PUBLISH and PUBREL order across Packet Identifier wraparound', async () => {
  const path = await location();
  const first = await open(path);
  const lease = first.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo());
  for (const id of [65534, 65535, 1, 2, 3, 4])
    lease.record(
      { topic: 't', payload: Uint8Array.of(id), payloadBytes: 1, propertyBytes: 1, properties: undefined, retain: false, qos: 2 },
      id,
    );
  for (const id of [3, 65535, 2]) lease.received(id, 0, false);
  lease.received(4, 0x80, false);
  lease.granted(2);
  lease.inbound.delivered(42, lease.inbound.begin(42));
  await lease.release();
  await first.shutdown();
  const reopened = await open(path);
  const stored = reopened.binding.state.inFlight;
  expect(stored.map(({ messageId }) => messageId)).toEqual([3, 65535, 2, 65534, 1]);
  await reopened.beginFirstConnect('client');
  const next = reopened.binding.claim('client');
  if (next instanceof MqttError) throw next;
  expect(next.resume(connectionInfo({ sessionPresent: true }))).toHaveLength(5);
  next.granted(2);
  await next.release();
  await reopened.shutdown();
  const { binding } = await open(path);
  expect(binding.state.inFlight).toEqual(stored);
  expect(binding.deliveryQos()).toBe(2);
  const last = binding.claim('client');
  if (last instanceof MqttError) throw last;
  expect(last.inbound.phase(42)).toBe('delivered');
  await last.release();
});

test('shutdown waits for a requested commit before the worker starts the batch', async () => {
  const path = await location();
  const store = await open(path);
  const commit = store.beginFirstConnect('client');
  await Promise.all([commit, store.shutdown()]);
  expect((await open(path)).firstConnectPending).toBe('client');
});

test('an unanswered Clean Start survives a refusal and a restart until the broker starts a fresh session', async () => {
  const path = await location();
  const first = await open(path);
  const lost = first.binding.claim('client');
  if (lost instanceof MqttError) throw lost;
  lost.resume(connectionInfo());
  lost.setCleanStartPending(true);
  await lost.release();
  await first.shutdown();

  const second = await open(path);
  const refused = second.binding.claim('client', true);
  if (refused instanceof MqttError) throw refused;
  refused.setCleanStartPending(true);
  refused.setCleanStartPending(false);
  await refused.release();
  await second.shutdown();

  const third = await open(path);
  expect(third.binding.requiresCleanStart()).toBe(true);
  const fresh = third.binding.claim('client', true);
  if (fresh instanceof MqttError) throw fresh;
  fresh.setCleanStartPending(true);
  expect(fresh.resume(connectionInfo())).toEqual([]);
  await fresh.release();
  await third.shutdown();
  expect((await open(path)).binding.requiresCleanStart()).toBe(false);
});
type FileOptions = Readonly<Pick<ByteClientOptions, 'clientId' | 'sessionState' | 'sessionExpiryInterval' | 'cleanStart'>>;

const settings = { clientId: 'client', sessionExpiryInterval: 60 };

test('a session file has one owner until close and rejects close during a connection', async () => {
  const path = await location();
  const file = await openSessionFile(path);
  try {
    expect(file.created).toBe(true);
    expect(file.firstConnectPending).toBeUndefined();
    await expect(openSessionFile(path)).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_SESSION_IN_USE',
      fatal: true,
    });
    await expect(openSessionFile(path)).rejects.toThrow(path);
    const peer = exchangeBroker();
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    try {
      expect(peer.connection(0).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
      expect(session.sessionState).toBe(file);
      expect(file.clientId).toBe('client');
      await expect(file.close()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      await session.ping();
    } finally {
      await session.disconnect();
    }
    const closed = file.close();
    expect(file.close()).toBe(closed);
    expect(file[Symbol.asyncDispose]()).toBe(closed);
    await closed;
    await expect(createTransportClient(peer.transport, { ...settings, sessionState: file }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
    });
  } finally {
    await file.close();
  }
  await using reopened = await openSessionFile(path);
  expect(reopened.created).toBe(false);
  expect(reopened.clientId).toBe('client');
});

test('a file error identifies its path, reason and cause', async () => {
  const path = await location();
  await writeFile(path, 'not a database');
  await expect(openSessionFile(path)).rejects.toMatchObject({
    name: 'MqttError',
    code: 'ERR_MQTT_SESSION_STORE',
    fatal: true,
  });
  await expect(openSessionFile(path)).rejects.toThrow(path);
  await expect(openSessionFile(path)).rejects.toThrow(/not a database/i);
  await expect(openSessionFile('')).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
});

test('a QoS 0 subscription leaves the file unchanged', async () => {
  const store = await open(await location());
  const session = await createTransportClient(exchangeBroker().transport, {
    ...settings,
    sessionState: store.binding.state,
  }).connect();
  const batches = store.batches();
  await session.subscribe('plant/#');
  await session.disconnect();
  expect(store.batches()).toBe(batches);
});

test('a process killed at SUBSCRIBE leaves a request that needs a handler even before SUBACK', async () => {
  const path = await location();
  writeUntil(path, 'subscribe');
  await using file = await openSessionFile(path);
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }) });
  const options = { ...settings, sessionState: file };
  await expect(createTransportClient(peer.transport, options).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(peer.connections).toHaveLength(0);
  const session = await createTransportClient(peer.transport, {
    ...options,
    onMessage() {},
  }).connect();
  await session.disconnect();
});

test('a first CONNECT and an unanswered Clean Start are durable at the first write', async () => {
  const path = await location();
  writeUntil(path, 'connect');
  {
    await using file = await openSessionFile(path);
    expect(file.firstConnectPending).toBe('client');
    expect(file.clientId).toBeUndefined();
    const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }) });
    await expect(createTransportClient(peer.transport, { ...settings, sessionState: file }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_SESSION_MISSING',
    });
  }
  {
    await using file = await openSessionFile(path);
    expect(file.firstConnectPending).toBe('client');
    const session = await createTransportClient(exchangeBroker().transport, { ...settings, sessionState: file }).connect();
    await session.disconnect();
  }
  writeUntil(path, 'reset');
  await using file = await openSessionFile(path);
  expect(file.firstConnectPending).toBeUndefined();
  const peer = exchangeBroker();
  await expect(createTransportClient(peer.transport, { ...settings, sessionState: file }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(peer.connections).toHaveLength(0);
});

test.each([true, false])('a reconnecting client reuses the file after the first Clean Start %s', async (cleanStart) => {
  await using file = await openSessionFile(await location());
  const peer = exchangeBroker({ connack: (n) => ({ sessionPresent: n > 1 }) });
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: file, ...(cleanStart ? { cleanStart: true } : {}) },
    { resume: true, initialDelayMs: 1 },
  );
  try {
    const first = await client.session();
    expect(first.sessionState).toBe(file);
    expect(peer.connection(0).packets[0]).toMatchObject({ cmd: 'connect', cleanStart });
    peer.connection(0).end();
    await expect(file.close()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
    const next = await client.session();
    expect(next.sessionState).toBe(file);
    expect(peer.connection(1).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  } finally {
    await client.disconnect();
  }
});

test('a store failure stops a reconnecting client before the first CONNECT', async () => {
  const path = await location();
  const store = await open(path);
  const peer = exchangeBroker({
    opening() {
      store.fail(new Error('disk unavailable'));
    },
  });
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: store.binding.state },
    { resume: true, initialDelayMs: 1 },
  );
  try {
    await expect(client.session()).rejects.toMatchObject({
      code: 'ERR_MQTT_SESSION_STORE',
      fatal: true,
    });
    expect(peer.connection(0).packets).toEqual([]);
    expect(client.retryNow()).toBe(false);
  } finally {
    await client.disconnect();
  }
});

test('a failed file commit ends the connection and stops reconnecting', async () => {
  const path = await location();
  writeUntil(path, 'publish-full');
  await using file = await openSessionFile(path);
  expect(file.clientId).toBe('client');
  expect(file.inFlight).toEqual([]);
});

test('a provider failure before CONNECT preserves the restored publication until a verified retry', async () => {
  const path = await location();
  writeUntil(path, 'ack');
  await using file = await openSessionFile(path);
  const stored = file.inFlight;
  expect(stored).toMatchObject([{ topic: 'plant/7', messageId: 7, qos: 2, acknowledged: false }]);
  const method = 'example';
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true, authenticationMethod: method }), answer: acknowledge });
  let attempts = 0;
  const authentication = enhancedAuthentication({
    method,
    start() {
      if (++attempts === 1) throw new Error('Token service unavailable');
      return { challenge: () => ({}), verify: () => {} };
    },
  });
  const events: string[] = [];
  let afterFailure: typeof stored = [];
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, { ...options, authentication }),
    { ...settings, sessionState: file },
    {
      resume: true,
      maxAttempts: 2,
      initialDelayMs: 1,
      onReconnect(event) {
        events.push(event.kind);
        if ('dropped' in event) events.push('dropped');
        if (event.kind === 'retrying') afterFailure = file.inFlight;
        if (event.kind === 'connected') events.push(String(event.resent?.[0]?.messageId));
      },
    },
  );
  try {
    await client.session();
    expect(peer.connection(0).packets).toEqual([]);
    expect(afterFailure).toEqual(stored);
    await expect.poll(() => events).toEqual(['retrying', 'connected', '7', 'pubrec', 'pubcomp']);
    expect(file.inFlight).toEqual([]);
  } finally {
    await client.disconnect();
  }
  expect(events).not.toContain('dropped');
});

test.each([true, false])('the reconnecting client reports restored exchanges with Session Present %s', async (sessionPresent) => {
  const path = await location();
  writeUntil(path, 'ack');
  await using file = await openSessionFile(path);
  const peer = exchangeBroker({ connack: () => ({ sessionPresent }), answer: acknowledge });
  const kinds: string[] = [];
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: file },
    {
      resume: true,
      onReconnect(event) {
        kinds.push(event.kind);
        if (event.kind === 'connected') kinds.push(String((event.resent ?? event.dropped)?.[0]?.messageId));
      },
    },
  );
  try {
    await client.session();
    await expect.poll(() => kinds).toEqual(sessionPresent ? ['connected', '7', 'pubrec', 'pubcomp'] : ['connected', '7']);
    expect(file.inFlight).toEqual([]);
  } finally {
    await client.disconnect();
  }
});

test('a write budget refusal before CONNECT leaves the previous session resumable', async () => {
  const path = await location();
  {
    await using file = await openSessionFile(path);
    const session = await createTransportClient(exchangeBroker().transport, { ...settings, sessionState: file }).connect();
    await session.disconnect();
    const peer = exchangeBroker({ buffered: () => Number.MAX_SAFE_INTEGER });
    await expect(
      createTransportClient(peer.transport, { ...settings, sessionState: file, cleanStart: true }).connect(),
    ).rejects.toThrow(/write budget/);
    expect(peer.connection(0).packets).toHaveLength(0);
  }
  await using file = await openSessionFile(path);
  const resumed = await createTransportClient(exchangeBroker({ connack: () => ({ sessionPresent: true }) }).transport, {
    ...settings,
    sessionState: file,
  }).connect();
  expect(resumed.connection.sessionPresent).toBe(true);
  await resumed.disconnect();
});

test('after a restart the client renews its subscriptions and sends messages of unknown filters to onMessage', async () => {
  const path = await location();
  const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
  const calls: string[] = [];
  const record = (name: string) => () => {
    calls.push(name);
  };
  {
    await using file = await openSessionFile(path);
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    try {
      await session.subscribe('plant/#', { onMessage: record('old') });
      expect(peer.connection(0).packets[1]).toMatchObject({ subscriptionIdentifier: filterIdentifier('plant/#') });
    } finally {
      await session.disconnect();
    }
  }

  await using file = await openSessionFile(path);
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, { ...options, onMessage: record('fallback') }),
    { ...settings, sessionState: file },
    {
      resume: true,
      initialDelayMs: 1,
      subscriptions: [
        { topic: 'plant/+', onMessage: record('new') },
        { topic: 'alerts/#', onMessage: record('alerts') },
      ],
    },
  );
  try {
    expect((await client.session()).connection.sessionPresent).toBe(true);
    const remote = peer.connection(1);
    expect(remote.packets.slice(1)).toMatchObject([
      { cmd: 'subscribe', topics: ['plant/+'] },
      { cmd: 'subscribe', topics: ['alerts/#'] },
    ]);
    const publish = { cmd: 'publish', topic: 'plant/a', payload: new Uint8Array() } as const;
    remote.deliverBytes([...encodePacket({ ...publish, subscriptionIdentifiers: [filterIdentifier('plant/#')] })]);
    remote.deliverBytes([...encodePacket(publish)]);
    remote.deliverBytes([...encodePacket({ ...publish, subscriptionIdentifiers: [filterIdentifier('plant/+')] })]);
    expect(calls).toEqual(['fallback', 'fallback', 'new']);
    remote.end();
    await expect.poll(() => peer.connections.length).toBe(3);
    await client.session();
    expect(peer.connection(2).packets).toHaveLength(1);
  } finally {
    await client.disconnect();
  }
});

/**
 * One process subscribes with handlers and ends. The broker then sends a message for each subscription in one chunk with
 * the CONNACK of the next connection.
 */
async function subscribedFile(withholdSuback = (): boolean => false) {
  const path = await location();
  const filters = { wide: 'plant/#', narrow: 'plant/+' };
  const peer = exchangeBroker({
    connack: (attempt) => ({ sessionPresent: attempt > 1 }),
    withholdSuback,
    answer: ({ cmd }, connection) =>
      cmd === 'connect' && connection > 1
        ? ([filters.wide, filters.narrow] as const).map((filter, index) => ({
            cmd: 'publish',
            topic: 'plant/a',
            payload: filter,
            qos: index === 0 ? 1 : 2,
            messageId: index + 1,
            subscriptionIdentifiers: [filterIdentifier(filter)],
          }))
        : undefined,
  });
  await using file = await openSessionFile(path);
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
  await session.subscribe(filters.wide, { qos: 1, onMessage() {} });
  await session.subscribe(filters.narrow, { qos: 2, onMessage() {} });
  await session.disconnect();
  const calls: string[] = [];
  const record = (name: string) => (message: Readonly<{ payload: ReadonlyBytes }>) => {
    calls.push(`${name} ${String(Buffer.isBuffer(message.payload))} ${new TextDecoder().decode(message.payload)}`);
  };
  return { path, peer, calls, record, ...filters };
}

test('a restarted process hands the first messages to the handlers of the file', async () => {
  const { path, peer, calls, record, wide, narrow } = await subscribedFile();
  // The order differs from the order of the subscriptions.
  await using file = await openSessionFile(path, {
    handlers: [
      { topic: narrow, onMessage: record('narrow') },
      { topic: wide, onMessage: record('wide') },
    ],
  });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
  try {
    await expect.poll(() => peer.sent(1)).toEqual(['puback 1', 'pubrec 2']);
    expect(calls).toEqual(['wide true plant/#', 'narrow true plant/+']);
  } finally {
    await session.disconnect();
  }
});

test('a restarted reconnecting client hands the first messages to the handlers of its subscriptions', async () => {
  const { path, peer, calls, record, wide, narrow } = await subscribedFile();
  await using file = await openSessionFile(path);
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: file },
    {
      resume: true,
      subscriptions: [
        { topic: narrow, qos: 2, onMessage: record('narrow') },
        { topic: wide, qos: 1, onMessage: record('wide') },
      ],
    },
  );
  try {
    await client.session();
    await expect.poll(() => calls).toEqual(['wide true plant/#', 'narrow true plant/+']);
  } finally {
    await client.disconnect();
  }
});

const publication = { cmd: 'publish', topic: 'a/b', payload: '', qos: 1, messageId: 1 } as const;

test('a new subscription of a second client on the same file needs an accepted SUBSCRIBE', async () => {
  await using file = await openSessionFile(await location());
  const peer = exchangeBroker({
    connack: (attempt) => ({ sessionPresent: attempt > 1, subscriptionIdentifiersAvailable: false }),
    suback: (topic, requested) => (topic === 'a/+' ? 0x80 : requested),
  });
  const calls: string[] = [];
  const onMessage = () => {
    calls.push('wide');
  };
  const options = { ...settings, sessionState: file };
  const first = await createTransportClient(peer.transport, options).connect();
  await first.subscribe('a/#', { qos: 1, onMessage });
  await first.disconnect();
  const client = createReconnectingClient((given: FileOptions) => createTransportClient(peer.transport, given), options, {
    resume: true,
    subscriptions: [
      { topic: 'a/#', qos: 1, onMessage },
      {
        topic: 'a/+',
        qos: 1,
        onMessage() {
          calls.push('refused');
        },
      },
    ],
  });
  try {
    await client.session();
    peer.connection(1).deliver(publication);
    await expect.poll(() => peer.sent(1)).toEqual(['subscribe', 'subscribe', 'puback 1']);
    expect(calls).toEqual(['wide']);
  } finally {
    await client.disconnect();
  }
});

test.each(['open', 'restarted'])('a client whose CONNECT was refused leaves the handlers of an %s file', async (kind) => {
  const path = await location();
  const peer = exchangeBroker({
    connack: (attempt) => (attempt === 2 ? { reasonCode: 0x87 } : { sessionPresent: attempt > 1 }),
  });
  const calls: string[] = [];
  const record = (name: string) => () => {
    calls.push(name);
  };
  let file = await openSessionFile(path);
  try {
    const first = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    await first.subscribe('a/#', { qos: 1, onMessage: record('first') });
    await first.disconnect();
    if (kind === 'restarted') {
      await file.close();
      file = await openSessionFile(path);
    }
    const client = createReconnectingClient(
      (given: FileOptions) => createTransportClient(peer.transport, given),
      { ...settings, sessionState: file, cleanStart: true },
      { resume: true, maxAttempts: 1, subscriptions: [{ topic: 'a/#', qos: 1, onMessage: record('refused') }] },
    );
    await expect(client.session()).rejects.toMatchObject({ reasonCode: 0x87 });
    await client.disconnect();
    const options = { ...settings, sessionState: file, onMessage: record('options') };
    const resumed = await createTransportClient(peer.transport, options).connect();
    peer.connection(2).deliver({ ...publication, subscriptionIdentifiers: [filterIdentifier('a/#')] });
    await expect.poll(() => peer.sent(2)).toEqual(['puback 1']);
    expect(calls).toEqual([kind === 'open' ? 'first' : 'options']);
    await resumed.disconnect();
  } finally {
    await file.close();
  }
});

test('a handler of the file gets messages without an identifier, also after a subscription without a handler', async () => {
  const path = await location();
  const peer = exchangeBroker({
    connack: (attempt) => ({ sessionPresent: attempt > 1, subscriptionIdentifiersAvailable: attempt > 1 }),
  });
  {
    await using file = await openSessionFile(path);
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    await session.subscribe('a/#', { qos: 1, onMessage() {} });
    await session.disconnect();
  }
  const calls: string[] = [];
  await using file = await openSessionFile(path, {
    handlers: [
      {
        topic: 'a/#',
        onMessage() {
          calls.push('restored');
        },
      },
    ],
  });
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
  try {
    peer.connection(1).deliver(publication);
    await session.subscribe('unrelated');
    peer.connection(1).deliver({ ...publication, messageId: 2 });
    await expect
      .poll(() => peer.connection(1).packets.filter(({ cmd }) => cmd === 'puback'))
      .toMatchObject([
        { cmd: 'puback', messageId: 1, reasonCode: 0 },
        { cmd: 'puback', messageId: 2, reasonCode: 0 },
      ]);
    expect(calls).toEqual(['restored', 'restored']);
  } finally {
    await session.disconnect();
  }
});

test('a waiting parallel delivery keeps the handler admitted at the native SUBSCRIBE write', async () => {
  await using file = await openSessionFile(await location());
  const hold = Promise.withResolvers<void>();
  let first = true;
  const peer = exchangeBroker({
    immediate: true,
    withholdSuback: () => true,
    answer({ cmd, messageId = 0 }) {
      if (cmd !== 'subscribe') return undefined;
      const remote = peer.connection(0);
      if (first) {
        first = false;
        for (const id of [1, 2, 3])
          remote.deliver({ ...publication, messageId: id, subscriptionIdentifiers: [filterIdentifier('a/#')] });
      }
      remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId, granted: [1] })]);
      return undefined;
    },
  });
  const calls: string[] = [];
  const session = await createTransportClient(peer.transport, { ...settings, delivery: parallel(2), sessionState: file }).connect();
  try {
    await Promise.all(
      ['first', 'second'].map(async (name) =>
        session.subscribe('a/#', {
          qos: 1,
          async onMessage() {
            calls.push(name);
            await hold.promise;
          },
        }),
      ),
    );
    expect(calls).toEqual(['first', 'first']);
    peer.connection(0).deliver({ ...publication, messageId: 4, subscriptionIdentifiers: [filterIdentifier('a/#')] });
    hold.resolve();
    await expect.poll(() => peer.sent(0).slice(-4)).toEqual(['puback 1', 'puback 2', 'puback 3', 'puback 4']);
    expect(calls).toEqual(['first', 'first', 'first', 'second']);
  } finally {
    hold.resolve();
    await session.disconnect();
  }
});

test('a message that arrives before the SUBACK never reaches the handler of a SUBSCRIBE that waits for the file', async () => {
  await using file = await openSessionFile(await location());
  const granted = [1, 0x80];
  const peer = exchangeBroker({
    immediate: true,
    withholdSuback: () => true,
    answer({ cmd, messageId = 0 }) {
      if (cmd !== 'subscribe') return undefined;
      const [reason = 0] = granted.splice(0, 1);
      const remote = peer.connection(0);
      if (reason === 1) remote.deliver({ ...publication, subscriptionIdentifiers: [filterIdentifier('a/#')] });
      remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId, granted: [reason] })]);
      return undefined;
    },
  });
  const calls: string[] = [];
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
  try {
    const subscribing = ['first', 'second'].map(async (name) =>
      session.subscribe('a/#', {
        qos: 1,
        onMessage() {
          calls.push(name);
        },
      }),
    );
    await expect(Promise.allSettled(subscribing)).resolves.toMatchObject([
      { status: 'fulfilled' },
      { status: 'rejected', reason: { code: 'ERR_MQTT_REFUSED' } },
    ]);
    await expect.poll(() => calls).toEqual(['first']);
  } finally {
    await session.disconnect();
  }
});

test.each(['with its own handler', 'without a handler'])(
  'a SUBSCRIBE %s that never left asks nothing of the next client',
  async (kind) => {
    await using file = await openSessionFile(await location());
    const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
    const options = { ...settings, sessionState: file };
    const session = await createTransportClient(peer.transport, { ...options, onMessage() {} }).connect();
    const subscribing = session.subscribe('a/#', { qos: 2, ...(kind === 'without a handler' ? {} : { onMessage() {} }) });
    const lost = subscribing.catch((reason: unknown) => reason);
    await session.disconnect({ drain: false });
    await expect(lost).resolves.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
    expect(peer.sent(0)).toEqual(['disconnect']);
    const next = await createTransportClient(peer.transport, options).connect();
    await next.disconnect();
  },
);

test.each(['disconnect', 'connection loss', 'write budget'])(
  'a restarted process does not expect a SUBSCRIBE that a %s kept from its write',
  async (cause) => {
    const path = await location();
    let buffered = 0;
    const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }), buffered: () => buffered });
    const options = { ...settings, maxBufferedBytes: 96 };
    const first = await openSessionFile(path);
    const session = await createTransportClient(peer.transport, { ...options, sessionState: first, onMessage() {} }).connect();
    if (cause === 'write budget') buffered = 96;
    const lost = Promise.allSettled(['a/#', 'b/#'].map(async (topic) => session.subscribe(topic, { qos: 2 })));
    if (cause === 'connection loss') peer.connection(0).end();
    if (cause === 'disconnect') await session.disconnect({ drain: false });
    await expect(lost).resolves.toMatchObject([{ status: 'rejected' }, { status: 'rejected' }]);
    expect(peer.sent(0)).not.toContain('subscribe');
    buffered = 0;
    await first.close();
    await using second = await openSessionFile(path);
    // This client has no handler, so it cannot connect while the file expects messages at QoS 2.
    await (await createTransportClient(peer.transport, { ...options, sessionState: second }).connect()).disconnect();
  },
);

test('a new handler whose SUBACK never arrives does not replace the handler of the file', async () => {
  let silent = false;
  const { path, peer, calls, record, wide, narrow } = await subscribedFile(() => silent);
  await using file = await openSessionFile(path, {
    handlers: [
      { topic: wide, onMessage: record('wide') },
      { topic: narrow, onMessage: record('narrow') },
    ],
  });
  const options = { ...settings, sessionState: file };
  const session = await createTransportClient(peer.transport, options).connect();
  await expect.poll(() => calls).toHaveLength(2);
  silent = true;
  const lost = session.subscribe(wide, { qos: 1, onMessage: record('replacement') }).catch((reason: unknown) => reason);
  await expect.poll(() => peer.sent(1)).toContain('subscribe');
  peer.connection(1).end();
  await expect(lost).resolves.toBeInstanceOf(MqttError);
  const resumed = await createTransportClient(peer.transport, options).connect();
  try {
    await expect.poll(() => calls).toHaveLength(4);
    expect(calls.join()).not.toContain('replacement');
  } finally {
    await resumed.disconnect();
  }
});

test('the handlers of the file are the whole list, and a new filter of the client needs an accepted SUBSCRIBE', async () => {
  const path = await location();
  const peer = exchangeBroker({
    connack: (attempt) => ({ sessionPresent: attempt > 1, subscriptionIdentifiersAvailable: false }),
    suback: (topic, requested) => (topic === 'a/+' ? 0x80 : requested),
  });
  const calls: string[] = [];
  const wide = (): void => {
    calls.push('wide');
  };
  {
    await using file = await openSessionFile(path);
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    await session.subscribe('a/#', { qos: 1, onMessage: wide });
    await session.disconnect();
  }
  await using file = await openSessionFile(path, { handlers: [{ topic: 'a/#', onMessage: wide }] });
  const narrow = (): void => {
    calls.push('narrow');
  };
  const client = createReconnectingClient(
    (given: FileOptions) => createTransportClient(peer.transport, given),
    { ...settings, sessionState: file },
    {
      resume: true,
      subscriptions: [
        { topic: 'a/#', qos: 1, onMessage: wide },
        { topic: 'a/+', qos: 1, onMessage: narrow },
      ],
    },
  );
  try {
    await client.session();
    peer.connection(1).deliver(publication);
    await expect.poll(() => peer.sent(1)).toEqual(['subscribe', 'subscribe', 'puback 1']);
    expect(calls).toEqual(['wide']);
  } finally {
    await client.disconnect();
  }
});

test('the file and the reconnecting client cannot name different handlers for one filter', async () => {
  const onMessage = (): void => {};
  await using file = await openSessionFile(await location(), { handlers: [{ topic: 'a/#', onMessage }] });
  const peer = exchangeBroker();
  const create = (handler: () => void) =>
    createReconnectingClient(
      (given: FileOptions) => createTransportClient(peer.transport, given),
      { ...settings, sessionState: file },
      { resume: true, subscriptions: [{ topic: 'a/#', onMessage: handler }] },
    );
  expect(() => create(() => {})).toThrow('MQTT session file got two different handlers for the subscription a/#');
  expect(peer.connections).toEqual([]);
  const twice = () =>
    createReconnectingClient(
      (given: FileOptions) => createTransportClient(peer.transport, given),
      { ...settings, sessionState: file },
      {
        resume: true,
        subscriptions: [
          { topic: 'b', onMessage },
          { topic: 'b', onMessage() {} },
        ],
      },
    );
  expect(twice).toThrow('MQTT session file got two different handlers for the subscription b');
  // The refused clients did not take the file.
  const client = create(onMessage);
  await client.session();
  await client.disconnect();
});

test('a restarted process without any handler rejects before the transport opens', async () => {
  const { path, peer } = await subscribedFile();
  await using file = await openSessionFile(path);
  await expect(createTransportClient(peer.transport, { ...settings, sessionState: file }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message:
      'MQTT session can hold a QoS 2 subscription, which needs a handler. Set onMessage, or name the subscriptions in the handlers of openSessionFile()',
  });
  expect(peer.connections).toHaveLength(1);
});

test('a file without a session ignores its handlers', async () => {
  const calls: string[] = [];
  await using file = await openSessionFile(await location(), {
    handlers: [
      {
        topic: 'a',
        onMessage() {
          calls.push('a');
        },
      },
    ],
  });
  const peer = exchangeBroker();
  const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
  try {
    peer.connection(0).deliver({ cmd: 'publish', topic: 'a', payload: '', qos: 1, messageId: 1 });
    await expect.poll(() => peer.connection(0).packets.at(-1)).toMatchObject({ cmd: 'puback', reasonCode: 0x83 });
    expect(calls).toEqual([]);
  } finally {
    await session.disconnect();
  }
});

const noHandler = (): void => {};
test.each([
  ['a value that is not a list', { topic: 'a', onMessage: noHandler }, 'MQTT session file handlers must be an array'],
  ['no object', [null], 'An MQTT session file handler must be an object'],
  ['an invalid filter', [{ topic: 'a/#/b', onMessage: noHandler }], 'Invalid topic filter in the MQTT session file handlers'],
  ['no function', [{ topic: 'a', onMessage: 'run' }], 'MQTT onMessage must be a function'],
  [
    'one filter twice',
    [
      { topic: 'a', onMessage: noHandler },
      { topic: 'a', onMessage: noHandler },
    ],
    'The MQTT session file handlers name a topic filter twice',
  ],
])('openSessionFile() rejects handlers with %s and creates no file', async (_name, handlers: unknown, message) => {
  const path = await location();
  const opening: unknown = Reflect.apply(openSessionFile, undefined, [path, { handlers }]);
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message });
  await expect(stat(path)).rejects.toMatchObject({ code: 'ENOENT' });
});

test.each(['memory', 'file'])('a refused Clean Start keeps subscription handlers in %s', async (kind) => {
  await using file = kind === 'file' ? await openSessionFile(await location()) : undefined;
  const options = { ...settings, cleanStart: false, sessionState: file ?? createSessionState() };
  const peer = exchangeBroker({
    connack: (attempt) => (attempt === 2 ? { reasonCode: 0x88 } : { sessionPresent: attempt === 3 }),
  });
  const calls: string[] = [];
  const first = await createTransportClient(peer.transport, options).connect();
  try {
    await first.subscribe('plant/#', {
      onMessage() {
        calls.push('filter');
      },
    });
  } finally {
    await first.disconnect();
  }
  await expect(createTransportClient(peer.transport, { ...options, cleanStart: true }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_REFUSED',
    reasonCode: 0x88,
  });
  const resumed = await createTransportClient(peer.transport, {
    ...options,
    onMessage() {
      calls.push('fallback');
    },
  }).connect();
  try {
    peer.connection(2).deliverBytes([
      ...encodePacket({
        cmd: 'publish',
        topic: 'plant/a',
        payload: new Uint8Array(),
        subscriptionIdentifiers: [file === undefined ? 1 : filterIdentifier('plant/#')],
      }),
    ]);
    expect(calls).toEqual(['filter']);
  } finally {
    await resumed.disconnect();
  }
});

test('a reconnecting client cannot take a file from an open connection', async () => {
  await using file = await openSessionFile(await location());
  const peer = exchangeBroker();
  const options = { ...settings, sessionState: file };
  const session = await createTransportClient(peer.transport, options).connect();
  try {
    expect(() =>
      createReconnectingClient((attempt: FileOptions) => createTransportClient(peer.transport, attempt), options, { resume: true }),
    ).toThrow(/already has a client/);
    await session.ping();
  } finally {
    await session.disconnect();
  }
});

test('no other client can use the file between two attempts of a reconnecting client', async () => {
  const { path, peer, record, wide, narrow, calls } = await subscribedFile();
  await using file = await openSessionFile(path);
  const options = { ...settings, sessionState: file };
  const waiting = Promise.withResolvers<void>();
  const client = createReconnectingClient(
    (): ReturnType<typeof createTransportClient> => {
      throw new MqttError('ERR_MQTT_TRANSPORT', 'offline');
    },
    options,
    {
      resume: true,
      initialDelayMs: 30_000,
      subscriptions: [
        { topic: wide, qos: 1, onMessage: record('wide') },
        { topic: narrow, qos: 2, onMessage: record('narrow') },
      ],
      onReconnect() {
        waiting.resolve();
      },
    },
  );
  const other = async () => createTransportClient(peer.transport, options).connect();
  await waiting.promise;
  try {
    await expect(other()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: /reconnecting client/ });
  } finally {
    await client.disconnect();
  }
  // The handlers left with the client that named them.
  await expect(other()).rejects.toThrow(/needs a handler/);
  expect(peer.connections).toHaveLength(1);
  expect(calls).toEqual([]);
});

test('a reconnecting client keeps its file while parallel handlers outlive the connection', async () => {
  const { path, peer, wide, narrow } = await subscribedFile();
  await using file = await openSessionFile(path);
  const started: string[] = [];
  const hold = Promise.withResolvers<void>();
  const retrying = Promise.withResolvers<void>();
  const options = { ...settings, sessionState: file, delivery: parallel(2) };
  const client = createReconnectingClient((given: FileOptions) => createTransportClient(peer.transport, given), options, {
    resume: true,
    initialDelayMs: 30_000,
    subscriptions: [wide, narrow].map((topic) => ({
      topic,
      qos: 2 as const,
      async onMessage() {
        started.push(topic);
        await hold.promise;
      },
    })),
    onReconnect(event) {
      if (event.kind === 'retrying') retrying.resolve();
    },
  });
  try {
    await client.session();
    expect(started).toEqual([wide, narrow]);
    peer.connection(1).end();
    await retrying.promise;
    await expect(createTransportClient(peer.transport, { ...options, onMessage() {} }).connect()).rejects.toThrow(
      /reconnecting client/,
    );
    expect(peer.connections).toHaveLength(2);
  } finally {
    hold.resolve();
    await client.disconnect();
  }
});

test('a file rejects an empty Client Identifier before the transport opens even with Clean Start', async () => {
  await using file = await openSessionFile(await location());
  const peer = exchangeBroker();
  await expect(
    createTransportClient(peer.transport, {
      ...settings,
      clientId: '',
      cleanStart: true,
      sessionState: file,
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(peer.connections).toHaveLength(0);
});

test.each(['timeout', 'abort', 'failure', 'protocol'])('the wait before CONNECT ends on %s', async (outcome) => {
  vi.useFakeTimers();
  try {
    const memory = bindSessionState();
    const commit = Promise.withResolvers<void>();
    const started = Promise.withResolvers<void>();
    registerSessionBinding({
      ...memory,
      claim(clientId, cleanStart) {
        const lease = memory.claim(clientId, cleanStart);
        if (lease instanceof MqttError) return lease;
        return {
          ...lease,
          async beforeConnect() {
            started.resolve();
            await commit.promise;
          },
        };
      },
    });
    const peer = exchangeBroker();
    const controller = new AbortController();
    const errors: unknown[] = [];
    const connecting = createTransportClient(peer.transport, {
      ...settings,
      sessionState: memory.state,
      signal: controller.signal,
      connectTimeoutMs: 100,
    })
      .connect()
      .catch((error: unknown) => {
        errors.push(error);
      });
    await started.promise;
    await vi.advanceTimersByTimeAsync(99);
    expect(errors).toEqual([]);
    if (outcome === 'abort') controller.abort();
    if (outcome === 'protocol') peer.connection(0).deliverBytes([0xe1, 0]);
    if (outcome === 'failure') commit.reject(new MqttError('ERR_MQTT_SESSION_STORE', 'commit failed'));
    await vi.advanceTimersByTimeAsync(outcome === 'timeout' ? 1 : 0);
    const expected =
      outcome === 'abort'
        ? { name: 'AbortError' }
        : outcome === 'protocol'
          ? { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x81 }
          : { code: outcome === 'timeout' ? 'ERR_MQTT_TIMEOUT' : 'ERR_MQTT_SESSION_STORE' };
    expect(errors).toMatchObject([expected]);
    expect(vi.getTimerCount()).toBe(0);
    commit.resolve();
    await connecting;
    expect(peer.connection(0).packets).toHaveLength(0);
  } finally {
    vi.useRealTimers();
  }
});

test('Clean Start until the file holds a session recovers from a lost first CONNACK', async () => {
  const path = await location();
  writeUntil(path, 'reset');
  await using file = await openSessionFile(path);
  expect(file.firstConnectPending).toBe('client');
  expect(file.clientId).toBeUndefined();
  const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: file, cleanStart: file.clientId === undefined },
    { resume: true, initialDelayMs: 1 },
  );
  try {
    await client.session();
    expect(peer.connection(0).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: true });
    expect(file.clientId).toBe('client');
    peer.connection(0).end();
    await expect.poll(() => peer.connections.length).toBe(2);
    expect((await client.session()).connection.sessionPresent).toBe(true);
    expect(peer.connection(1).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  } finally {
    await client.disconnect();
  }
  await file.close();
  await using next = await openSessionFile(path);
  expect(next.clientId).toBe('client');
  expect(next.firstConnectPending).toBeUndefined();
});

test('a restart continues a session whose first connection ended right after its CONNACK', async () => {
  const path = await location();
  {
    await using file = await openSessionFile(path);
    const retried = Promise.withResolvers<undefined>();
    let retries = 0;
    let active = 0;
    // The second connection ends without an answer to its CONNECT.
    const peer = exchangeBroker({
      answer({ cmd }, index) {
        if (cmd === 'connect' && index === 2) peer.connection(1).end();
        return undefined;
      },
    });
    const client = createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      {
        ...settings,
        sessionState: file,
        cleanStart: file.clientId === undefined,
        onDiagnostic(event: ClientDiagnostic) {
          if (event.kind === 'connection' && event.state === 'active' && ++active === 1) peer.connection(0).end();
        },
      },
      {
        resume: true,
        initialDelayMs: 1,
        onReconnect(event) {
          if (event.kind === 'retrying' && ++retries === 2) retried.resolve(undefined);
        },
      },
    );
    try {
      await retried.promise;
    } finally {
      await client.disconnect();
    }
    expect(peer.connections.slice(0, 2).map(({ packets }) => packets[0])).toMatchObject([
      { cmd: 'connect', cleanStart: true },
      { cmd: 'connect', cleanStart: false },
    ]);
  }
  await using file = await openSessionFile(path);
  expect(file.clientId).toBe('client');
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: true }) });
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(peer.transport, options),
    { ...settings, sessionState: file, cleanStart: file.clientId === undefined },
    { resume: true, initialDelayMs: 1 },
  );
  try {
    expect((await client.session()).connection.sessionPresent).toBe(true);
    expect(peer.connection(0).packets[0]).toMatchObject({ cmd: 'connect', cleanStart: false });
  } finally {
    await client.disconnect();
  }
});

test.each([1, 2] as const)(
  'an aborted QoS %s publish sends the bytes of the call after the caller reuses its buffers',
  async (qos) => {
    await using file = await openSessionFile(await location());
    const peer = exchangeBroker({ answer: acknowledge });
    const session = await createTransportClient(peer.transport, { ...settings, sessionState: file }).connect();
    const payload = Uint8Array.of(1, 2);
    const correlationData = Uint8Array.of(3);
    const controller = new AbortController();
    const published = session.publish('topic', payload, { qos, correlationData, signal: controller.signal });
    controller.abort();
    await expect(published).rejects.toMatchObject({ name: 'AbortError' });
    payload.fill(9);
    correlationData.fill(9);
    await expect.poll(() => file.inFlight).toEqual([]);
    expect(peer.connection(0).packets[1]).toMatchObject({
      cmd: 'publish',
      payload: Uint8Array.of(1, 2),
      correlationData: Uint8Array.of(3),
    });
    await session.disconnect();
  },
);

test('a session file remembers a later parallel success while PUBREC waits for the first handler', async () => {
  const path = await location();
  const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
  const delivery = parallel(2);
  const first = Promise.withResolvers<void>();
  const message = { cmd: 'publish', topic: 'topic', payload: 'work', qos: 2 } as const;
  const store = await open(path);
  const session = await createTransportClient(peer.transport, {
    ...settings,
    sessionState: store.binding.state,
    delivery,
    async onMessage({ messageId }) {
      if (messageId === 1) await first.promise;
    },
  }).connect();
  const before = store.batches();
  peer.connection(0).deliver({ ...message, messageId: 1 });
  peer.connection(0).deliver({ ...message, messageId: 2 });
  await expect.poll(store.batches).toBeGreaterThan(before);
  await store.idle();
  expect(peer.sent(0)).toEqual([]);
  await session.disconnect();
  first.reject(new Error('interrupted'));
  await store.shutdown();

  await using file = await openSessionFile(path);
  const called: number[] = [];
  const resumed = await createTransportClient(peer.transport, {
    ...settings,
    sessionState: file,
    delivery,
    onMessage({ messageId }) {
      if (messageId !== undefined) called.push(messageId);
    },
  }).connect();
  try {
    peer.connection(1).deliver({ ...message, messageId: 1, dup: true });
    peer.connection(1).deliver({ ...message, messageId: 2, dup: true });
    await expect.poll(() => peer.sent(1)).toEqual(['pubrec 1', 'pubrec 2']);
    expect(called).toEqual([1]);
  } finally {
    await resumed.disconnect();
  }
});

test('a QoS 2 handler that finishes after disconnect is recorded before the file closes', async () => {
  const path = await location();
  const handler = Promise.withResolvers<void>();
  const deliveries: string[] = [];
  const message = { cmd: 'publish', topic: 'topic', payload: 'once', qos: 2, messageId: 7 } as const;
  {
    await using file = await openSessionFile(path);
    const peer = exchangeBroker({ answer: ({ cmd }) => (cmd === 'connect' ? [message] : undefined) });
    const session = await createTransportClient(peer.transport, {
      ...settings,
      sessionState: file,
      async onMessage() {
        deliveries.push('first process');
        await handler.promise;
      },
    }).connect();
    await expect.poll(() => deliveries).toHaveLength(1);
    await session.disconnect();
    handler.resolve();
    // The file closes at once, before the client saw that the handler settled.
  }
  await using file = await openSessionFile(path);
  const peer = exchangeBroker({
    connack: () => ({ sessionPresent: true }),
    answer: ({ cmd }) => (cmd === 'connect' ? [{ ...message, dup: true }] : undefined),
  });
  const session = await createTransportClient(peer.transport, {
    ...settings,
    sessionState: file,
    onMessage() {
      deliveries.push('second process');
    },
  }).connect();
  await expect.poll(() => peer.sent(0)).toContain('pubrec 7');
  expect(deliveries).toEqual(['first process']);
  await session.disconnect();
});

test.each(['after', 'before'] as const)(
  'close() reports an unsaved delivery of a handler that settles %s the end',
  async (order) => {
    const store = await openSessionStore(await location());
    const { state } = store.binding;
    const handler = Promise.withResolvers<void>();
    const message = { cmd: 'publish', topic: 'topic', payload: 'once', qos: 2, messageId: 7 } as const;
    const peer = exchangeBroker({ answer: ({ cmd }) => (cmd === 'connect' ? [message] : undefined) });
    const started = Promise.withResolvers<void>();
    const session = await createTransportClient(peer.transport, {
      ...settings,
      sessionState: state,
      async onMessage() {
        started.resolve();
        await handler.promise;
      },
    }).connect();
    await started.promise;
    if (order === 'before') {
      handler.resolve();
      await handler.promise;
    }
    const ending = session.disconnect({ drain: false }).catch(() => {});
    const failure = new MqttError('ERR_MQTT_SESSION_STORE', 'The disk is full');
    if (order === 'after') await ending;
    else await Promise.resolve();
    store.fail(failure);
    handler.resolve();
    await ending;
    await expect(store.binding.state.close()).rejects.toBe(failure);
  },
);

async function openWithPublication(path: string): Promise<SessionFileStore> {
  const store = await open(path);
  const lease = store.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo());
  lease.record(capturePublication('meter', '1', { tag: 'row-1' }, true, 5000, 5000, 1), 1);
  await lease.commit?.();
  await lease.release();
  return store;
}

test('a reset before a failed attempt reaches the disk before close resolves', async () => {
  const path = await location();
  await (await openWithPublication(path)).shutdown();
  const state = await openSessionFile(path);
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    () => {
      throw new Error('No transport');
    },
    { clientId: 'client', sessionExpiryInterval: 600, sessionState: state },
    { resume: true, onReconnect: (event) => void events.push(event) },
  );
  client.resetSession();
  await expect(client.session()).rejects.toThrow('No transport');
  await client.disconnect();
  expect(events).toMatchObject([{ kind: 'stopped', dropped: [{ tag: 'row-1' }] }]);
  await state.close();
  expect((await open(path)).binding.state.inFlight).toEqual([]);
});

test.each(['a stored publication', 'an unanswered first CONNECT'])(
  'a reset under another Client Identifier keeps %s in the file',
  async (held) => {
    const path = await location();
    if (held === 'a stored publication') await (await openWithPublication(path)).shutdown();
    else writeUntil(path, 'reset');
    const contents = ({ clientId, firstConnectPending, inFlight }: Readonly<SessionFile>) => ({
      clientId,
      firstConnectPending,
      inFlight,
    });
    const peer = exchangeBroker();
    const state = await openSessionFile(path);
    const before = contents(state);
    expect(before.clientId ?? before.firstConnectPending).toBe('client');
    // A stored session replaces an empty identifier. Without one in the options only `create` knows it.
    for (const clientId of held === 'a stored publication' ? ['other', undefined] : ['other', '', undefined]) {
      const events: ReconnectEvent[] = [];
      const client = createReconnectingClient(
        (options: Omit<FileOptions, 'clientId'> & Readonly<{ clientId?: string }>) =>
          createTransportClient(peer.transport, { clientId: 'other', ...options }),
        { sessionExpiryInterval: 60, sessionState: state, ...(clientId === undefined ? {} : { clientId }) },
        { resume: true, onReconnect: (event) => void events.push(event) },
      );
      client.resetSession();
      await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal' }]);
      expect(events[0]).not.toHaveProperty('dropped');
      expect(client.status().failure).toMatchObject({ stage: 'create', code: 'ERR_MQTT_INVALID_ARGUMENT' });
      await client.disconnect();
    }
    expect(peer.connections).toHaveLength(0);
    await state.close();
    await using next = await openSessionFile(path);
    expect(contents(next)).toEqual(before);
  },
);

test.each(['session file', 'outbox'])('a reset of a new %s needs a Client Identifier in the options', async (kind) => {
  const path = await location();
  await using state = kind === 'outbox' ? await openOutbox(path, { onResults() {} }) : await openSessionFile(path);
  const peer = exchangeBroker();
  const client = createReconnectingClient(
    (options: Omit<FileOptions, 'clientId'>) => createTransportClient(peer.transport, { ...options, clientId: 'client' }),
    { sessionExpiryInterval: 60, sessionState: state },
    { resume: true },
  );
  client.resetSession();
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  await client.disconnect();
  expect(peer.connections).toHaveLength(0);
});

test('a reset that a failed store cannot save reports no dropped publication', async () => {
  const path = await location();
  const store = await openWithPublication(path);
  store.fail(new Error('No space'));
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient(
    (options: FileOptions) => createTransportClient(exchangeBroker().transport, options),
    { ...settings, sessionState: store.binding.state },
    { resume: true, onReconnect: (event) => void events.push(event) },
  );
  client.resetSession();
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  await client.disconnect();
  expect(events).toMatchObject([{ kind: 'stopped', reason: 'fatal' }]);
  expect(events[0]).not.toHaveProperty('dropped');
  await store.shutdown();
  expect((await open(path)).binding.state.inFlight).toMatchObject([{ tag: 'row-1' }]);
});

test('close reports a reset that the file could not save', async () => {
  const store = await openWithPublication(await location());
  store.fail(new Error('No space'));
  expect(store.binding.drop()).toMatchObject([{ tag: 'row-1' }]);
  await expect(store.binding.state.close()).rejects.toThrow('No space');
});

test('a client cannot take a file that is closing, so it cannot reset the stored session', async () => {
  const path = await location();
  await (await openWithPublication(path)).shutdown();
  const state = await openSessionFile(path);
  const closing = state.close();
  expect(() =>
    createReconnectingClient(
      createTcpClient,
      { host: 'localhost', clientId: 'client', sessionExpiryInterval: 600, sessionState: state },
      { resume: true },
    ),
  ).toThrow('MQTT session file is closed');
  await closing;
  expect((await open(path)).binding.state.inFlight).toMatchObject([{ tag: 'row-1' }]);
});

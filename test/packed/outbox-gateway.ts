// Run this program from the installed tarball directory. Each child owns its own MQTT files.
import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer, connect, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { createReconnectingClient, createTcpClient, isMqttError } from 'durable-mqtt';
import { PacketDecoder } from 'durable-mqtt/codec';
import { openOutbox } from 'durable-mqtt/outbox';
import { openSessionFile } from 'durable-mqtt/session-file';

const host = '127.0.0.1';
let port = Number(process.env['MQTT_TEST_PORT'] ?? 1883);
const [, , role, directory, relayPort] = process.argv;
const expiry = 120;

function readings(prefix: string) {
  function reading(id: string, suffix: string, retain = false, life?: number) {
    return { id, topic: prefix + '/' + suffix, retain, payload: id === 'delete' ? '' : id, life };
  }
  return [
    reading('old', 'x', true),
    reading('short', 'x', true, 3),
    reading('new', 'x', true),
    reading('event', 'x'),
    reading('other', 'y', true),
    reading('delete', 'y', true),
    reading('offline', 'offline', false, 0),
    reading('reading', 'data'),
    reading('unobserved', 'unused'),
    reading('outage', 'data'),
  ];
}

function open(root: string, name: string) {
  const db = new DatabaseSync(join(root, name), { timeout: 3000 });
  db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL');
  return db;
}

async function until(description: string, ready: () => boolean) {
  const end = performance.now() + 10_000;
  while (!ready()) {
    if (performance.now() > end) throw new Error('Timed out waiting for ' + description);
    await delay(15);
  }
}

// A committed barrier lets the supervisor establish which side of a callback the kill reaches.
async function hold(db: Pick<DatabaseSync, 'prepare'>, step: string) {
  db.prepare('INSERT INTO barrier VALUES(?)').run(step);
  await new Promise<void>(() => {});
}

async function produce(root: string, mode: string) {
  using db = open(root, 'ledger');
  const prefix = basename(root);
  const gate = Promise.withResolvers<void>();
  let rejectOnce = mode === 'drain';
  await using box = await openOutbox(join(root, 'box'), {
    maxInFlight: 3,
    async onResults(results) {
      await gate.promise;
      db.exec('BEGIN IMMEDIATE');
      for (const result of results) {
        const value = JSON.stringify(result);
        db.prepare('INSERT INTO outcome VALUES(?,?,1) ON CONFLICT(id) DO UPDATE SET calls=calls+1').run(result.id, value);
        assert.equal(db.prepare('SELECT value FROM outcome WHERE id=?').get(result.id)?.['value'], value);
      }
      db.exec('COMMIT');
      if (mode === 'effect' && results.some(({ id }) => id === 'old')) await hold(db, 'outcome');
      if (rejectOnce) {
        rejectOnce = false;
        db.exec("INSERT INTO barrier VALUES('rejected')");
        throw new Error('Repeat the entire page');
      }
    },
  });
  const register = db.prepare('INSERT OR IGNORE INTO receipt VALUES(?,?)');
  async function save(item: Readonly<ReturnType<typeof readings>[number]>) {
    const { id, topic, payload, retain, life } = item;
    const receipt = await box.add(topic, payload, { id, retain, messageExpiryInterval: life, userProperties: [['reading', id]] });
    if (mode !== 'stage' || id !== 'reading') register.run(id, receipt.addedAt);
  }
  const expected = readings(prefix);
  const input = db
    .prepare('SELECT id,bytes FROM input ORDER BY rowid')
    .all()
    .map((row) => {
      const item = expected.find((candidate) => candidate.id === row['id']);
      assert.ok(item);
      assert.equal(JSON.stringify(item), row['bytes']);
      return item;
    });
  assert.equal(input.length, expected.length);
  if (mode === 'stage') {
    await Promise.all(input.filter((item) => item.id !== 'outage').map(save));
    await hold(db, 'staged');
    return;
  }
  // With collection held, an absent result and an absent row mean the admission never committed.
  for (const item of input) {
    if (mode === 'cut' && item.id === 'outage') continue;
    if (db.prepare('SELECT 1 FROM outcome WHERE id=?').get(item.id)) continue;
    const entry = await box.lookup(item.id);
    if (entry) register.run(entry.id, entry.addedAt);
    else await save(item);
  }
  gate.resolve();
  const dropped = Promise.withResolvers<void>();
  const client = createReconnectingClient(
    createTcpClient,
    {
      host,
      port: Number(relayPort),
      clientId: prefix + '-gateway',
      sessionState: box,
      sessionExpiryInterval: expiry,
    },
    {
      resume: true,
      // The cut must leave the gateway offline until the supervisor kills it.
      initialDelayMs: mode === 'cut' ? 30_000 : 100,
      onReconnect(event) {
        if (event.kind === 'retrying') dropped.resolve();
      },
    },
  );
  try {
    await client.session();
    if (mode === 'cut') {
      await dropped.promise;
      const item = input.at(-1);
      assert.ok(item);
      await save(item);
      await hold(db, 'away');
    }
    await until('outbox collection', () => box.stats().bytes === 0);
    assert.equal(mode, 'drain');
    assert.equal(rejectOnce, false);
  } finally {
    await client.disconnect();
  }
}

// EMQX can refuse a reused identifier while it removes the previous connection.
async function connectDevice(create: () => ReturnType<typeof createTcpClient>) {
  for (let left = 20; ; left--) {
    try {
      return await create().connect();
    } catch (error) {
      if (left === 0 || !isMqttError(error, 'ERR_MQTT_REFUSED') || error.reasonCode !== 0x89) throw error;
      await delay(100);
    }
  }
}

async function consume(root: string, mode: string) {
  using db = open(root, 'effects');
  const prefix = basename(root);
  await using file = await openSessionFile(join(root, 'subscriber'));
  const session = await connectDevice(() =>
    createTcpClient({
      host,
      port,
      clientId: prefix + '-reader',
      sessionState: file,
      sessionExpiryInterval: expiry,
      async onMessage(message) {
        if (message.topic === prefix + '/marker') return;
        const id = message.userProperties?.find(([key]) => key === 'reading')?.[1];
        const input = readings(prefix).find((row) => row.id === id);
        assert.ok(input && id !== undefined);
        assert.equal(message.topic, input.topic);
        const payload = message.payload.toString();
        assert.equal(payload, input.payload);
        db.exec('BEGIN IMMEDIATE');
        db.prepare('INSERT INTO effect VALUES(?,?,?,?,1) ON CONFLICT(device,id) DO UPDATE SET calls=calls+1').run(
          prefix,
          id,
          message.topic,
          payload,
        );
        const saved = db.prepare('SELECT topic,payload FROM effect WHERE device=? AND id=?').get(prefix, id);
        assert.equal(saved?.['topic'], message.topic);
        assert.equal(saved['payload'], payload);
        db.exec('COMMIT');
        if (mode === 'interrupt') await hold(db, 'delivered');
      },
    }),
  );
  try {
    if (!session.connection.sessionPresent)
      for (const suffix of ['x', 'y', 'data']) await session.subscribe(prefix + '/' + suffix, { qos: 1 });
    db.prepare('INSERT INTO barrier VALUES(?)').run(mode);
    await new Promise<void>((resolve) => {
      process.once('message', () => {
        resolve();
      });
    });
  } finally {
    await session.disconnect();
  }
}

async function retained(prefix: string, expected: readonly string[]) {
  const values: string[] = [];
  let observed = false;
  const session = await connectDevice(() =>
    createTcpClient({
      host,
      port,
      clientId: prefix + '-inspect',
      onMessage(message) {
        if (message.topic === prefix + '/marker') observed = true;
        else if (message.retain) values.push(message.payload.toString());
      },
    }),
  );
  try {
    await session.subscribe(prefix + '/#', { qos: 1 });
    await session.publish(prefix + '/marker', 'end', { qos: 1 });
    await until('retained marker', () => observed);
    assert.deepEqual(values.toSorted(), expected);
  } finally {
    await session.disconnect();
  }
}

async function scenario(root: string, present: boolean) {
  const prefix = basename(root);
  using db = open(root, 'ledger');
  using effects = open(root, 'effects');
  db.exec(`CREATE TABLE input(id TEXT PRIMARY KEY, created INTEGER, bytes TEXT);
    CREATE TABLE receipt(id TEXT PRIMARY KEY, added INTEGER);
    CREATE TABLE outcome(id TEXT PRIMARY KEY, value TEXT, calls INTEGER);
    CREATE TABLE barrier(step TEXT PRIMARY KEY);`);
  effects.exec(`CREATE TABLE effect(device TEXT,id TEXT,topic TEXT,payload TEXT,calls INTEGER,PRIMARY KEY(device,id));
    CREATE TABLE barrier(step TEXT PRIMARY KEY);`);
  const input = readings(prefix);
  for (const item of input) db.prepare('INSERT INTO input VALUES(?,?,?)').run(item.id, Date.now(), JSON.stringify(item));
  const barrier = (table: Pick<DatabaseSync, 'prepare'>, step: string) =>
    table.prepare('SELECT 1 FROM barrier WHERE step=?').get(step) !== undefined;
  const devices = new Set<ChildProcess>();
  const sockets = new Set<Socket>();
  const trace: { id: string; packet: number; dup: boolean; retain: boolean; life?: number }[][] = [];
  const sessions: boolean[] = [];
  let block = true;
  const proxy = createServer((local) => {
    const remote = connect(port, host);
    const sent: (typeof trace)[number] = [];
    const commands = new PacketDecoder();
    const responses = new PacketDecoder();
    const close = () => {
      local.destroy();
      remote.destroy();
      sockets.delete(local);
      sockets.delete(remote);
    };
    for (const socket of [local, remote]) {
      sockets.add(socket);
      socket.on('error', close).on('close', close);
    }
    local.on('data', (data: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      for (const packet of commands.push(data)) {
        if (packet.cmd !== 'publish') continue;
        assert.equal(packet.qos, 1);
        const id = packet.userProperties?.find(([key]) => key === 'reading')?.[1];
        assert.ok(id !== undefined);
        const item = input.find((entry) => entry.id === id);
        assert.ok(item);
        assert.equal(item.topic, packet.topic);
        assert.equal(item.payload, Buffer.from(packet.payload).toString());
        assert.equal(item.retain, packet.retain === true);
        sent.push({
          id,
          packet: packet.messageId,
          dup: packet.dup === true,
          retain: packet.retain === true,
          life: packet.messageExpiryInterval,
        });
      }
      remote.write(data);
    });
    let accepted = false;
    remote.on('data', (data: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      const forward = !accepted || !block;
      for (const packet of responses.push(data))
        if (packet.cmd === 'connack' && packet.reasonCode === 0) {
          trace.push(sent);
          sessions.push(packet.sessionPresent);
          accepted = true;
        }
      // A fresh gateway cannot send a PUBLISH before receiving the CONNACK.
      if (forward) local.write(data);
    });
  });
  proxy.listen(0, host);
  await once(proxy, 'listening');
  const address = proxy.address();
  assert.ok(address !== null && typeof address !== 'string');
  const relay = String(address.port);
  function start(mode: string) {
    const child = fork(import.meta.filename, [mode, root, relay], { timeout: 30_000 });
    devices.add(child);
    const exited = once(child, 'exit');
    return {
      async wait(description: string, ready: () => boolean) {
        await until(description, () => {
          assert.equal(child.exitCode ?? child.signalCode, null, mode + ' exited before ' + description);
          return ready();
        });
      },
      async kill(point: string) {
        db.prepare('INSERT INTO barrier VALUES(?)').run('kill-' + point);
        child.kill('SIGKILL');
        await exited;
        devices.delete(child);
        assert.equal(child.signalCode, 'SIGKILL');
      },
      async finish(stop = false) {
        if (stop) child.send('stop');
        await exited;
        devices.delete(child);
        assert.equal(child.exitCode, 0, mode);
      },
    };
  }
  try {
    const offline = start('stage');
    await offline.wait('offline admissions', () => barrier(db, 'staged'));
    await offline.kill('receipt');
    assert.equal(db.prepare("SELECT added FROM receipt WHERE id='reading'").get(), undefined);
    const first = start('interrupt');
    await first.wait('first subscription', () => barrier(effects, 'interrupt'));
    const cut = start('cut');
    await first.wait('consumer commit', () => barrier(effects, 'delivered'));
    await first.kill('delivery');
    let reader = start('read');
    await reader.wait('consumer restart', () => barrier(effects, 'read'));
    await cut.wait(
      'three effects and blocked expiry',
      () =>
        effects.prepare('SELECT count(*) AS n FROM effect').get()?.['n'] === 3 &&
        db.prepare("SELECT 1 FROM outcome WHERE id='short'").get() !== undefined,
    );
    const before = trace[0];
    assert.ok(before);
    assert.deepEqual(
      before.map((row) => row.id),
      ['old', 'event', 'other'],
    );
    await retained(prefix, ['old', 'other']);
    for (const socket of sockets) socket.destroy();
    await cut.wait('admission during outage', () => barrier(db, 'away'));
    await cut.kill('unanswered');
    if (process.send && process.env['MQTT_GATEWAY_RESTART'] === '1') {
      // The fixture owns the disposable broker. Docker can map a different port after the restart.
      await reader.finish(true);
      effects.exec("DELETE FROM barrier WHERE step='read'");
      const restarted = Promise.withResolvers<unknown>();
      process.once('message', restarted.resolve);
      process.send(present ? 'preserve' : 'discard');
      const assigned = await restarted.promise;
      assert.ok(typeof assigned === 'number' && assigned > 0);
      port = assigned;
      process.env['MQTT_TEST_PORT'] = String(port);
      reader = start('read');
      await reader.wait('subscription after broker restart', () => barrier(effects, 'read'));
      await retained(prefix, present ? ['old', 'other'] : []);
    } else if (!present) {
      // Drop only the disposable gateway session. The subscriber and the broker's retained values stay live.
      const replacement = await connectDevice(() =>
        createTcpClient({ host, port, clientId: prefix + '-gateway', cleanStart: true }),
      );
      await replacement.disconnect();
    }
    block = false;
    const restart = start('effect');
    await restart.wait('producer result commit', () => barrier(db, 'outcome'));
    const repeated = trace[1]?.slice(0, 3);
    assert.ok(repeated);
    assert.equal(sessions[1], present);
    assert.deepEqual(
      repeated.map((item) => item.id),
      before.map((item) => item.id),
    );
    assert.ok(repeated.every((item) => item.dup === present));
    if (present)
      assert.deepEqual(
        repeated.map((item) => item.packet),
        before.map((item) => item.packet),
      );
    await restart.kill('result');
    const drained = start('drain');
    await drained.finish();
    assert.ok(barrier(db, 'rejected'));
    assert.equal(trace.flat().filter((item) => item.id === 'old').length, 2);
    const expected = input.filter((item) => !['short', 'offline', 'unobserved'].includes(item.id));
    await reader.wait(
      'all business effects',
      () => effects.prepare('SELECT count(*) AS n FROM effect').get()?.['n'] === expected.length,
    );
    await reader.finish(true);
    await retained(prefix, ['new']);
    const receipts = db
      .prepare(
        "SELECT receipt.id FROM receipt JOIN outcome USING(id) WHERE receipt.added=json_extract(value,'$.addedAt') ORDER BY receipt.id",
      )
      .all();
    assert.deepEqual(
      receipts.map((row) => row['id']),
      input.map((item) => item.id).sort(),
    );
    const outcomes = db
      .prepare(
        "SELECT id,json_extract(value,'$.kind') AS kind,json_extract(value,'$.reasonCode') AS code,calls FROM outcome ORDER BY id",
      )
      .all();
    const unobserved = outcomes.find((row) => row['id'] === 'unobserved')?.['code'];
    assert.ok(unobserved === 0 || unobserved === 16);
    assert.deepEqual(
      outcomes.map((row) => [row['id'], row['kind']]),
      input
        .toSorted((a, b) => a.id.localeCompare(b.id))
        .map((item) => [item.id, ['short', 'offline'].includes(item.id) ? 'expired' : 'accepted']),
    );
    const rows = effects.prepare('SELECT * FROM effect ORDER BY id').all();
    assert.deepEqual(
      rows.map((row) => [row['device'], row['id'], row['topic'], row['payload']]),
      expected.toSorted((a, b) => a.id.localeCompare(b.id)).map((item) => [prefix, item.id, item.topic, item.payload]),
    );
    const duplicates = rows.reduce((n, row) => n + Number(row['calls']) - 1, 0);
    const retries = outcomes.reduce((n, row) => n + Number(row['calls']) - 1, 0);
    assert.ok(duplicates > 0 && retries > 0);
    assert.ok(Number(outcomes.find((row) => row['id'] === 'old')?.['calls']) >= 3);
    await using box = await openOutbox(join(root, 'box'), {
      onResults() {
        assert.fail('Uncollected results');
      },
    });
    assert.equal(box.stats().bytes, 0);
    console.log(
      JSON.stringify({
        present,
        sessions,
        trace,
        receipts: receipts.length,
        outcomes: outcomes.length,
        effects: rows.length,
        duplicates,
        retries,
        unobserved,
        outstanding: box.stats().bytes,
      }),
    );
  } catch (error) {
    console.error({
      sessions,
      trace,
      barriers: db.prepare('SELECT * FROM barrier').all(),
      outcomes: db.prepare('SELECT * FROM outcome').all(),
      effects: effects.prepare('SELECT * FROM effect').all(),
    });
    throw error;
  } finally {
    for (const child of devices) child.kill('SIGKILL');
    for (const socket of sockets) socket.destroy();
    proxy.close();
  }
}

if (role !== undefined && directory !== undefined) {
  if (role === 'interrupt' || role === 'read') await consume(directory, role);
  else await produce(directory, role);
} else {
  for (const present of [true, false]) {
    const root = mkdtempSync(join(tmpdir(), 'mqtt-gateway-'));
    try {
      await scenario(root, present);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
}

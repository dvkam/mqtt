// The child dies at a packet boundary. The broker and the peer stay up throughout.
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { connect } from 'node:net';
import * as nodeModule from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout } from 'node:timers/promises';
// The normal clients must load without SQLite, including when ws is installed. Bun has no hooks to check that with.
/** @type {Parameters<typeof nodeModule.registerHooks>[0]} */
const refuseSqlite = {
  /** @param {unknown} _context */
  resolve(id, _context, next) {
    if (id === 'node:sqlite' || id.includes('sessionFile') || id.includes('outbox'))
      throw new Error('Unexpected session file dependency: ' + id);
    return next(id);
  },
};
const guard = 'registerHooks' in nodeModule ? nodeModule.registerHooks(refuseSqlite) : undefined;
const { createTcpClient, createTransportClient } = await import('durable-mqtt');
for (const name of ['durable-mqtt/browser', 'durable-mqtt/portable', 'durable-mqtt/ws', 'durable-mqtt/codec']) await import(name);
guard?.deregister();
const { openSessionFile } = await import('durable-mqtt/session-file');

function killWriter() {
  process.kill(process.pid, 'SIGKILL');
  // Another thread may take the signal. Never continue to the next packet.
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5000);
  throw new Error('The process survived SIGKILL');
}

const host = '127.0.0.1';
const port = Number(process.env['MQTT_TEST_PORT'] ?? 1883);
const [, , directory, route, level] = process.argv;
const qos = level === '1' ? 1 : 2;
if (directory !== undefined && route !== undefined) {
  const name = route + level;
  const topic = 'ci/file/' + directory.split('/').pop() + '/' + name;
  const path = join(directory, name);
  await using file = await openSessionFile(path);
  const sending = route === 'send';
  const cut = sending ? (qos === 1 ? 3 : 6) : qos === 1 ? 4 : 5;
  /** @type {import('durable-mqtt').ByteTransport} */
  const transport = {
    name: 'TCP',
    /** @param {Readonly<import('durable-mqtt').ByteInbound>} inbound */
    async open(inbound) {
      const socket = connect(port, host);
      socket.on('data', inbound.bytes);
      socket.on('error', inbound.fail);
      socket.on('end', inbound.end);
      await once(socket, 'connect');
      return {
        get bufferedBytes() {
          return socket.writableLength;
        },
        /** @param {Readonly<Uint8Array<Readonly<ArrayBuffer>>>} bytes */
        async write(bytes) {
          // Stop before PUBLISH or PUBREL on send, before PUBACK or PUBREC on receive.
          if ((bytes[0] ?? 0) >>> 4 === cut) {
            killWriter();
          }
          if (!socket.write(bytes)) await once(socket, 'drain');
        },
        async close() {
          socket.destroy();
          await Promise.resolve();
        },
      };
    },
  };
  const session = await createTransportClient(transport, {
    clientId: topic,
    sessionState: file,
    sessionExpiryInterval: 120,
    onMessage() {
      appendFileSync(path + '.seen', 'received\n');
    },
  }).connect();
  if (sending) await session.publish(topic, 'payload', { qos });
  else {
    await session.subscribe(topic, { qos });
    if (route === 'subscribe') killWriter();
    process.send?.('ready');
    await setTimeout(8000);
  }
  throw new Error('The child missed the packet');
} else {
  const root = mkdtempSync(join(tmpdir(), 'mqtt-packed-'));
  try {
    const { openOutbox } = await import('durable-mqtt/outbox');
    const storage = join(root, 'box');
    const first = await openOutbox(storage, { onResults() {} });
    const receipt = await first.add('readings', 'value', { id: 'reading-1' });
    await first.close();
    {
      const done = Promise.withResolvers();
      await using box = await openOutbox(storage, {
        onResults(page) {
          done.resolve(page.map(({ id, kind }) => [id, kind]));
        },
      });
      assert.deepEqual(await box.lookup(receipt.id), { kind: 'queued', ...receipt });
      const gateway = await createTcpClient({
        host,
        port,
        clientId: 'box-' + root.split('/').pop(),
        sessionState: box,
        sessionExpiryInterval: 60,
      }).connect();
      try {
        assert.deepEqual(await done.promise, [['reading-1', 'accepted']]);
      } finally {
        await gateway.disconnect();
      }
    }
    console.log('The packed outbox recovered and sent a committed offline reading.');
    for (const direction of ['send', 'receive', 'subscribe'])
      for (const q of [1, 2]) {
        assert.ok(q === 1 || q === 2);
        const name = direction + String(q);
        const topic = 'ci/file/' + root.split('/').pop() + '/' + name;
        const path = join(root, name);
        /** @type {string[]} */
        const received = [];
        const sending = direction === 'send';
        const peer = await createTcpClient({
          host,
          port,
          clientId: topic + '-peer',
          /** @param {Readonly<{payload: Readonly<Uint8Array<Readonly<ArrayBufferLike>>>}>} message */
          onMessage(message) {
            received.push(message.payload.toString());
          },
        }).connect();
        try {
          if (sending) await peer.subscribe(topic, { qos: q });
          const child = fork(import.meta.filename, [root, direction, String(q)], { timeout: 10000 });
          const died = once(child, 'exit');
          try {
            if (direction === 'receive') {
              assert.equal((await Promise.race([once(child, 'message'), died]))[0], 'ready');
              await peer.publish(topic, 'payload', { qos: q });
            }
            assert.deepEqual(await died, [null, 'SIGKILL']);
          } finally {
            if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
            await died;
          }
          await using file = await openSessionFile(path);
          assert.equal(file.created, false);
          if (sending) assert.deepEqual(file.inFlight, [{ topic, messageId: 1, qos: q, acknowledged: q === 2 }]);
          else if (direction === 'receive') assert.equal(readFileSync(path + '.seen', 'utf8'), 'received\n');
          else {
            await peer.publish(topic, 'payload', { qos: q });
            await assert.rejects(
              createTcpClient({
                host,
                port,
                clientId: topic,
                sessionState: file,
                sessionExpiryInterval: 120,
              }).connect(),
              { code: 'ERR_MQTT_INVALID_ARGUMENT' },
            );
          }
          const restored = await createTcpClient({
            host,
            port,
            clientId: topic,
            sessionState: file,
            sessionExpiryInterval: 120,
            /** @param {Readonly<{payload: Readonly<Uint8Array<Readonly<ArrayBufferLike>>>}>} message */
            onMessage(message) {
              received.push(message.payload.toString());
            },
          }).connect();
          try {
            assert.equal(restored.connection.sessionPresent, true);
            await (sending ? restored : peer).publish(topic, 'barrier', { qos: q });
            const until = performance.now() + 5000;
            while (!received.includes('barrier') || file.inFlight.length) {
              assert.ok(performance.now() < until, 'No barrier or an unfinished exchange for ' + name);
              await setTimeout(10);
            }
            assert.deepEqual(received, direction === 'receive' && q === 2 ? ['barrier'] : ['payload', 'barrier']);
            console.log('The packed client recovered after SIGKILL during ' + direction + ' at QoS ' + String(q) + '.');
          } finally {
            await restored.disconnect();
          }
        } finally {
          await peer.disconnect();
        }
      }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

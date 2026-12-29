import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout } from 'node:timers/promises';
import { setEnvironmentData } from 'node:worker_threads';
import { openSessionStore } from '../../src/sessionFile.js';
import { MqttError } from '../../src/mqttError.js';
import type { ByteClientOptions } from '../../src/transportCore.js';
import { createReconnectingClient } from '../../src/reconnect.js';
import { createTransportClient } from '../../src/portableClient.js';
import { exchangeBroker } from './exchange-broker.js';
import { killWriter } from './session-file-loader.js';
import { connectionInfo } from './durable-session.js';

const path = process.argv[2];
if (path === undefined) throw new Error('Missing path');
// The exclusive worker has no shared memory file. Leave one behind with a normal SQLite connection.
if (process.env['CUT'] === 'shared') {
  using db = new DatabaseSync(path);
  db.exec('PRAGMA locking_mode=NORMAL; UPDATE session SET pending=1');
  killWriter();
}
const timeout = process.env['CUT'] === 'timeout';
const barrier = new Int32Array(new SharedArrayBuffer(8));
if (timeout || process.env['CUT'] === 'full') setEnvironmentData('sessionFileBarrier', barrier.buffer);
const store = await openSessionStore(path);
try {
  if (process.env['CUT'] === 'publish-full') {
    const storePath = path;
    const peer = exchangeBroker();
    const client = createReconnectingClient(
      (options: Readonly<Pick<ByteClientOptions, 'sessionState' | 'clientId' | 'sessionExpiryInterval'>>) =>
        createTransportClient(peer.transport, options),
      { clientId: 'client', sessionExpiryInterval: 60, sessionState: store.binding.state },
      { resume: true, initialDelayMs: 1 },
    );
    try {
      const session = await client.session();
      await assert.rejects(session.publish('plant/7', new Uint8Array(512 * 1024), { qos: 1 }), (error: unknown) => {
        assert.ok(error instanceof MqttError && error.fatal && error.code === 'ERR_MQTT_SESSION_STORE');
        assert.ok(error.message.includes(storePath) && error.message.includes('full'));
        return true;
      });
      await assert.rejects(client.session(), { code: 'ERR_MQTT_SESSION_STORE' });
      assert.equal(client.retryNow(), false);
      assert.equal(peer.connections.length, 1);
      assert.deepEqual(peer.sent(0), ['disconnect']);
      process.stdout.write('disk full');
    } finally {
      await client.disconnect();
    }
  } else if (process.env['CUT'] === 'subscribe') {
    const peer = exchangeBroker({ withholdSuback: killWriter });
    const session = await createTransportClient(peer.transport, {
      clientId: 'client',
      sessionExpiryInterval: 60,
      sessionState: store.binding.state,
      onMessage() {},
    }).connect();
    await session.subscribe('plant/#', { qos: 2 });
    throw new Error('No SUBSCRIBE');
  } else if (process.env['CUT'] === 'connect' || process.env['CUT'] === 'reset') {
    // The broker reads CONNECT in the write call. Die before it can return a CONNACK or the client can release the lease.
    const peer = exchangeBroker({
      connack: killWriter,
    });
    await createTransportClient(peer.transport, {
      clientId: 'client',
      sessionExpiryInterval: 60,
      sessionState: store.binding.state,
      cleanStart: process.env['CUT'] === 'reset',
    }).connect();
    throw new Error('No CONNECT');
  } else {
    const lease = store.binding.claim('client');
    if (lease instanceof MqttError) throw lease;
    if (!timeout) await store.beginFirstConnect('client');
    lease.resume(connectionInfo());
    const first = lease.commit?.();
    if (timeout) {
      await Atomics.waitAsync(barrier, 0, 0, 5000).value;
      assert.equal(Atomics.load(barrier, 0), 1);
      const sameBatch = lease.commit?.();
      assert.equal(await Promise.race([first, setTimeout(5, 'expired')]), 'expired');
      process.send?.('timed out');
      await new Promise<void>((resolve) => {
        process.once('message', () => {
          resolve();
        });
      });
      Atomics.store(barrier, 1, 1);
      Atomics.notify(barrier, 1);
      assert.equal(sameBatch, first);
      await first;
      process.disconnect?.();
    } else {
      await first;
      const full = process.env['CUT'] === 'full';
      const payload = new Uint8Array(full ? 1024 * 1024 : 150);
      lease.record(
        { topic: 'plant/7', payload, payloadBytes: payload.length, propertyBytes: 1, properties: undefined, retain: false, qos: 2 },
        7,
      );
      await lease.commit?.();
      if (process.env['CUT'] === 'ack') killWriter();
      lease.received(7, 0, false);
      await lease.commit?.();
      lease.inbound.delivered(42, lease.inbound.begin(42));
      await lease.commit?.();
      // Without a second identifier, losing commit 5 and completing commit 6 would both leave an empty table.
      lease.inbound.release(42);
      lease.inbound.delivered(43, lease.inbound.begin(43));
      await lease.commit?.();
      lease.completed(7, 0, false);
      await lease.commit?.();
      throw new Error('The fault did not fire');
    }
  }
} catch (error) {
  if (process.env['CUT'] !== 'full') throw error;
  if (
    !(
      error instanceof Error &&
      'code' in error &&
      error.code === 'ERR_MQTT_SESSION_STORE' &&
      error.cause instanceof Error &&
      error.cause.message.includes('full')
    )
  )
    throw error;
  process.stdout.write('disk full');
} finally {
  await store.shutdown();
}
if (process.env['CUT'] === 'full') {
  assert.equal(Atomics.load(barrier, 0), 1);
  const reopened = await openSessionStore(path);
  await reopened.shutdown();
}

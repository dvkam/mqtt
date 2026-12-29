import assert from 'node:assert/strict';
import { mkdtempDisposableSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { createTcpClient } from 'durable-mqtt';
import { batch, parallel } from 'durable-mqtt/delivery';

// Store each QoS 1 message in a SQLite file, with one transaction for each batch and a sync to disk for each transaction.
// Run against the packed package and a local broker with room for the whole queue. The file goes next to this script,
// because /tmp can be in memory.
const port = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const count = Number(process.env['MQTT_TEST_MESSAGES'] ?? 2000);
const topic = 'bench/batch/' + String(process.pid);
const publisher = await createTcpClient({ host: '127.0.0.1', port, clientId: 'batch-publisher' }).connect();

async function measure(maxItems: number): Promise<void> {
  using directory = mkdtempDisposableSync(join(import.meta.dirname, 'batch-'));
  using database = new DatabaseSync(join(directory.path, 'readings.db'));
  database.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; CREATE TABLE reading (id INTEGER PRIMARY KEY, body BLOB)');
  const insert = database.prepare('INSERT INTO reading (body) VALUES (?)');
  const done = Promise.withResolvers<void>();
  let stored = 0;
  let transactions = 0;
  const receiver = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'batch-receiver',
    receiveMaximum: maxItems * 2,
    delivery: parallel(maxItems * 2),
    onMessage: batch({ maxItems }, (messages) => {
      database.exec('BEGIN');
      for (const { payload } of messages) insert.run(payload);
      database.exec('COMMIT');
      transactions++;
      stored += messages.length;
      if (stored === count) done.resolve();
    }),
    onSessionEnd(event) {
      if (event.kind === 'error') done.reject(event.error);
    },
  }).connect();
  try {
    await receiver.subscribe(topic, { qos: 1 });
    const start = performance.now();
    for (let index = 0; index < count; index += 16)
      await Promise.all(
        Array.from({ length: Math.min(16, count - index) }, async (_, i) =>
          publisher.publish(topic, String(index + i), { qos: 1 }),
        ),
      );
    await done.promise;
    const messagesPerSecond = Math.round((1000 * count) / (performance.now() - start));
    const rows = database.prepare('SELECT CAST(body AS TEXT) AS body FROM reading ORDER BY id').all();
    assert.deepEqual(
      rows.map(({ body }) => body),
      Array.from({ length: count }, (_, index) => String(index)),
    );
    console.log(JSON.stringify({ maxItems, count, transactions, messagesPerSecond }));
  } finally {
    await receiver.disconnect();
  }
}

try {
  for (const maxItems of [1, 16, 64, 256]) await measure(maxItems);
} finally {
  await publisher.disconnect();
}

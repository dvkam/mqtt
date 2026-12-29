import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { createSessionState, createTcpClient } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

// Run from a directory with the tarball installed. Use a disk directory, since tmpdir can be in memory.
const root = process.argv[2];
assert.ok(root !== undefined && root !== '');
const directory = await mkdtemp(join(root, 'mqtt-publish-'));
try {
  const payload = new Uint8Array(150);
  for (const qos of [1, 2] as const)
    for (const count of [1, 32])
      for (const disk of [false, true]) {
        const clientId = 'bench-' + String(process.pid) + '-' + String(qos) + '-' + String(count) + '-' + String(disk);
        await using file = disk ? await openSessionFile(join(directory, clientId)) : undefined;
        const session = await createTcpClient({
          host: '127.0.0.1',
          port: Number(process.env['MQTT_PORT'] ?? 1883),
          clientId,
          sessionState: file ?? createSessionState(),
          cleanStart: false,
          sessionExpiryInterval: 60,
        }).connect();
        try {
          const publish = async () => {
            const batch = [];
            for (let i = 0; i < count; i++) batch.push(session.publish('bench/file', payload, { qos }));
            await Promise.all(batch);
          };
          for (let warmup = 0; warmup < 8; warmup++) await publish();
          const start = performance.now();
          let published = 0;
          do {
            await publish();
            published += count;
          } while (performance.now() - start < 2000);
          const elapsedMs = performance.now() - start;
          console.log(
            JSON.stringify({
              version: process.version,
              qos,
              count,
              disk,
              published,
              elapsedMs,
              rate: (published * 1000) / elapsedMs,
            }),
          );
        } finally {
          await session.disconnect();
        }
      }
} finally {
  await rm(directory, { recursive: true, force: true });
}

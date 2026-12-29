import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { setTimeout } from 'node:timers/promises';
import { openSessionStore } from '../../dist/sessionFile.js';
import { MqttError } from '../../dist/mqttError.js';

// Run after pnpm build. Choose a directory on the disk under test, since the system temporary directory can be in RAM.
const root = process.argv[2];
if (root === undefined) throw new Error('Pass the benchmark directory');
const directory = await mkdtemp(join(root, 'mqtt-commits-'));
try {
  for (const size of [150, 65536, 1048576])
    for (const count of [1, 32]) {
      const store = await openSessionStore(join(directory, String(size) + '-' + String(count)));
      try {
        const lease = store.binding.claim('bench');
        if (lease instanceof MqttError) throw lease;
        lease.resume(
          {
            clientId: 'bench',
            sessionPresent: false,
            sessionExpiryInterval: 60,
            receiveMaximum: 65535,
            maximumQos: 2,
            retainAvailable: true,
            keepAlive: 0,
            serverKeepAlive: 0,
            topicAliasMaximum: 0,
            wildcardSubscriptionAvailable: true,
            subscriptionIdentifiersAvailable: true,
            sharedSubscriptionAvailable: true,
          },
          false,
        );
        const payload = new Uint8Array(size).fill(42);
        const publication = {
          topic: 'bench/data',
          payload,
          payloadBytes: size,
          properties: undefined,
          propertyBytes: 1,
          retain: false,
        };
        for (let id = 1; id <= count; id++) lease.record(publication, id);
        await lease.commit?.();
        const iterations = Math.min(400, Math.max(12, Math.floor((128 * 1024 * 1024) / (count * size))));
        const before = store.batches();
        const delay = monitorEventLoopDelay({ resolution: 1 });
        delay.enable();
        await setTimeout(10);
        const start = performance.now();
        for (let round = 0; round < iterations; round++) {
          // Keep the live set constant. Each batch acknowledges its predecessor and records the next group.
          for (let id = 1; id <= count; id++) {
            lease.settle(id, 0, false);
            lease.record(publication, id);
          }
          await lease.commit?.();
        }
        const elapsed = performance.now() - start;
        await setTimeout(10);
        delay.disable();
        const commits = store.batches() - before;
        if (commits !== iterations) throw new Error('Unexpected batch count');
        console.log(
          JSON.stringify({
            node: process.version,
            size,
            count,
            commits,
            commitsPerSecond: (1000 * commits) / elapsed,
            p99Ms: delay.percentile(99) / 1e6,
            maxMs: delay.max / 1e6,
          }),
        );
        await lease.release();
      } finally {
        await store.shutdown();
      }
    }
} finally {
  await rm(directory, { recursive: true, force: true });
}

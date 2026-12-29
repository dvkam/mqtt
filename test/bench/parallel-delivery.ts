import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { createTcpClient } from 'durable-mqtt';
import { parallel } from 'durable-mqtt/delivery';
import { summarizeLatencies } from '../experiments/latencies.ts';

// Time a slow independent operation on each QoS 1 message while the same receiver keeps pinging.
// Run against the packed package and a local broker with room for the whole queue.
const port = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const count = 128;
const waitMs = 10;
const topic = 'bench/parallel/' + String(process.pid);
const publisher = await createTcpClient({ host: '127.0.0.1', port, clientId: 'parallel-publisher' }).connect();

async function measure(receiveMaximum: number, concurrency: number): Promise<void> {
  const done = Promise.withResolvers<void>();
  let started = 0;
  let completed = 0;
  let peak = 0;
  let stopped = false;
  const receiver = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'parallel-receiver',
    receiveMaximum,
    delivery: parallel(concurrency),
    async onMessage({ payload, qos }) {
      assert.equal(qos, 1);
      assert.equal(payload.toString(), String(started));
      started++;
      peak = Math.max(peak, started - completed);
      await delay(waitMs);
      completed++;
      if (completed === count) done.resolve();
    },
    onSessionEnd(event) {
      if (event.kind === 'error') done.reject(event.error);
    },
  }).connect();
  try {
    await receiver.subscribe(topic, { qos: 1 });
    const samples: number[] = [];
    const start = performance.now();
    const publish = async (): Promise<void> => {
      for (let index = 0; index < count; index += 16)
        await Promise.all(Array.from({ length: 16 }, async (_, i) => publisher.publish(topic, String(index + i), { qos: 1 })));
    };
    const ping = async (): Promise<void> => {
      while (!stopped && completed < count) {
        const before = performance.now();
        await receiver.ping();
        samples.push(performance.now() - before);
        await delay(10);
      }
    };
    const [, end] = await Promise.all([publish(), done.promise.then(() => performance.now()), ping()]);
    const messagesPerSecond = Math.round((1000 * count) / (end - start));
    assert.equal(started, count);
    assert.ok(peak <= concurrency);
    console.log(
      JSON.stringify({ receiveMaximum, concurrency, peak, waitMs, count, messagesPerSecond, pingMs: summarizeLatencies(samples) }),
    );
  } finally {
    stopped = true;
    await receiver.disconnect();
  }
}

try {
  for (const window of [1, 8, 64]) {
    await measure(window, 1);
    if (window > 1) await measure(window, 4);
  }
} finally {
  await publisher.disconnect();
}

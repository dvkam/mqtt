// Bursts of publications in one turn, and single ones, over `durable-mqtt/ws` against a broker. Each publication comes back.
import assert from 'node:assert/strict';
import { Session } from 'node:inspector/promises';
import { createWebSocketClient } from 'durable-mqtt/ws';
import { summarizeLatencies } from '../experiments/latencies.ts';

const url = process.env['MQTT_TEST_WS_URL'];
assert.ok(url !== undefined && url !== '', 'Set MQTT_TEST_WS_URL to the WebSocket listener of a broker');
const publications = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 32_000);
assert.ok(
  Number.isSafeInteger(publications) && publications > 0 && publications % 32 === 0,
  'MQTT_TEST_ITERATIONS must be a positive multiple of 32',
);
const topic = 'bench/websocket/' + process.pid;
const payload = 'twenty byte payload!';
let missing = 0;
let arrived = () => {};
const client = await createWebSocketClient({
  url,
  clientId: 'packed-ws-' + process.pid,
  onMessage() {
    if (--missing === 0) arrived();
  },
}).connect();

async function publish(options: Readonly<{ qos: 0 | 1 }>, burst: number, total: number) {
  const samples: number[] = [];
  const cpu = process.cpuUsage();
  const start = performance.now();
  for (let sent = 0; sent < total; sent += burst) {
    const started = performance.now();
    missing = burst;
    const echoed = new Promise<void>((resolve) => {
      arrived = resolve;
    });
    await Promise.all([echoed, ...Array.from({ length: burst }, async () => client.publish(topic, payload, options))]);
    samples.push(performance.now() - started);
  }
  const elapsed = performance.now() - start;
  const { user, system } = process.cpuUsage(cpu);
  return { perSecond: (total * 1000) / elapsed, cpuMicroseconds: (user + system) / total, ms: summarizeLatencies(samples) };
}

async function sampledBytes(options: Readonly<{ qos: 0 | 1 }>) {
  const session = new Session();
  session.connect();
  await session.post('HeapProfiler.startSampling', {
    samplingInterval: 4096,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
  await publish(options, 32, publications);
  const { profile } = await session.post('HeapProfiler.stopSampling');
  session.disconnect();
  assert.ok('samples' in profile && Array.isArray(profile.samples));
  const samples: readonly unknown[] = profile.samples;
  return (
    samples.reduce((total: number, sample) => {
      assert.ok(typeof sample === 'object' && sample !== null && 'size' in sample && typeof sample.size === 'number');
      return total + sample.size;
    }, 0) / publications
  );
}

try {
  await client.subscribe(topic);
  for (const qos of [0, 1] as const) {
    const options = { qos };
    await publish(options, 32, publications);
    const burst = await publish(options, 32, publications);
    // A version that joins a burst has run the socket's send code far less often by now, so warm the single path up too.
    await publish(options, 1, publications / 2);
    const single = await publish(options, 1, publications / 4);
    const bytes = await sampledBytes(options);
    console.log(JSON.stringify({ node: process.version, qos, publications, burst, single, sampledBytesPerPublication: bytes }));
  }
} finally {
  await client.disconnect();
}

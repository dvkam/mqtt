// Measures what a copy of a decoded binary field costs against the view the decoder returns.
// Run: node test/bench/payload-view.ts
import assert from 'node:assert/strict';
import v8 from 'node:v8';

const packet = Uint8Array.from({ length: 2048 }, (_, index) => index & 255);
let sink = 0;

function median(samples: readonly number[]): number {
  return samples.toSorted((left, right) => left - right)[samples.length >> 1] ?? Number.NaN;
}

const iterations = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 5_000_000);
const results: { bytes: number; form: string; nanoseconds: number; allocatedBytes: number }[] = [];
for (const size of [16, 256, 1024]) {
  const forms = [
    ['view', () => packet.subarray(8, 8 + size)],
    ['copy', () => packet.slice(8, 8 + size)],
  ] as const;
  for (const [form, take] of forms) {
    for (let index = 0; index < 200_000; index++) sink += take().length;
    const times: number[] = [];
    let allocatedBytes = 0;
    for (let round = 0; round < 5; round++) {
      const before = v8.getHeapStatistics().total_allocated_bytes;
      const start = process.hrtime.bigint();
      for (let index = 0; index < iterations; index++) sink += take().length;
      times.push(Number(process.hrtime.bigint() - start) / iterations);
      allocatedBytes = (v8.getHeapStatistics().total_allocated_bytes - before) / iterations;
    }
    results.push({ bytes: size, form, nanoseconds: median(times), allocatedBytes });
  }
}
assert.ok(sink > 0);
process.stdout.write(JSON.stringify({ node: process.version, iterations, results }) + '\n');

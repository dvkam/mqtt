import assert from 'node:assert/strict';
import { Session } from 'node:inspector/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build } from 'esbuild-wasm';
import { chromium } from 'playwright';

const common = {
  absWorkingDir: import.meta.dirname,
  entryPoints: ['workload.mjs'],
  bundle: true,
  target: 'es2022',
};
const outfile = join(import.meta.dirname, 'node_modules', 'comparison.mjs');
await build({ ...common, platform: 'node', format: 'esm', external: ['mqtt-packet', 'u8-mqtt-packet'], outfile });
const local = await import(pathToFileURL(outfile));
const report = local.inspect();
console.log(JSON.stringify({ node: process.version, report }));
const bundle = await build({
  ...common,
  platform: 'browser',
  format: 'iife',
  globalName: 'comparison',
  write: false,
  define: { global: 'globalThis' },
  inject: [join(import.meta.dirname, 'globals.mjs')],
});
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  await page.addScriptTag({ content: bundle.outputFiles[0].text });
  const remote = await page.evaluate(() => comparison.inspect());
  assert.deepEqual(remote, report);
  console.log(JSON.stringify({ chromium: browser.version(), matchesNode: true }));
  if (!process.argv.includes('--check')) {
    const session = new Session();
    session.connect();
    try {
      await measure('node', local.prepare, local.batch, local.hold, (method, options) => session.post(method, options));
    } finally {
      session.disconnect();
    }
    const protocol = await page.context().newCDPSession(page);
    await measure(
      'chromium',
      (row) => page.evaluate((item) => comparison.prepare(item), row),
      (count) => page.evaluate((n) => comparison.batch(n), count),
      (row) => page.evaluate((item) => comparison.hold(item), row),
      (method, options) => protocol.send(method, options),
    );
  }
} finally {
  await browser.close();
}

async function measure(runtime, prepare, batch, hold, send) {
  if (process.argv.includes('--retained')) {
    const count = 8192;
    const memory = async () => {
      await send('HeapProfiler.collectGarbage');
      const { usedSize, backingStorageSize } = await send('Runtime.getHeapUsage');
      assert.ok(Number.isSafeInteger(usedSize) && Number.isSafeInteger(backingStorageSize));
      return usedSize + backingStorageSize;
    };
    for (const row of local.cases()) {
      if (row.task !== 'decode') continue;
      await hold({ ...row, count: 1000 });
      await hold({ ...row, count: 0 });
      const before = await memory();
      await hold({ ...row, count });
      const after = await memory();
      console.log(
        JSON.stringify({
          runtime,
          name: row.name,
          label: row.label,
          count,
          before,
          after,
          retainedBytes: Math.round((after - before) / count),
        }),
      );
      await hold({ ...row, count: 0 });
    }
    return;
  }
  for (const row of local.cases()) {
    const count = row.task === 'adapt' ? 100000 : 10000;
    await prepare(row);
    const times = [];
    for (let i = 0; i < 5; i++) times.push(await batch(count));
    await send('HeapProfiler.startSampling', {
      samplingInterval: 1024,
      includeObjectsCollectedByMajorGC: true,
      includeObjectsCollectedByMinorGC: true,
    });
    await batch(count);
    const { profile } = await send('HeapProfiler.stopSampling');
    const allocated = profile.samples.reduce((sum, sample) => sum + sample.size, 0);
    const median = times.toSorted((a, b) => a - b)[2];
    assert.ok(median > 0);
    console.log(
      JSON.stringify({
        runtime,
        ...row,
        count,
        times,
        perSecond: Math.round((count * 1000) / median),
        sampledBytes: Math.round(allocated / count),
      }),
    );
  }
}

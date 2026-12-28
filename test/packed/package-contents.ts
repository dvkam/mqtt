import assert from 'node:assert/strict';
import { readdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build } from 'vite';

const consumer = process.argv[2];
assert.ok(consumer !== undefined && consumer !== '', 'Expected a directory with the tarball installed');
const root = resolve(consumer);
const dist = resolve(root, 'node_modules/mqtt/dist');

async function bundle(name: string, source: string, node = false) {
  const entry = resolve(root, name + '.mjs');
  writeFileSync(entry, source);
  const output = await build({
    root,
    configFile: false,
    logLevel: 'silent',
    ssr: { noExternal: ['mqtt'] },
    build: { write: false, ...(node ? { ssr: entry } : { lib: { entry, formats: ['es'] } }) },
  });
  const bundles = Array.isArray(output) ? output : [output];
  const [result] = bundles;
  assert.ok(bundles.length === 1 && result && 'output' in result);
  const [chunk] = result.output;
  assert.equal(result.output.length, 1);
  if (!node) {
    assert.deepEqual([...chunk.imports, ...chunk.dynamicImports], []);
    assert.doesNotMatch(chunk.code, /__vite-browser-external|\bBuffer\b|\bnode:/u);
  }
  const file = resolve(root, name + '-bundle.mjs');
  writeFileSync(file, chunk.code);
  return { modules: chunk.moduleIds, url: pathToFileURL(file).href };
}

const tcp = await bundle('tcp', 'export { createTcpClient } from "mqtt";', true);
assert.ok(tcp.modules.some((id) => id.endsWith('/dist/tcpClient.js')));
assert.ok(!tcp.modules.some((id) => id.endsWith('/dist/client.js')));
const loaded: unknown = await import(tcp.url);
assert.ok(typeof loaded === 'object' && loaded !== null && 'createTcpClient' in loaded);
assert.equal(typeof loaded.createTcpClient, 'function');
assert.deepEqual(Object.keys(loaded), ['createTcpClient']);

const unused = await bundle('unused', 'import "mqtt/browser"; export const marker = 1;');
assert.deepEqual(
  unused.modules.filter((id) => id.includes('/node_modules/mqtt/')),
  [],
);
for (const [name, source] of [
  ['bare', 'import "mqtt";'],
  ['named', 'export { createTcpClient } from "mqtt";'],
] as const) {
  const browser = await bundle(name, source);
  await assert.rejects(import(browser.url), { message: 'Import "mqtt/browser" in browser code' });
}
assert.deepEqual(
  readdirSync(dist).filter((file) => file.startsWith('journalFormat.')),
  [],
);
console.log('The packed TCP bundle excludes the legacy client. Browser bundles drop unused imports and reject the Node entry.');

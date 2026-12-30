import assert from 'node:assert/strict';
import { mkdtempDisposableSync, realpathSync, writeFileSync } from 'node:fs';
import { isBuiltin } from 'node:module';
import { resolve } from 'node:path';
import { gzipSync } from 'node:zlib';
import { build, normalizePath, version } from 'vite';

interface Measurement {
  name: string;
  minified: number;
  minifiedLimit: number;
  gzip: number;
  gzipLimit: number;
}

export function sizeReport(rows: readonly Readonly<Measurement>[]) {
  const lines = [
    '### Packed consumer sizes in bytes',
    '',
    '| Entry | Minified | Limit | Gzip | Limit | Result |',
    '| --- | ---: | ---: | ---: | ---: | --- |',
  ];
  let failed = false;
  for (const { name, minified, minifiedLimit, gzip, gzipLimit } of rows) {
    const over = minified > minifiedLimit || gzip > gzipLimit;
    failed ||= over;
    lines.push(`| ${name} | ${minified} | ${minifiedLimit} | ${gzip} | ${gzipLimit} | ${over ? 'Fail' : 'Pass'} |`);
  }
  lines.push('', `Node ${process.version}, Vite ${version}, ES2022, Oxc and gzip level 9.`, '');
  return { failed, markdown: lines.join('\n') };
}

// See docs/bundle-size.md before changing a limit. All clients distinguish handler failures from write failures.
// Only the two applications that reconnect include the retry policy and have room for the login retry option.
const entries = [
  {
    name: 'Browser',
    source:
      'import {createBrowserClient} from "durable-mqtt/browser"; export const open = (url, clientId) => createBrowserClient({url, clientId}).connect();',
    module: 'browserClient.js',
    minifiedLimit: 112_500,
    gzipLimit: 31_800,
  },
  {
    name: 'Browser with parallel delivery',
    source:
      'import {createBrowserClient} from "durable-mqtt/browser"; import {parallel} from "durable-mqtt/delivery"; export const open = (url, clientId, onMessage) => createBrowserClient({url, clientId, onMessage, delivery: parallel(4)}).connect();',
    module: 'delivery.js',
    minifiedLimit: 114_100,
    gzipLimit: 32_250,
  },
  {
    name: 'Browser with batches',
    source:
      'import {createBrowserClient} from "durable-mqtt/browser"; import {batch, parallel} from "durable-mqtt/delivery"; export const open = (url, clientId, store) => createBrowserClient({url, clientId, onMessage: batch({maxItems: 16}, store), delivery: parallel(16)}).connect();',
    module: 'batch.js',
    minifiedLimit: 115_450,
    gzipLimit: 32_675,
  },
  {
    name: 'Browser with requests',
    source:
      'import {createBrowserClient, createReconnectingClient} from "durable-mqtt/browser"; import {createRequester} from "durable-mqtt/request"; export const open = (url, clientId, replyTopic) => createRequester(createReconnectingClient(createBrowserClient, {url, clientId}), {replyTopic});',
    module: 'request.js',
    minifiedLimit: 123_750,
    gzipLimit: 35_450,
  },
  {
    name: 'Browser with SCRAM',
    source:
      'import {createBrowserClient} from "durable-mqtt/browser"; import {scram} from "durable-mqtt/scram"; export const open = (url, clientId, username, password) => createBrowserClient({url, clientId, username, authentication: scram({username, password})}).connect();',
    module: 'scram.js',
    minifiedLimit: 120_050,
    gzipLimit: 34_525,
  },
  {
    name: 'Browser with authentication',
    source:
      'import {createBrowserClient} from "durable-mqtt/browser"; import {enhancedAuthentication} from "durable-mqtt/auth"; export const open = (url, clientId, provider) => createBrowserClient({url, clientId, authentication: enhancedAuthentication(provider)}).connect();',
    module: 'auth.js',
    minifiedLimit: 116_950,
    gzipLimit: 33_200,
  },
  {
    name: 'Reconnecting browser',
    source:
      'import {createBrowserClient, createReconnectingClient} from "durable-mqtt/browser"; export const open = (url, clientId) => createReconnectingClient(createBrowserClient, {url, clientId});',
    module: 'reconnect.js',
    minifiedLimit: 120_950,
    gzipLimit: 34_525,
  },
  {
    name: 'Codec',
    source: 'export {encodePacket, PacketDecoder} from "durable-mqtt/codec";',
    module: 'wireCodec.js',
    minifiedLimit: 27_100,
    gzipLimit: 7_900,
  },
  {
    name: 'Node TCP',
    source: 'export {createTcpClient} from "durable-mqtt";',
    module: 'tcpClient.js',
    node: true,
    minifiedLimit: 112_550,
    gzipLimit: 32_075,
  },
];

async function measure(root: string, entry: Readonly<(typeof entries)[number]>) {
  using directory = mkdtempDisposableSync(resolve(root, 'size-'));
  const input = resolve(directory.path, 'size-entry.mjs');
  writeFileSync(input, entry.source);
  // Vite leaves whitespace in ES libraries. Build each application separately so its size includes all shared code.
  const result = await build({
    root,
    configFile: false,
    envDir: false,
    logLevel: 'silent',
    ssr: { noExternal: true },
    build: {
      write: false,
      target: 'es2022',
      minify: 'oxc',
      ssr: entry.node === true,
      rolldownOptions: { input, preserveEntrySignatures: 'strict', output: { format: 'es' } },
    },
  });
  const bundles = Array.isArray(result) ? result : [result];
  const [bundle] = bundles;
  assert.ok(bundles.length === 1 && bundle && 'output' in bundle);
  const [chunk] = bundle.output;
  assert.equal(bundle.output.length, 1, 'Expected one JavaScript file');
  const { code, imports, dynamicImports, moduleIds } = chunk;
  const dist = normalizePath(resolve(root, 'node_modules/durable-mqtt/dist')) + '/';
  const modules = moduleIds.map(normalizePath);
  assert.ok(modules.includes(dist + entry.module), entry.name + ' must include the packed ' + entry.module);
  assert.equal(modules.includes(dist + 'delivery.js'), entry.module === 'delivery.js' || entry.module === 'batch.js');
  assert.equal(modules.includes(dist + 'batch.js'), entry.module === 'batch.js');
  assert.equal(modules.includes(dist + 'auth.js'), entry.module === 'auth.js' || entry.module === 'scram.js');
  assert.equal(modules.includes(dist + 'scram.js'), entry.module === 'scram.js');
  assert.equal(modules.includes(dist + 'request.js'), entry.module === 'request.js');
  assert.equal(modules.includes(dist + 'reconnect.js'), entry.module === 'reconnect.js' || entry.module === 'request.js');
  assert.deepEqual(dynamicImports, []);
  if (entry.node === true) {
    assert.ok(imports.every(isBuiltin) && imports.includes('node:net'));
  } else {
    assert.deepEqual(imports, []);
    assert.doesNotMatch(code, /__vite-browser-external|\bBuffer\b|\bnode:/u);
  }
  return { ...entry, minified: Buffer.byteLength(code), gzip: gzipSync(code, { level: 9 }).length };
}

if (import.meta.main) {
  const consumer = process.argv[2];
  assert.ok(consumer !== undefined && consumer !== '', 'Expected a directory with the tarball installed');
  const root = realpathSync(consumer);
  const rows = [];
  for (const entry of entries) rows.push(await measure(root, entry));
  const { markdown, failed } = sizeReport(rows);
  console.log(markdown);
  if (failed) process.exitCode = 1;
}

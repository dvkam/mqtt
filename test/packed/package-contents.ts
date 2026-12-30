import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFileSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build, parseSync, Visitor } from 'vite';

const consumer = process.argv[2];
assert.ok(consumer !== undefined && consumer !== '', 'Expected a directory with the tarball installed');
const root = resolve(consumer);
const installed = resolve(root, 'node_modules/durable-mqtt');
const manifest: unknown = JSON.parse(readFileSync(resolve(installed, 'package.json'), 'utf8'));
assert.ok(typeof manifest === 'object' && manifest !== null && 'type' in manifest && 'exports' in manifest);
assert.equal(manifest.type, 'module');
assert.ok('main' in manifest && 'types' in manifest && 'sideEffects' in manifest);
assert.equal(manifest.main, './dist/index.js');
assert.equal(manifest.types, './dist/index.d.ts');
assert.deepEqual(manifest.sideEffects, ['./dist/browserRoot.js']);
const entries = manifest.exports;
assert.ok(typeof entries === 'object' && entries !== null);
const modules = {
  '.': 'index',
  './portable': 'portableClient',
  './auth': 'auth',
  './scram': 'scram',
  './delivery': 'delivery',
  './compact': 'compact',
  './request': 'request',
  './codec': 'codec',
  './browser': 'browser',
  './ws': 'ws',
  './outbox': 'outbox',
  './session-file': 'sessionFileEntry',
};
assert.deepEqual(Object.keys(entries).sort(), Object.keys(modules).sort());
// These need a file, a Node worker thread or the ws package, so a bundler for Cloudflare Workers or React Native has to
// refuse them.
const needsNode = new Set(['./ws', './outbox', './session-file']);
const probe = resolve(root, 'module-identity.mjs');
copyFileSync(new URL('./module-identity.mjs', import.meta.url), probe);
for (const [path, name] of Object.entries(modules)) {
  const conditions: unknown = Reflect.get(entries, path);
  assert.ok(typeof conditions === 'object' && conditions !== null, path);
  // Node matches conditions in order. Object equality alone ignores that order.
  const expected = {
    ...(needsNode.has(path) ? { workerd: null, 'react-native': null } : {}),
    ...(path === '.'
      ? {
          workerd: { types: './dist/workerd.d.ts', default: './dist/workerd.js' },
          // Before `browser`, because Metro selects both conditions when it builds for the web.
          'react-native': { types: './dist/portableClient.d.ts', default: './dist/portableClient.js' },
          browser: './dist/browserRoot.js',
        }
      : {}),
    types: './dist/' + name + '.d.ts',
    default: './dist/' + name + '.js',
  };
  assert.deepEqual(Object.entries(conditions), Object.entries(expected), path);
  const specifier = 'durable-mqtt' + path.slice(1);
  // A fresh process for each order keeps the module cache from hiding a failure on the first load.
  for (const first of ['require', 'import']) execFileSync(process.execPath, [probe, specifier, first], { stdio: 'inherit' });
}

// Each source module ships its JavaScript and its declaration. A source map would name a file in src/ that
// the package does not contain, and Vite warns about every such map.
const expectedFiles = ['LICENSE.md', 'README.md', 'package.json'];
for (const source of readdirSync(resolve(import.meta.dirname, '../../src'), { recursive: true, encoding: 'utf8' })) {
  if (!source.endsWith('.ts') || source.endsWith('.d.ts')) continue;
  const stem = join('dist', source.slice(0, -3));
  expectedFiles.push(stem + '.js', stem + '.d.ts');
}
const files: string[] = [];
for (const entry of readdirSync(installed, { recursive: true, withFileTypes: true })) {
  if (!entry.isDirectory()) files.push(relative(installed, join(entry.parentPath, entry.name)));
}
assert.deepEqual(files.sort(), expectedFiles.sort());

type SyntaxNode = Readonly<{ type: string; name?: unknown; value?: unknown }>;
for (const file of files) {
  if (!file.endsWith('.js')) continue;
  const parsed = parseSync(file, readFileSync(resolve(installed, file), 'utf8'));
  assert.deepEqual(parsed.errors, [], file);
  assert.ok(parsed.module.hasModuleSyntax, file + ' has no ESM syntax');
  new Visitor({
    CallExpression({ callee }: Readonly<{ callee: SyntaxNode }>) {
      if (callee.type === 'Identifier' && callee.name === 'require') assert.fail(file + ' calls require');
    },
    MemberExpression({ object, property }: Readonly<{ object: SyntaxNode; property: SyntaxNode }>) {
      if (object.type !== 'Identifier') return;
      if (object.name === 'exports') assert.fail(file + ' accesses exports');
      if (object.name === 'module' && (property.name === 'exports' || property.value === 'exports'))
        assert.fail(file + ' accesses module.exports');
    },
  }).visit(parsed.program);
}
console.log(
  'The packed client has all ' +
    String(Object.keys(modules).length) +
    ' ESM entries. Each loads once with import and require in either order.',
);

async function bundle(name: string, source: string, node = false) {
  const entry = resolve(root, name + '.mjs');
  writeFileSync(entry, source);
  const output = await build({
    root,
    configFile: false,
    logLevel: 'silent',
    ssr: { noExternal: ['durable-mqtt'] },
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

const tcp = await bundle('tcp', 'export { createTcpClient } from "durable-mqtt";', true);
assert.ok(tcp.modules.some((id) => id.endsWith('/dist/tcpClient.js')));
assert.ok(!tcp.modules.some((id) => id.endsWith('/dist/client.js') || id.endsWith('/dist/delivery.js')));
assert.ok(!tcp.modules.some((id) => /\/dist\/(?:outbox|sessionFile)/u.test(id)));
const loaded: unknown = await import(tcp.url);
assert.ok(typeof loaded === 'object' && loaded !== null && 'createTcpClient' in loaded);
assert.equal(typeof loaded.createTcpClient, 'function');
assert.deepEqual(Object.keys(loaded), ['createTcpClient']);

const unused = await bundle(
  'unused',
  'import "durable-mqtt/browser"; import "durable-mqtt/auth"; import "durable-mqtt/scram"; import "durable-mqtt/delivery"; import "durable-mqtt/compact"; import "durable-mqtt/request"; export const marker = 1;',
);
assert.deepEqual(
  unused.modules.filter((id) => id.includes('/node_modules/durable-mqtt/')),
  [],
);
for (const [name, source] of [
  ['bare', 'import "durable-mqtt";'],
  ['named', 'export { createTcpClient } from "durable-mqtt";'],
] as const) {
  const browser = await bundle(name, source);
  await assert.rejects(import(browser.url), { message: 'Import "durable-mqtt/browser" in browser code' });
}
console.log('The packed TCP bundle excludes the legacy client. Browser bundles drop unused imports and reject the Node entry.');

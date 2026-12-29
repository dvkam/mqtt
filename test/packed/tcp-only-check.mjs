// Run inside a project that installed the packed tarball without `ws`. npm does not install an optional peer dependency,
// so this is what a TCP-only or browser application gets.
import assert from 'node:assert/strict';

/** @param {unknown} error */
const missingWs = (error) =>
  error instanceof Error && 'code' in error && error.code === 'ERR_MODULE_NOT_FOUND' && error.message.includes("'ws'");

await assert.rejects(import('ws'), missingWs, 'ws must not be installed for this check');
for (const path of ['durable-mqtt/dist/index.js', 'durable-mqtt/package.json'])
  await assert.rejects(import(path), { code: 'ERR_PACKAGE_PATH_NOT_EXPORTED' }, path);

const root = await import('durable-mqtt');
assert.equal(typeof root.createTcpClient, 'function');
assert.equal(typeof root.createTransportClient, 'function');
assert.equal('createWebSocketClient' in root, false, 'the root entry must not export the ws client');
for (const entry of ['durable-mqtt/browser', 'durable-mqtt/codec', 'durable-mqtt/session-file']) await import(entry);
const portable = await import('durable-mqtt/portable');
assert.equal(typeof portable.createTransportClient, 'function');
assert.equal('connectPortable' in portable, false, 'durable-mqtt/portable must expose the byte transport');
assert.equal(
  'openBrowserTransport' in (await import('durable-mqtt/browser')),
  false,
  'durable-mqtt/browser must not export openBrowserTransport',
);
assert.equal(typeof (await import('durable-mqtt/browser')).watchPageLifecycle, 'function');
for (const entry of [root, portable, await import('durable-mqtt/codec')])
  assert.equal('watchPageLifecycle' in entry, false, 'only durable-mqtt/browser exports watchPageLifecycle');

await assert.rejects(import('durable-mqtt/ws'), missingWs, 'durable-mqtt/ws must fail to load without ws');
console.log('Without ws installed, every entry but durable-mqtt/ws loads, and durable-mqtt/ws reports the missing ws package.');

import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, statSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { readExample } from './read-example.ts';

const [, , consumer, target] = process.argv;
assert.ok(consumer !== undefined && consumer !== '', 'Expected a consumer with the tarball installed');
assert.ok(target !== undefined && target !== '', 'Expected a new directory for the Electron check');
assert.ok(Number(process.env['MQTT_TEST_PORT']) > 0, 'Expected MQTT_TEST_PORT');
const root = resolve(target);
mkdirSync(root);
writeFileSync(resolve(root, 'package.json'), '{"private":true,"type":"module"}');
const version = '45.8.2';
const tools = { cwd: root, stdio: 'inherit' } as const;
execFileSync(
  'npm',
  ['install', '--ignore-scripts', '--no-audit', '--no-fund', 'electron@' + version, '@electron/asar@4.3.4'],
  tools,
);
execFileSync(process.execPath, ['node_modules/electron/install.js'], tools);

const guide = 'docs/recipes/electron.md';
const app = resolve(root, 'app');
mkdirSync(app);
cpSync(resolve(consumer, 'node_modules/durable-mqtt'), resolve(app, 'node_modules/durable-mqtt'), { recursive: true });
writeFileSync(resolve(app, 'package.json'), '{"name":"mqtt-meter","main":"main.mjs","version":"1.0.0","type":"module"}');
writeFileSync(resolve(app, 'preload.cjs'), readExample(guide, '## Send one reading', 'js'));
writeFileSync(resolve(app, 'meter.mjs'), readExample(guide, '## Own the session in the main process', 'js'));
for (const page of ['index.html', 'other.html']) {
  writeFileSync(resolve(app, page), `<!doctype html><meta http-equiv="Content-Security-Policy" content="default-src 'none'">`);
}
writeFileSync(
  resolve(app, 'main.mjs'),
  `
import assert from 'node:assert/strict';
import { app, powerMonitor } from 'electron';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { createTcpClient } from 'durable-mqtt';
import { openOutbox } from 'durable-mqtt/outbox';
import { openMeter } from './meter.mjs';

app.on('window-all-closed', () => {});
async function check() {
  await app.whenReady();
  assert.ok(app.getAppPath().endsWith('.asar'));
  assert.ok(import.meta.resolve('durable-mqtt').includes('.asar/node_modules/durable-mqtt/'));
  const broker = { host: '127.0.0.1', port: Number(process.env.MQTT_TEST_PORT) };
  const id = randomUUID();
  const messages = [];
  const receiver = await createTcpClient({
    ...broker,
    clientId: 'receiver-' + id,
    onMessage({ payload }) {
      messages.shift().resolve([...payload]);
    },
  }).connect();
  await receiver.subscribe('meters/7/reading', { qos: 1 });

  for (const resumed of [false, true]) {
    const pong = Promise.withResolvers();
    const { window, client, close } = await openMeter({
      ...broker,
      clientId: 'meter-' + id,
      keepAlive: 0,
      username: 'local-user',
      password: 'main-only',
      onDiagnostic(event) {
        if (event.command === 'pingresp') pong.resolve();
      },
    });
    const session = await client.session();
    assert.equal(session.connection.sessionPresent, resumed);
    const run = (code) => window.webContents.executeJavaScript(code);
    assert.equal(await run('typeof process'), 'undefined');
    assert.equal(await run('Object.keys(window.meter).join()'), 'send');
    assert.equal(await run('window.meter.send(new Uint8Array([0]))'), false);
    const reading = Promise.withResolvers();
    messages.push(reading);
    const send = 'window.meter.send(Uint8Array.of(0, 127, 128, 255))';
    assert.equal(await run(send), true);
    assert.deepEqual(await reading.promise, [0, 127, 128, 255]);
    await window.loadURL(new URL('./other.html', import.meta.url).href);
    assert.equal(await run(send), false);
    powerMonitor.emit('resume');
    await pong.promise;
    await close();
    window.destroy();
  }
  await receiver.disconnect();
  const box = await openOutbox(join(app.getPath('userData'), 'meter', 'outbox.db'), { onResults() {} });
  await box.add('meter/test', 'stored');
  assert.equal(box.stats().queued, 1);
  await box.close();
  console.log('Electron check passed', process.versions.electron, process.versions.node);
}

void check().then(() => app.exit(0), (error) => {
  console.error(error);
  app.exit(1);
});
`,
);
execFileSync(resolve(root, 'node_modules/.bin/asar'), ['pack', 'app', 'app.asar'], tools);
// The CI host can deny user namespaces. Only these two local pages run without the Chromium sandbox.
const output = execFileSync(
  resolve(root, 'node_modules/electron/dist/electron'),
  [
    '--ozone-platform=headless',
    '--disable-gpu',
    '--no-sandbox',
    '--user-data-dir=' + resolve(root, 'profile'),
    resolve(root, 'app.asar'),
  ],
  { cwd: root, timeout: 30_000, killSignal: 'SIGKILL', encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] },
);
assert.ok(output.includes('Electron check passed ' + version + ' '), output);
for (const file of ['session.db', 'outbox.db']) {
  assert.ok(statSync(resolve(root, 'profile', 'meter', file)).size > 0, file);
}
console.log(output.trim());

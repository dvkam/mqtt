// The guest installs Electron and MQTT.js in its own package, like the packed Electron check.
import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { readExample } from '../packed/read-example.ts';

const meter = readExample('docs/recipes/electron.md', '## Own the session in the main process', 'js');
const wake = meter.slice(meter.indexOf('  let checking = false;'), meter.indexOf('  async function close()'));
assert.ok(wake.includes('function wake()'));
const fixture = `
import mqtt from 'mqtt';
import { exercise } from './sleep-clients.mjs';
function install(client) {
${wake}
  return wake;
}
function compare(phase) {
  return (url, clientId, connected, log) => {
    const client = mqtt.connect(url, {
      clientId, protocolVersion: 5,
      ...(phase === 'defaults' ? {} : { keepalive: 6, reconnectPeriod: 500, connectTimeout: 3000 }),
    });
    client.on('connect', () => connected());
    for (const kind of ['offline', 'close', 'reconnect', 'error']) client.on(kind, (e) => log(kind, e?.message));
    client.on('packetsend', ({ cmd }) => log('send', cmd));
    return async () => {
      await client.publishAsync('lab/' + clientId, 'after', { qos: 1 });
      await client.endAsync();
    };
  };
}
`;
writeFileSync(
  'index.html',
  `<!doctype html><meta http-equiv="Content-Security-Policy"
  content="default-src 'none'; script-src 'self'; worker-src blob:; connect-src ws://10.0.2.2:*">
<script src="bundle.js"></script>`,
);
writeFileSync(
  'preload.cjs',
  `
const { contextBridge, ipcRenderer } = require('electron');
contextBridge.exposeInMainWorld('bridge', {
  onWake: (fn) => ipcRenderer.on('wake', () => fn()),
  report: (row) => ipcRenderer.send('row', row),
  ready: () => ipcRenderer.send('ready'),
});
`,
);
writeFileSync(
  'renderer.mjs',
  fixture +
    `
import { createBrowserClient, createReconnectingClient, watchPageLifecycle } from 'durable-mqtt/browser';
window.runPage = (phase, ports) => {
  const { onWake, report, ready } = window.bridge;
  report([Date.now(), 'page', document.visibilityState]);
  for (const kind of ['visibilitychange', 'resume', 'freeze']) {
    document.addEventListener(kind, () => report([Date.now(), 'page', kind]));
  }
  function create(host, port, options, policy) {
    const url = 'ws://' + host + ':' + port;
    const client = createReconnectingClient(createBrowserClient, { url, ...options }, policy);
    watchPageLifecycle(client, { onReturn: (e) => report([Date.now(), 'page', e.trigger, e.outcome]) });
    return client;
  }
  return exercise({ phase, role: 'page', ports, create, compare: compare(phase), install, onWake, report, ready });
};
`,
);
writeFileSync(
  'native.mjs',
  fixture +
    `
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { createTcpClient, createReconnectingClient } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';
import { openOutbox } from 'durable-mqtt/outbox';

const phase = process.env.PHASE;
const routes = JSON.parse(readFileSync('/lab/routes.json'));
const report = (row) => appendFileSync('/run/events', JSON.stringify(row) + '\\n');
const ready = (role) => writeFileSync('/run/' + role, phase);
const listeners = [];
function resume(source) {
  report([Date.now(), source, 'wake']);
  for (const listener of listeners) listener();
}

async function start(role) {
  const store = role === 'node' ? undefined : (id, onResults) => {
    const file = '/tmp/' + id + '.db';
    return role === 'box' ? openOutbox(file, { onResults }) : openSessionFile(file);
  };
  const create = (host, port, options, policy) => createReconnectingClient(createTcpClient, { host, port, ...options }, policy);
  return exercise({ phase, role, ports: routes[phase + role], create, compare: compare(phase), store, install, report,
    onWake: (fn) => listeners.push(fn), ready: () => ready(role) });
}

async function electron() {
  const { app, BrowserWindow, ipcMain, powerMonitor } = await import('electron');
  await app.whenReady();
  const window = new BrowserWindow({
    webPreferences: { preload: '/lab/preload.cjs', sandbox: true, contextIsolation: true, nodeIntegration: false },
  });
  powerMonitor.on('suspend', () => report([Date.now(), 'powerMonitor', 'suspend']));
  powerMonitor.on('resume', () => {
    resume('powerMonitor');
    window.webContents.send('wake');
  });
  ipcMain.on('row', (_, row) => report(row));
  ipcMain.on('ready', () => ready('page'));
  await window.loadFile('/lab/index.html');
  const run = 'runPage(' + JSON.stringify(phase) + ',' + JSON.stringify(routes[phase + 'page']) + ')';
  await Promise.all([window.webContents.executeJavaScript(run), start('file'), start('box')]);
  app.exit(0);
}

if (process.versions.electron) {
  void electron().catch((e) => { console.error(e); process.exit(1); });
} else {
  const monitor = spawn('stdbuf', ['-oL', 'dbus-monitor', '--system',
    "type='signal',interface='org.freedesktop.login1.Manager',member='PrepareForSleep'"]);
  createInterface({ input: monitor.stdout }).on('line', (s) => {
    if (s.includes('boolean false')) resume('logind');
  });
  try {
    await start('node');
  } finally {
    monitor.kill();
  }
}
`,
);

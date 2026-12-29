# Keep an MQTT connection in an Electron application

Let the main process own the connection. Reloading a window then leaves the connection, the credentials and any pending acknowledgments in one place. A [utility process](https://www.electronjs.org/docs/latest/api/utility-process) can own the client instead. In that case the main process forwards a small set of commands to that process and tells it when the machine wakes.

Use `durable-mqtt` for TCP or TLS in the main process. For a WebSocket, use [`durable-mqtt/ws`](../../README.md#node-websocket) there with its optional `ws` peer. A renderer that needs its own independent WebSocket can use [`durable-mqtt/browser`](../browser-client.md). Its connection ends with the page. A credential you give that page is available to it.

## Send one reading

Suppose a meter produces a four-byte reading. The page can send one reading to a fixed topic. It cannot change the broker, choose a topic, read credentials or call an arbitrary IPC channel. Keep the page local and set a Content Security Policy that allows only your own scripts. Save this as `preload.cjs` next to `index.html`.

```js
const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('meter', {
  send(bytes) {
    if (!(bytes instanceof Uint8Array) || bytes.length !== 4) return Promise.resolve(false);
    return ipcRenderer.invoke('meter:send', bytes);
  },
});
```

From a script loaded by the page, call `await window.meter.send(Uint8Array.of(0, 127, 128, 255))`. The [context bridge](https://www.electronjs.org/docs/latest/api/context-bridge/) and IPC copy the bytes. A copy can arrive as a `Uint8Array` even if it started as a Node Buffer.

## Own the session in the main process

Save this as `meter.mjs` beside the preload. It checks [which frame sent the message](https://www.electronjs.org/docs/latest/tutorial/security#17-validate-the-sender-of-all-ipc-messages) and checks the value again in the main process. The client uses one [session file](../session-file.md) and one Client Identifier for this meter. It starts connecting as the window opens. A reading sent before the connection is ready returns `false`.

```js
import { app, BrowserWindow, ipcMain, powerMonitor } from 'electron';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

export async function openMeter({ host, port, tls, clientId, username, password, keepAlive, onDiagnostic }) {
  await app.whenReady();
  const directory = join(app.getPath('userData'), 'meter');
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const file = await openSessionFile(join(directory, 'session.db'));
  const client = createReconnectingClient(
    createTcpClient,
    {
      host, port, tls, clientId, username, password, keepAlive, onDiagnostic,
      sessionState: file,
      sessionExpiryInterval: 3600,
    },
    { resume: true },
  );

  let checking = false;
  async function wake() {
    if (checking || client.retryNow() || client.status().state !== 'connected') return;
    checking = true;
    try {
      const session = await client.currentSession();
      await session.ping();
    } catch {
      // The reconnecting client handles a lost connection.
    } finally {
      checking = false;
    }
  }

  async function close() {
    powerMonitor.off('resume', wake);
    ipcMain.removeHandler('meter:send');
    try {
      await client.disconnect();
    } finally {
      await file.close();
    }
  }

  try {
    const window = new BrowserWindow({
      webPreferences: {
        preload: join(import.meta.dirname, 'preload.cjs'),
        sandbox: true,
        contextIsolation: true,
        nodeIntegration: false,
      },
    });
    const page = new URL('./index.html', import.meta.url).href;
    window.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
    window.webContents.on('will-navigate', (event) => event.preventDefault());

    ipcMain.handle('meter:send', async (event, bytes) => {
      const frame = event.senderFrame;
      if (event.sender !== window.webContents || frame !== window.webContents.mainFrame || frame.url !== page) {
        return false;
      }
      if (!(bytes instanceof Uint8Array) || bytes.length !== 4 || client.status().state !== 'connected') return false;
      try {
        const session = await client.currentSession();
        await session.publish('meters/7/reading', bytes, { qos: 1 });
        return true;
      } catch {
        return false;
      }
    });
    powerMonitor.on('resume', wake);
    await window.loadURL(page);
    return { window, client, close };
  } catch (error) {
    await close();
    throw error;
  }
}
```

## Start and stop the application

Read the password from your credential store in the main process. Keep it out of the preload, the page, command-line arguments and logs. Use the same Client Identifier on the next launch. Run only one instance for that identifier and file.

```js
import { app } from 'electron';
import { openMeter } from './meter.mjs';
import { loadPassword } from './credentials.mjs';

async function start() {
  await app.whenReady();
  const meter = await openMeter({
    host: 'broker.example',
    tls: {},
    clientId: 'meter-7',
    username: 'meter-7',
    password: await loadPassword(),
  });
  app.once('before-quit', (event) => {
    event.preventDefault();
    void meter.close().then(() => app.quit(), () => app.exit(1));
  });
}

void start().catch(() => app.exit(1));
```

Supply `loadPassword()` in your own `credentials.mjs`. Start the main module with `void start()` as shown. A top-level `await` that waits for `app.whenReady()` can keep Electron from finishing startup. For a desktop app that stays open after its last window closes, keep the same owner across windows and update the sender check when you create a replacement window.

A result of `true` means the broker accepted the QoS 1 publication. It includes PUBACK 16, which means there were no matching subscribers. A result of `false` can mean invalid input, no connection or an interrupted publish. The last of these can still reach a subscriber after the session resumes. Give each reading an application identifier if you need to repeat it safely. To accept readings while offline, use an [outbox](../outbox.md) in place of the session file. It needs a new file.

## Wake after sleep

On [resume](https://www.electronjs.org/docs/latest/api/power-monitor#event-resume), `wake()` starts a pending retry immediately. An attempt that is already opening keeps its own deadline. A connected session sends PINGREQ. If the ping times out, the session ends and the reconnect policy takes over. A successful ping tells you the broker answered. It cannot recover readings that expired during sleep.

Electron can deliver two notifications for the same wake. The example ignores another one while the first check is running. A notification after PINGRESP can start a new check. During a planned quit, disconnect before closing the session file.

If the renderer owns a WebSocket, the page can stay visible through system sleep. In the [Linux guest](../system-sleep.md), the renderer lost its connection on suspend and scheduled a retry. The retry timer continued after wake. [Page events](../page-lifecycle.md#system-sleep) alone can miss the return.

To skip the rest of that delay, forward the notification from the main process after creating the window.

```js
function forwardWake() {
  if (!window.isDestroyed() && !window.webContents.isDestroyed()) {
    window.webContents.send('mqtt:wake');
  }
}
powerMonitor.on('resume', forwardWake);
window.once('closed', () => powerMonitor.off('resume', forwardWake));
```

In `preload.cjs`, use the [context bridge](https://www.electronjs.org/docs/latest/api/context-bridge) to expose only a callback and a way to remove it. The wrapper keeps the IPC event in the preload.

```js
contextBridge.exposeInMainWorld('mqttPower', {
  onWake(callback) {
    const listener = () => { callback(); };
    ipcRenderer.on('mqtt:wake', listener);
    return () => { ipcRenderer.off('mqtt:wake', listener); };
  },
});
```

In the renderer, define `wake()` and `checking` as in [the main process example](#own-the-session-in-the-main-process), using the renderer's own reconnecting client. Register once and call `stopWatching()` when you dispose of that client.

```js
const stopWatching = window.mqttPower.onWake(wake);
```

## Package the application

Leave `durable-mqtt` external to the main process bundle and ship its installed package with the application. Both file APIs load `dist/sessionFileWorker.js` relative to `dist/sessionFile.js`. A bundle that moves one without the other can connect but fail when it opens a file. The code can live in [`app.asar`](https://www.electronjs.org/docs/latest/tutorial/asar-archives). Keep the databases and SQLite recovery files in a private directory on a local disk under `userData`. The archive is read-only. The databases can contain plain text, including payloads.

[The Linux check](../../test/packed/electron.ts) runs this preload and `meter.mjs` from an archive with [Electron 45.8.2](https://releases.electronjs.org/release/v45.8.2). It uses TCP to a local broker, checks the bytes at a subscriber, reopens the session file, writes to an outbox and emits a resume event to check for PINGRESP. It runs a local test page with the Chromium sandbox disabled. Keep the sandbox enabled in the application. Test a real sleep and wake and the installed build on each system you ship.

[MQTT.js](https://github.com/mqttjs/MQTT.js/blob/v5.18.1/README.md) documents Node and browser transports and [detects an Electron renderer](https://github.com/mqttjs/MQTT.js/blob/v5.18.1/src/lib/is-browser.ts). Its README leaves the IPC boundary and packaging of persistent storage to the application.

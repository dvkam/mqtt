# durable-mqtt

An MQTT 5 client for Node and browsers. It can continue a session after a lost connection, and on Node it can save messages in a file that outlives the process. It is written in TypeScript, uses promises throughout and has no runtime dependency.

The package is a preview and is not on npm yet. [#24](https://github.com/dvkam/mqtt/issues/24) prepares the first release. Until version 1.0, a minor release can change the API.

- **Publish while offline.** [An outbox](https://github.com/dvkam/mqtt/blob/main/docs/outbox.md) saves QoS 1 publications in a SQLite file on Node and sends them when a connection exists. CI kills the process while the outbox sends, restarts the broker and checks that the saved messages arrive.
- **Continue after a crash.** [A session file](https://github.com/dvkam/mqtt/blob/main/docs/session-file.md) lets a new Node process resume the MQTT session with its unfinished QoS 1 and QoS 2 exchanges, as long as the broker kept that session.
- **Acknowledge finished work.** The broker gets the acknowledgment for a QoS 1 or QoS 2 message [after the promise of your handler fulfilled](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md). A handler can also take [batches](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md#batches), or [several can run at once](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md#parallel-delivery).
- **Know what happened.** At QoS 1 and QoS 2, `publish()` returns the answer of the broker. After a lost connection, [the client lists the publications](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md) that have no final answer. MQTT gives no answer at QoS 0.
- **Bounded memory.** Publications that wait have [a limit in messages and in bytes](https://github.com/dvkam/mqtt/blob/main/docs/memory-limits.md), and the other queues of the client have limits too. By default the client accepts 32 pending publications and rejects the next one. Pass `wait: true` to `publish()` to wait for a place instead. [Handle every rejection](https://github.com/dvkam/mqtt/blob/main/docs/publishing.md#handle-every-rejection), because Node by default ends a process that ignores one.
- **Requests and logins.** [Send a request and await the answer](https://github.com/dvkam/mqtt/blob/main/docs/request-response.md), [log in with SCRAM](https://github.com/dvkam/mqtt/blob/main/docs/authentication.md#log-in-with-scram) and renew credentials on an open connection.
- **Small.** A browser application that reconnects takes 121 KB minified and 35 KB with gzip. The same application takes 338 KB and 100 KB with MQTT.js 5.18.1. [Bundle sizes](https://github.com/dvkam/mqtt/blob/main/docs/bundle-size.md)

Use [MQTT.js](https://github.com/mqttjs/MQTT.js) if your broker speaks only MQTT 3.1.1 or if you need callbacks or a mini program platform. [Moving from MQTT.js](https://github.com/dvkam/mqtt/blob/main/docs/migrate-from-mqttjs.md) compares the two clients and shows the same work in both.

You need Node 24.24.0 or later in the 24.x line, Node 26.13.0 or later in the 26.x line, or Chrome 119, Firefox 124, Safari 17.4 or a later version of these browsers. CI also runs the installed package in one version of Bun, one of Deno and one of the [Cloudflare Workers](https://github.com/dvkam/mqtt/blob/main/docs/recipes/cloudflare-workers.md) runtime. [Supported platforms](https://github.com/dvkam/mqtt/blob/main/docs/support.md)

In CommonJS, use `const { createTcpClient } = require('durable-mqtt')`. All supported Node versions can load the same ES module with `require()` and `import`.

## Try the preview

To try a publish and a subscription without a broker, run the [playground](https://github.com/dvkam/mqtt/blob/main/playground/README.md#run-it) in scripted mode. For your own project, use the tarball below. The [public API reference](https://github.com/dvkam/mqtt/blob/main/docs/public-types.md#public-exports) lists the imports and types for each platform.

Use the downloadable `mqtt-tarball` artifact from a successful [CI run](https://github.com/dvkam/mqtt/actions), or build and pack this checkout. Install that tarball into a separate project.

```sh
pnpm install --frozen-lockfile
pnpm build
pnpm pack --pack-destination ./artifacts
```

If you downloaded the CI artifact, unzip it first. In a separate directory, create an ESM project and install the tarball. Replace the path below with the path to your `.tgz` file.

```sh
npm init -y
npm pkg set type=module
npm install /absolute/path/to/artifacts/durable-mqtt-0.1.0.tgz
```

## Node TCP

Start a local MQTT 5 broker first. Save this as `echo.mjs` and run `node echo.mjs` in the project where you installed the tarball. A successful run prints `Received an echo on example/echo`. [Local broker setup](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md)

```js
import { createTcpClient } from 'durable-mqtt';

const topic = 'example/echo';
let receive;
const client = await createTcpClient({
  host: process.env.MQTT_HOST ?? '127.0.0.1',
  port: Number(process.env.MQTT_PORT ?? 1883),
  clientId: 'readme-node',
  onMessage(message) {
    if (message.topic === topic && message.payload.toString() === 'hello') receive?.();
  },
}).connect().catch(() => {
  throw new Error('MQTT connection failed. Check the broker host, port, and access.');
});

let timer;
try {
  await client.subscribe(topic);
  const echo = new Promise((resolve, reject) => {
    receive = resolve;
    timer = setTimeout(() => reject(new Error('MQTT echo timed out')), 5000);
  });
  await Promise.all([echo, client.publish(topic, 'hello')]);
} finally {
  clearTimeout(timer);
  await client.disconnect();
}
console.log('Received an echo on example/echo');
```

`subscribe()` also accepts an `onMessage` handler for one filter. [Handlers for one subscription](https://github.com/dvkam/mqtt/blob/main/docs/subscription-handlers.md)

`createTcpClient` opens no connection. The first `connect()` starts one attempt, and later calls return its promise. Create a new client to try again, or use [`createReconnectingClient`](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md), which does that for you. [First connection and recovery](https://github.com/dvkam/mqtt/blob/main/docs/recipes/first-connection.md)

Pass `username` and `password` for a broker that requires them, and use [TLS](https://github.com/dvkam/mqtt/blob/main/docs/tcp-tls.md) outside a local test. An incoming packet may take 1 MiB. Set `maxPacketBytes` for larger ones. [Limits for received packets](https://github.com/dvkam/mqtt/blob/main/docs/receive-limits.md)

## Keep messages when the process stops

`add` returns after the SQLite transaction with the message committed. This works without a connection. Save this as `outbox.mjs` and run `node outbox.mjs` in the same project. It saves a reading every second, prints the result of each one and stops with Ctrl+C. Stop the broker or kill the process in between. The next run sends the readings that are left in the file.

```js
import { once } from 'node:events';
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { openOutbox } from 'durable-mqtt/outbox';

const box = await openOutbox('./meter-7.db', {
  onResults(results) {
    for (const result of results) console.log(result.id, result.kind);
  },
});
const client = createReconnectingClient(
  createTcpClient,
  {
    host: process.env.MQTT_HOST ?? '127.0.0.1',
    port: Number(process.env.MQTT_PORT ?? 1883),
    clientId: 'meter-7',
    // A new file starts a new session, even if the broker still has an old one for this identifier.
    cleanStart: box.clientId === undefined,
    sessionState: box,
    sessionExpiryInterval: 3600,
  },
  {
    resume: true,
    onReconnect(event) {
      if (event.kind === 'stopped' && event.reason !== 'disconnect') console.error('Sending stopped:', event.error.message);
    },
  },
);
const timer = setInterval(() => {
  const reading = JSON.stringify({ at: Date.now(), value: 18.4 });
  box.add('meter/7', reading).then(({ id }) => console.log(id, 'saved'), console.error);
}, 1000);

await once(process, 'SIGINT');
clearInterval(timer);
await client.disconnect();
await box.close();
```

The file holds up to 10,000 messages by default, which is less than three hours of these readings. A full outbox rejects `add`. Set `maxItems` and `maxBytes` for the longest outage you expect.

[The outbox guide](https://github.com/dvkam/mqtt/blob/main/docs/outbox.md) explains results, limits and when a message can arrive twice. [Build a reliable service](https://github.com/dvkam/mqtt/blob/main/docs/recipes/reliable-service.md) puts an outbox, a session file, commands with answers and a planned stop in one program.

## Browser WebSocket

The broker must expose an MQTT WebSocket endpoint. The local configuration uses `ws://127.0.0.1:18884/mqtt` with an HTTP development page. Use `wss://` when the page is served over HTTPS. Browser TLS trust, client certificates and proxy settings belong to the browser. [Local broker setup](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md)

In the project where you installed the tarball, run `npm install -D vite`. Save the example as `echo.ts` and create an `index.html` containing `<script type="module" src="/echo.ts"></script>`. Run `npx vite` and open its local URL. The browser console prints `Received an echo on example/echo`.

```ts
import { createBrowserClient } from 'durable-mqtt/browser';

const topic = 'example/echo';
let receive: (() => void) | undefined;
const text = new TextDecoder();
const client = await createBrowserClient({
  url: 'ws://127.0.0.1:18884/mqtt',
  clientId: 'readme-browser',
  onMessage(message) {
    if (message.topic === topic && text.decode(message.payload) === 'hello') receive?.();
  },
}).connect().catch(() => {
  throw new Error('MQTT connection failed. Check the broker WebSocket URL and access.');
});

let timer: ReturnType<typeof setTimeout> | undefined;
try {
  await client.subscribe(topic);
  const echo = new Promise<void>((resolve, reject) => {
    receive = resolve;
    timer = setTimeout(() => reject(new Error('MQTT echo timed out')), 5000);
  });
  await Promise.all([echo, client.publish(topic, 'hello')]);
} finally {
  clearTimeout(timer);
  await client.disconnect();
}
console.log('Received an echo on example/echo');
```

[The browser guide](https://github.com/dvkam/mqtt/blob/main/docs/browser-client.md) lists the options and limits. [`watchPageLifecycle`](https://github.com/dvkam/mqtt/blob/main/docs/page-lifecycle.md) checks the connection when a hidden or frozen page comes back.

## Node WebSocket

Run `npm install ws@^8.23.4` in the project where you installed the tarball. Without this optional peer, importing `durable-mqtt/ws` fails with `ERR_MODULE_NOT_FOUND`. The other entry points work without it.

Save this as `echo-ws.mjs`. With the same [local broker](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md) running, `node echo-ws.mjs` prints `Received an echo on example/echo`. Use the WebSocket listener on port 18884. The TCP listener on 1883 cannot accept a WebSocket upgrade.

```js
import { createWebSocketClient } from 'durable-mqtt/ws';

const topic = 'example/echo';
const echo = Promise.withResolvers();
const client = await createWebSocketClient({
  url: 'ws://127.0.0.1:18884/mqtt',
  clientId: 'readme-ws',
  onMessage(message) {
    if (message.topic === topic && message.payload.toString() === 'hello') echo.resolve();
  },
}).connect();

let timer;
try {
  await client.subscribe(topic);
  timer = setTimeout(() => echo.reject(new Error('MQTT echo timed out')), 5000);
  await Promise.all([echo.promise, client.publish(topic, 'hello')]);
} finally {
  clearTimeout(timer);
  await client.disconnect();
}
console.log('Received an echo on example/echo');
```

For WSS, pass TLS settings under `tls`, for example `tls: { ca }`. See [certificates](https://github.com/dvkam/mqtt/blob/main/docs/tcp-tls.md) and [proxies](https://github.com/dvkam/mqtt/blob/main/docs/tcp-tls.md#connect-through-an-http-proxy).

An incoming MQTT packet may take 1 MiB, and one WebSocket message twice that. Set `maxPacketBytes` and `maxWebSocketMessageBytes` to change the limits. [Limits for received packets](https://github.com/dvkam/mqtt/blob/main/docs/receive-limits.md)

## TypeScript

For a Node project, run `npm install -D typescript @types/node`. Use TypeScript 7.0.2 or later. Include `"node"` in `compilerOptions.types` in your `tsconfig.json`. Keep any other entries your project uses. Without the Node types, TypeScript 7 reports missing names such as `Buffer` and `node:tls`.

```json
{
  "compilerOptions": {
    "module": "NodeNext",
    "target": "ES2025",
    "types": ["node"]
  }
}
```

Copy [sample.ts](https://github.com/dvkam/mqtt/blob/main/sample/sample.ts) into this project. With the [local broker](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md) running, use `npx tsc --noEmit` to check the types and `node sample.ts` to run it. After the echo and a ping it prints `Received an echo on example/echo`.

Browser projects can use `durable-mqtt/browser` with the DOM library and no Node types. Bundlers that select the `browser` condition for `durable-mqtt` get an error at import time directing them to `durable-mqtt/browser`.

## Guides

[llms.txt](https://github.com/dvkam/mqtt/blob/main/llms.txt) lists every guide in plain text for people and coding agents. These answer the questions that come up first.

| Question | Guide |
| --- | --- |
| Which options exist, and what are their defaults? | [Options](https://github.com/dvkam/mqtt/blob/main/docs/options.md) |
| What does an error mean, and is the session still usable? | [Error codes](https://github.com/dvkam/mqtt/blob/main/docs/errors.md) |
| What happens when the connection drops? | [Reconnecting](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md) |
| How do I publish at QoS 0, 1 or 2, retained or with properties? | [Publishing](https://github.com/dvkam/mqtt/blob/main/docs/publishing.md) |
| Which messages can arrive twice? | [Delivery at QoS 1](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md), [QoS 2](https://github.com/dvkam/mqtt/blob/main/docs/qos2.md) |
| How long does a call wait? | [Deadlines](https://github.com/dvkam/mqtt/blob/main/docs/deadlines.md) |
| Which rules of MQTT 5 does the client follow, and what is left out? | [Profile and requirements](https://github.com/dvkam/mqtt/blob/main/docs/mqtt5-profile.md) |
| How do I connect from React Native? | [Connect from React Native](https://github.com/dvkam/mqtt/blob/main/docs/recipes/react-native.md) |
| Where should an Electron app keep the connection? | [Electron main process and preload](https://github.com/dvkam/mqtt/blob/main/docs/recipes/electron.md) |
| How do I test without a broker, or use another transport? | [Custom transports](https://github.com/dvkam/mqtt/blob/main/docs/recipes/using-custom-transports.md) |
| How fast is it? | [Comparison with other clients](https://github.com/dvkam/mqtt/blob/main/docs/client-comparison.md) |

## Entry points

| Import | Purpose |
| --- | --- |
| `durable-mqtt` | TCP and TLS client for Node and Cloudflare Workers, and the reconnecting client. In React Native it is `durable-mqtt/portable`. |
| `durable-mqtt/ws` | WebSocket client for Node. Needs the package `ws` |
| `durable-mqtt/browser` | WebSocket client for browsers and workers |
| `durable-mqtt/outbox` | [Store QoS 1 publications in a file](https://github.com/dvkam/mqtt/blob/main/docs/outbox.md), Node |
| `durable-mqtt/session-file` | [Resume a session after a restart](https://github.com/dvkam/mqtt/blob/main/docs/session-file.md), Node |
| `durable-mqtt/delivery` | [Parallel handlers and batches](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md#parallel-delivery) |
| `durable-mqtt/request` | [Requests and answers](https://github.com/dvkam/mqtt/blob/main/docs/request-response.md) |
| `durable-mqtt/scram` | [SCRAM login](https://github.com/dvkam/mqtt/blob/main/docs/authentication.md#log-in-with-scram) |
| `durable-mqtt/auth` | [Your own enhanced authentication](https://github.com/dvkam/mqtt/blob/main/docs/authentication.md) |
| `durable-mqtt/portable` | [Client over your own byte transport](https://github.com/dvkam/mqtt/blob/main/docs/byte-transport.md) |
| `durable-mqtt/codec` | [Encoder and incremental decoder for MQTT 5 packets](https://github.com/dvkam/mqtt/blob/main/docs/codec.md) |

There is no `connect()` export. [Public types](https://github.com/dvkam/mqtt/blob/main/docs/public-types.md) lists every export, and [the design decisions](https://github.com/dvkam/mqtt/blob/main/engineering/design-decisions.md) give the reasons for the API.

## Development and evidence

Read the [contribution guide](https://github.com/dvkam/mqtt/blob/main/.github/contributing.md) for local checks and the [CI workflow](https://github.com/dvkam/mqtt/blob/main/.github/workflows/ci.yml) for the platform, packed-consumer and browser jobs. The [capability map](https://github.com/dvkam/mqtt/blob/main/docs/packed-broker.md#capability-map) lists the checks against Mosquitto, EMQX and scripted peers.

The [model notes](https://github.com/dvkam/mqtt/blob/main/verification/README.md) describe bounded lifecycle models and their limits. Models supplement regression and integration tests; they do not prove the entire implementation correct.

The [measurement index](https://github.com/dvkam/mqtt/blob/main/docs/measurements.md) links workloads, individual observations, environments and reproduction commands. The [engineering notes](https://github.com/dvkam/mqtt/blob/main/engineering/README.md) keep earlier experiments and the details behind the guides.

The [playground](https://github.com/dvkam/mqtt/blob/main/playground/README.md) runs the browser client in a page against a scripted broker or a local Mosquitto.

## Credits

David Kaminski maintains this fork of [mqttjs-v5](https://github.com/mqttjs/mqttjs-v5). It builds on the work of the mqttjs-v5 and MQTT.js contributors and Adam Rudd. The source headers and license retain the original notices. [mqttjs-v5 contributors](https://github.com/mqttjs/mqttjs-v5/graphs/contributors) · [MQTT.js contributors](https://github.com/mqttjs/MQTT.js/graphs/contributors) · [License](LICENSE.md)

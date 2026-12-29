# MQTT 5 client rewrite

This fork of [mqttjs-v5](https://github.com/mqttjs/mqttjs-v5) explores a TypeScript-first MQTT 5 client for new Node and browser applications. It builds on work from [MQTT.js](https://github.com/mqttjs/MQTT.js). The current preview supports a small, tested protocol profile; it is not yet a full MQTT.js replacement. [Moving from MQTT.js](https://github.com/dvkam/mqtt/blob/main/docs/migrate-from-mqttjs.md) compares the two and shows the same work in both.

The package is ESM only. Use Node 24.24.0 or later in the 24.x line, or Node 26.13.0 or later in the 26.x line. CI tests both minimums. Development uses the exact Node version in [.node-version](https://github.com/dvkam/mqtt/blob/main/.node-version) and the pnpm version in [package.json](package.json).

## Try the preview

To try a publish and a subscription without a broker, run the [playground](https://github.com/dvkam/mqtt/blob/main/playground/README.md#run-it) in scripted mode. For your own project, use the tarball below. The [public API reference](https://github.com/dvkam/mqtt/blob/main/docs/public-types.md#public-exports) lists the imports and types for each platform.

Use the downloadable `mqtt-tarball` artifact from a successful [CI run](https://github.com/dvkam/mqtt/actions), or build and pack this checkout. Install that tarball into a separate project. The current package name is `mqtt`; installing `mqtt` from the public registry does not install this fork. The publishing name and canary process remain under [#24](https://github.com/dvkam/mqtt/issues/24).

```sh
pnpm install --frozen-lockfile
pnpm build
pnpm pack --pack-destination ./artifacts
```

If you downloaded the CI artifact, unzip it first. In a separate directory, create an ESM project and install the tarball. Replace the path below with the path to your `.tgz` file.

```sh
npm init -y
npm pkg set type=module
npm install /absolute/path/to/artifacts/mqtt-0.1.0.tgz
```

npm can flag [GHSA-hg78-c92r-hvwr](https://github.com/advisories/GHSA-hg78-c92r-hvwr) because the preview identifies itself as `mqtt@0.1.0`, within the advisory's range of `mqtt` versions through 0.3.13. The advisory describes a crash in the old MQTT.js parser, which this tarball does not include.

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

Browser projects can use `mqtt/browser` with the DOM library and no Node types. Bundlers that select the `browser` condition for `mqtt` get an error at import time directing them to `mqtt/browser`.

## Node TCP

Start a local MQTT 5 broker first. Save this as `echo.mjs` and run `node echo.mjs` in the project where you installed the tarball. A successful run prints `Received an echo on example/echo`. [Local broker setup](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md)

```js
import { createTcpClient } from 'mqtt';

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

The TypeScript sample uses the same installed import. Construction performs no I/O. The first `connect()` starts one attempt and later calls return its promise. Create a new factory to retry. Pass `username` and `password` for a broker that requires them. `password` is a string, sent as UTF-8, or a `Uint8Array`. [TypeScript sample](https://github.com/dvkam/mqtt/blob/main/sample/sample.ts) · [First connection and recovery](https://github.com/dvkam/mqtt/blob/main/docs/recipes/first-connection.md)

For a private certificate authority, follow the [TCP TLS example](https://github.com/dvkam/mqtt/blob/main/docs/tcp-tls.md#trust-a-private-ca). Use TLS before sending credentials outside a local test.

TCP now defaults to a 1 MiB incoming packet limit. The [packet-input guide](https://github.com/dvkam/mqtt/blob/main/docs/tcp-packet-input.md) defines configuration, compact Buffer ownership, EOF and failure behavior. Larger incoming packets need an explicit limit.

## Node WebSocket

Run `npm install ws@^8.23.4` in the project where you installed the tarball. Without this optional peer, importing `mqtt/ws` fails with `ERR_MODULE_NOT_FOUND`. The other entry points work without it.

Save this as `echo-ws.mjs`. With the same [local broker](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md) running, `node echo-ws.mjs` prints `Received an echo on example/echo`. Use the WebSocket listener on port 18884. The TCP listener on 1883 cannot accept a WebSocket upgrade.

```js
import { createWebSocketClient } from 'mqtt/ws';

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

For WSS, pass TLS settings under `tls`, for example `tls: { ca }`. See [certificates](https://github.com/dvkam/mqtt/blob/main/docs/tcp-tls.md) and [proxy settings](https://github.com/dvkam/mqtt/blob/main/docs/websocket-comparison.md).

Node WS/WSS also defaults to a 1 MiB incoming MQTT packet limit. Set `maxPacketBytes` independently of the WebSocket-message limit. The [packet-input guide](https://github.com/dvkam/mqtt/blob/main/docs/websocket-packet-input.md) covers fragmented input, compact Buffer ownership and failure outcomes.

Both WebSocket clients default to a message limit of twice the MQTT packet limit. With the default 1 MiB packet limit, this allows up to 2 MiB per incoming WebSocket message. Set `maxWebSocketMessageBytes` to an integer from 1 through 2,147,483,647 to change it. This includes coalesced MQTT packets in that message. The Node adapter enforces the limit through ws; the browser checks after native assembly. Each client also has a separate MQTT packet limit.

Both Node factories accept an optional signal for the connection attempt and active session. During an active session, abort rejects pending publish, subscribe and ping calls with the original Error reason, or an AbortError for a non-Error reason, and starts native teardown. Immediate later work is rejected too. Existing closing checks and established active-session failures keep precedence. Normal closure releases the signal listener. To cancel one waiting publication, pass its own signal to `publish()` instead.

## Browser WebSocket

The broker must expose an MQTT WebSocket endpoint. The local configuration uses `ws://127.0.0.1:18884/mqtt` with an HTTP development page. Use `wss://` when the page is served over HTTPS. Browser TLS trust, client certificates and proxy settings belong to the browser. [Local broker setup](https://github.com/dvkam/mqtt/blob/main/docs/running-the-sample.md)

In the project where you installed the tarball, run `npm install -D vite`. Save the example as `echo.ts` and create an `index.html` containing `<script type="module" src="/echo.ts"></script>`. Run `npx vite` and open its local URL. The browser console prints `Received an echo on example/echo`.

```ts
import { createBrowserClient } from 'mqtt/browser';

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

See the [browser client profile](https://github.com/dvkam/mqtt/blob/main/docs/browser-client.md) and the [byte transport core](https://github.com/dvkam/mqtt/blob/main/docs/byte-transport.md) before using the preview against a broker.

## After the first connection

- [Restart the local broker](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md#try-a-reconnect) and see the client restore its subscription.
- [Adapt a Node stream](https://github.com/dvkam/mqtt/blob/main/docs/recipes/using-custom-transports.md) to the public byte transport.
- [Test a publication without a broker](https://github.com/dvkam/mqtt/blob/main/docs/recipes/using-custom-transports.md#test-without-a-broker) with an in-memory transport.
- [Recover from a failure](https://github.com/dvkam/mqtt/blob/main/docs/recipes/first-connection.md) without repeating a publication whose outcome is unknown.

## Supported profile and limits

[Supported platforms](https://github.com/dvkam/mqtt/blob/main/docs/support.md) lists the versions of Node, browsers, brokers and tools that CI checks, and what works in Bun, Deno and workers. The [changelog](https://github.com/dvkam/mqtt/blob/main/CHANGELOG.md) lists what each release changes.

The [implemented MQTT 5 profile and requirements ledger](https://github.com/dvkam/mqtt/blob/main/docs/mqtt5-profile.md) lists supported transports, options, error responses, pre-CONNACK and MQTT 3.1.1 refusal matrices, and clause-by-clause test owners.

The [deadline guide](https://github.com/dvkam/mqtt/blob/main/docs/deadlines.md) describes the three time limits: `connectTimeoutMs` for a connection attempt, `timeoutMs` for each operation and `handlerTimeoutMs` for a message handler.

The [outgoing admission guide](https://github.com/dvkam/mqtt/blob/main/docs/outgoing-admission.md) defines publication count and wire-byte limits. Defaults allow 32 pending publications within 1 MiB. Capacity rejection occurs before sending and leaves the session usable. The [memory limits](https://github.com/dvkam/mqtt/blob/main/docs/memory-limits.md) page lists every limit for outgoing and incoming data.

At QoS 1 and 2, `await session.publish(...)` returns [the broker's answer](https://github.com/dvkam/mqtt/blob/main/docs/publishing.md#the-brokers-answer). A `reasonCode` of `0x10` means the broker accepted the message and found no matching subscribers. QoS 0 returns no value.

Pass `{ qos: 1 }` to publish with broker acknowledgment. The [QoS 1 publishing guide](https://github.com/dvkam/mqtt/blob/main/docs/qos1-publish.md) explains quota, shared identifiers and cancellation. To receive at QoS 1 or QoS 2, set `onMessage` and request that QoS when subscribing. The client acknowledges a message after the handler's promise fulfilled. See the [delivery guide](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md) for the callback contract. Pass `{ qos: 2 }` to publish through PUBREC, PUBREL and PUBCOMP. The [QoS 2 guide](https://github.com/dvkam/mqtt/blob/main/docs/qos2.md) describes both directions.

Set `will` to register a message for the broker to publish if the connection is interrupted. Use `disconnect({ reasonCode: 4 })` to request that Will on a deliberate shutdown. [Will messages](https://github.com/dvkam/mqtt/blob/main/docs/will-message.md)

The [concurrent subscription guide](https://github.com/dvkam/mqtt/blob/main/docs/concurrent-subscriptions.md) defines independent packet-ID correlation and count/encoded-byte admission. Defaults permit 32 pending subscriptions within 1 MiB. Subscriptions can complete in a different order while ping remains independent.

The [native write reserve](https://github.com/dvkam/mqtt/blob/main/docs/native-write-reserve.md) checks observed queued bytes before each application send and preserves control admission room. TCP and WS/WSS default to a 1 MiB total with a 128 KiB control reserve. These settings preserve wire order and do not give control packets priority over queued data.

- The supported clients open MQTT 5 sessions with a Keep Alive of 60 seconds and a clean session by default, except with a [session file](https://github.com/dvkam/mqtt/blob/main/docs/session-file.md). `cleanStart: false` with a `sessionExpiryInterval` and a `sessionState` resumes the broker session that the state holds. [Reconnecting](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md#resuming-the-session) They support ordinary QoS 0, 1 and 2 subscriptions, text and byte publishing at each QoS with retain and the MQTT 5 PUBLISH properties, received binary payloads, explicit ping and graceful disconnect. [Publishing](https://github.com/dvkam/mqtt/blob/main/docs/publishing.md)
- `keepAlive` sets the Keep Alive in seconds, and 0 turns automatic pings off. A Server Keep Alive in CONNACK replaces it. The client sends a ping before three quarters of the interval passed without a write. [Keep Alive](https://github.com/dvkam/mqtt/blob/main/docs/deadlines.md#keep-alive) Manual and automatic pings share one PINGRESP exchange. A failed ping retires the connection because a later PINGRESP cannot identify which request it answers.
- `receiveMaximum` sets how many QoS 1 and QoS 2 messages the broker may send before the client acknowledged them. The default is 16. The waiting messages can take that many times `maxPacketBytes` of memory. Handlers run one at a time by default. To run up to four deliveries together, import `parallel` from `mqtt/delivery` and set [`delivery: parallel(4)`](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md#parallel-delivery). The client still sends acknowledgments in arrival order. [Choosing a Receive Maximum](https://github.com/dvkam/mqtt/blob/main/docs/qos1-receive.md#choosing-a-receive-maximum)
- Session rejections are `MqttError` values with a stable `code` and a `fatal` flag. MQTT reason codes are in `reasonCode`. The [error code guide](https://github.com/dvkam/mqtt/blob/main/docs/errors.md) lists each code.
- Any operation timeout retires the session and starts forced cleanup. Later work cannot send. Already-admitted QoS 0 bytes may still reach the broker; a timeout does not prove non-delivery. The deadline guide explains custom transport cleanup requirements.
- Successful QoS 0 publication reports local send completion or admission according to the adapter. It does not prove broker receipt or durable storage.
- Publishing rejects empty topic names, wildcards, null characters, unpaired surrogates and names exceeding 65,535 UTF-8 bytes before sending. Rejection leaves an active session usable. Set `outboundTopicAliasMaximum` to opt in to automatic [outbound Topic Aliases](https://github.com/dvkam/mqtt/blob/main/docs/outbound-topic-aliases.md) without changing publish calls.
- Set `inboundTopicAliasMaximum` to opt in to [inbound Topic Aliases](https://github.com/dvkam/mqtt/blob/main/docs/inbound-publication-validation.md) from brokers that send them. Received messages still carry full topics.
- The browser transport has a write budget and the browser codec has a separate packet allocation limit. These are not a bound on every retained application object or an offline message queue.
- [Reconnecting](https://github.com/dvkam/mqtt/blob/main/docs/reconnect.md) opens a new connection after a failure and reports QoS 1 and QoS 2 publications with an unknown outcome. With `resume`, it resumes the MQTT session and continues each unfinished QoS 1 and QoS 2 exchange with its Packet Identifier. Otherwise it makes the subscriptions again. In a browser, [`watchPageLifecycle`](https://github.com/dvkam/mqtt/blob/main/docs/page-lifecycle.md) checks the connection when the page comes back from hiding, a freeze or the back-forward cache.
- On Node, `openSessionFile` keeps QoS 1 and QoS 2 exchanges across process restarts. Use [mqtt/auth](https://github.com/dvkam/mqtt/blob/main/docs/authentication.md) to answer challenges, verify the broker and renew credentials on an open connection. The [codec profile](https://github.com/dvkam/mqtt/blob/main/docs/codec.md) lists accepted packets and properties.
- The package has no `connect()` export. Create a client with `createTcpClient`, `createWebSocketClient` or `createBrowserClient`. The MQTT.js-style client that earlier previews kept for baseline comparisons was removed in #170.

## Entry points

| Import           | Purpose                                                           |
| ---------------- | ----------------------------------------------------------------- |
| `mqtt`           | Node TCP client factory                                           |
| `mqtt/ws`        | Node WS/WSS client factory, which needs the optional peer `ws`    |
| `mqtt/browser`   | Browser MQTT client                                               |
| `mqtt/codec`     | Portable `Uint8Array` encoder and incremental decoder             |
| `mqtt/outbox` | [Store QoS 1 publications offline on Node](https://github.com/dvkam/mqtt/blob/main/docs/outbox.md) |
| `mqtt/request` | [Send a request and wait for its answer, or answer one](https://github.com/dvkam/mqtt/blob/main/docs/request-response.md) |
| `mqtt/session-file` | [Resume a session after a process restart on Node](https://github.com/dvkam/mqtt/blob/main/docs/session-file.md) |
| `mqtt/portable`  | Custom byte transport client with Uint8Array payloads              |

Use `createTransportClient` from `mqtt` for a custom byte transport with Buffer payloads. See the [custom transport guide](https://github.com/dvkam/mqtt/blob/main/docs/recipes/using-custom-transports.md).

The browser client, the Node adapters and the shared session all use the in-repository portable codec and its packet types. The package has no runtime dependency. The Node WebSocket client in `mqtt/ws` needs `ws` as an optional peer dependency. `mqtt-packet` is a development dependency that the tests use as an independent reference. The remaining protocol profile is tracked in [#8](https://github.com/dvkam/mqtt/issues/8) and [#15](https://github.com/dvkam/mqtt/issues/15).

The [public type guide](https://github.com/dvkam/mqtt/blob/main/docs/public-types.md) lists named options, factories, sessions and platform message types.

The [design decision record](https://github.com/dvkam/mqtt/blob/main/docs/design-decisions.md) records decisions about the public API and the package layout, with the options weighed and the reason given for each.

## Development and evidence

Read the [contribution guide](https://github.com/dvkam/mqtt/blob/main/.github/contributing.md) for local checks and the [CI workflow](https://github.com/dvkam/mqtt/blob/main/.github/workflows/ci.yml) for the platform, packed-consumer and browser jobs. The [capability map](https://github.com/dvkam/mqtt/blob/main/docs/packed-broker.md#capability-map) lists the checks against Mosquitto, EMQX and scripted peers.

The [model notes](https://github.com/dvkam/mqtt/blob/main/verification/README.md) describe bounded lifecycle models and their limits. Models supplement regression and integration tests; they do not prove the entire implementation correct.

The [measurement index](https://github.com/dvkam/mqtt/blob/main/docs/measurements.md) links workloads, individual observations, environments and reproduction commands. The [Node framing comparison](https://github.com/dvkam/mqtt/blob/main/docs/node-framing-experiment.md) records why supported TCP and WS/WSS input use compact assembly. The streaming alternative remains test-only.

The [playground](https://github.com/dvkam/mqtt/blob/main/playground/README.md) runs the browser client in a page against a scripted broker or a local Mosquitto. [llms.txt](https://github.com/dvkam/mqtt/blob/main/llms.txt) lists every guide in plain text for people and coding agents. This preview has not settled its publishing identity.

## Credits

David Kaminski maintains this fork. It builds on the work of the mqttjs-v5 and MQTT.js contributors and Adam Rudd. The source headers and license retain the original notices. [mqttjs-v5 contributors](https://github.com/mqttjs/mqttjs-v5/graphs/contributors) · [MQTT.js contributors](https://github.com/mqttjs/MQTT.js/graphs/contributors) · [License](LICENSE.md)

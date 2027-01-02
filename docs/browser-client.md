# Browser client

`createBrowserClient` connects a page or a worker to a broker over a WebSocket. [Supported platforms](support.md) lists the browser versions.

```ts
import { createBrowserClient } from 'durable-mqtt/browser';

const client = await createBrowserClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'browser-request',
  onMessage(message) {
    console.log(message.topic, message.payload.byteLength);
  },
}).connect();

try {
  await client.subscribe('example/reply');
  await client.publish('example/request', 'hello');
} finally {
  await client.disconnect();
}
```

`createBrowserClient` opens no connection. The first `connect()` starts one attempt, and later calls return the same promise. Create a new client for another attempt, or use [`createReconnectingClient`](reconnect.md), which does that for you. Pass a `signal` to cancel the attempt or to end the session later. Payloads arrive as `Uint8Array`.

## Credentials

Pass `username` and `password` to log in. `password` is a string or a `Uint8Array` of up to 65,535 bytes, and it works without a `username`. The client copies the bytes when `connect()` starts. A broker that refuses the credentials rejects `connect()` with `ERR_MQTT_REFUSED`. `reasonCode` holds the broker's reason, such as 0x86, Bad User Name or Password, or 0x87, Not authorized.

```ts
import { createBrowserClient } from 'durable-mqtt/browser';

const client = await createBrowserClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'browser-login',
  username: 'sensor-7',
  password: token,
}).connect();
```

The client sends the credentials inside the MQTT connection. Use `wss://` so that they are encrypted, and do not put long-lived secrets into a public bundle. For a token that expires, see [fresh credentials for each attempt](reconnect.md#fresh-credentials-for-each-attempt).

## What differs from the Node clients

The browser client has the same [publishing](publishing.md), [subscriptions](concurrent-subscriptions.md), [QoS 1](qos1-receive.md), [QoS 2](qos2.md) and [deadlines](deadlines.md) as the Node clients. These points differ.

| Topic | In a browser |
| --- | --- |
| Certificates and proxies | The browser decides which certificates it trusts and which proxy it uses. The client has no `tls`, `agent` or `headers` option. |
| Shared subscriptions | `subscribe()` rejects a `$share/` filter with `ERR_MQTT_INVALID_ARGUMENT`. |
| Session after a reload | The session state lives in the page and is lost with it. While the page stays open, a [reconnecting client](reconnect.md#resuming-the-session) with `resume: true` and a `sessionExpiryInterval` continues the session, as long as the broker still has it. |
| Outbox and session file | Neither runs in a browser. |
| Hidden pages | Timers run late in a hidden tab. [Page lifecycle](page-lifecycle.md) describes `watchPageLifecycle`, which checks the connection when the page comes back. |
| Closing | A page cannot cut off a WebSocket. If the broker does not finish the close within `timeoutMs`, `disconnect()` stops waiting and resolves. |

## Limits

| Option | Default | Limits |
| --- | --- | --- |
| [`maxPacketBytes`](receive-limits.md) | 1 MiB | One received MQTT packet |
| [`maxWebSocketMessageBytes`](receive-limits.md#packets-and-websocket-messages) | Twice `maxPacketBytes` | One received WebSocket message |
| [`maxBufferedBytes`](native-write-reserve.md) | 1 MiB | Bytes that wait in the WebSocket to be sent |
| [`maxPendingPublishes`](outgoing-admission.md) | 32 | Unfinished publications |

[Memory limits](memory-limits.md) lists every queue. The client joins packets that you send in the same turn into WebSocket messages of up to 16 KiB. A larger packet travels in a message of its own. MQTT 5 requires a broker to accept several packets in one message (MQTT-6.0.0-2).

## Server rendering

You can import `durable-mqtt/browser` and call `createBrowserClient` on a server, because neither opens a connection or needs `window`. Call `connect()` only in the browser, for example in the function that your framework runs after the page has started.

## Compiling the client at page load

On one Android phone, a page using [Chromium's compile hint](https://v8.dev/blog/explicit-compile-hints) sent a message and received it back about 35 ms sooner on repeat visits, with [no clear change on the first visit](../engineering/phone-startup.md#compiling-the-client-before-it-runs). Chromium 136 and later can use the hint, and browsers without support ignore the comment.

Use it only for a file that holds the client and little else. The browser compiles every function in that file up front, which can waste time and memory.

In Vite 8.4.6 we put the client in `src/mqtt.js` and exported an `openMqtt` function from it. The page loaded `src/app.js` as a module. That file used `import { openMqtt } from './mqtt.js'`. With the two entries below, Vite emitted a separate MQTT file and an import of it in the application file. The page needed no second script tag.

```js
export default {
  build: {
    target: 'es2022',
    minify: 'oxc',
    rolldownOptions: {
      input: { app: 'index.html', mqtt: 'src/mqtt.js' },
      output: {
        postBanner: (chunk) => chunk.name === 'mqtt' ? '//# allFunctionsCalledOnLoad' : '',
      },
    },
  },
};
```

[Rolldown's `postBanner`](https://rolldown.rs/reference/Interface.OutputOptions#postbanner) adds the comment after minification. In our build the minifier removed an ordinary `banner`. Check the final output to make sure that the file contains the client and that its first line is exactly `//# allFunctionsCalledOnLoad`.

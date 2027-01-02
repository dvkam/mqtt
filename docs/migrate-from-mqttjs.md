# Moving from MQTT.js

This guide compares MQTT.js 5.18.1 with this client. Each pair of examples does the same work and prints the same lines. A check runs the examples for this client against Mosquitto in CI. [How the examples are checked](#how-the-examples-are-checked)

## Before you start

Stay with MQTT.js if one of these applies.

- Your broker speaks only MQTT 3.1.1. This client speaks only MQTT 5. MQTT.js uses 3.1.1 unless you set `protocolVersion: 5`, so check the broker first.
- You need to read an existing MQTT.js store or persist a session across browser restarts. On Node you can start a new [session file](session-file.md).
- Your application is a mini program, for example for WeChat or Alipay.
- Your project runs on another Node version than 24.x from 24.24.0 or 26.x from 26.13.0.

The package ships ES modules with named exports. Import the factory for your transport. In CommonJS you can write `const { createTcpClient } = require('durable-mqtt')`. This needs a Node version that can [load ES modules with `require()`](https://nodejs.org/api/modules.html#loading-ecmascript-modules-using-require), which all supported versions do.

For MQTT 5 [enhanced authentication](authentication.md), supply a provider from `durable-mqtt/auth`. It handles each challenge and verifies the final proof. Call `session.reauthenticate()` to refresh credentials on the same connection.

| URL in MQTT.js | Factory | Entry |
| --- | --- | --- |
| `mqtt://host:1883` | `createTcpClient({ host, port })` | `durable-mqtt` |
| `mqtts://host:8883` | `createTcpClient({ host, port, tls: {} })` | `durable-mqtt` |
| `ws://` or `wss://` on Node | `createWebSocketClient({ url })` | `durable-mqtt/ws`, with the `ws` package installed |
| `ws://` or `wss://` in a browser | `createBrowserClient({ url })` | `durable-mqtt/browser` |

## What behaves differently

MQTT.js gives you one client object that hides the connection. It queues your calls while it is offline. Here a session is one connection. Each call belongs to it and settles with it.

| Topic | MQTT.js | This client |
| --- | --- | --- |
| Connecting | `connect()` returns a client at once | `await factory.connect()` returns a session after CONNACK, or rejects |
| Reconnecting | On by default, every second | Off by default. [`createReconnectingClient`](reconnect.md) adds it, with growing delays and no attempt limit by default |
| Calls while offline | Queued, also at QoS 0 | Rejected. `await client.session()` waits for the next session |
| QoS 1 and QoS 2 publishes that a lost connection interrupts | With the default `clean: true`, a publish without its PUBACK or PUBREC is sent again after the reconnect, in a new broker session, so the message can arrive twice. With `clean: false` and MQTT 5, a publish that was sent fails when the broker lost the session | Rejected by default. The next `connected` event lists those that were written as [uncertain](reconnect.md#lost-publications). With `resume: true`, the client continues them when the broker kept the session |
| Connection errors | `error` and `close` events | The promise of the call rejects, and `onSessionEnd` or `onReconnect` reports the end |
| Received messages | One `message` event | [`onMessage`](qos1-receive.md) in the client options for every message. [A handler for one subscription](subscription-handlers.md) can take its messages instead. QoS 1 and QoS 2 need one of the two |
| A QoS 1 message without a listener | Acknowledged with success | Refused with reason code 0x83, with a `refused` event for `onDiagnostic` |
| A QoS 2 message without a listener | Acknowledged with success | Acknowledged with success, with a `dropped` event for `onDiagnostic` |
| Acknowledgment of a QoS 1 message | Sent after the `message` listeners returned | Sent after the promise of your handler fulfilled |
| A handler that throws at QoS 1 or QoS 2 | The exception leaves the client | The session ends without the acknowledgment |
| The promise of a QoS 0 publish | On an open connection it can settle when the packet is in the buffer of the stream | [Settles when the socket took the bytes](publishing.md#when-a-qos-0-publish-settles). Send groups instead of awaiting each message in a loop |
| Many publishes at once | No limit | 32 pending publications by default. More reject with `ERR_MQTT_CAPACITY` unless you pass `wait: true` |
| A publish that the broker refuses and nobody handles | `publish()` without a callback does not report it. The promise of `publishAsync()` rejects | The promise rejects, and [Node ends the process by default](publishing.md#handle-every-rejection) |
| Payload in a browser | `Buffer` | `Uint8Array`, so decode text with `TextDecoder` |

## Connect, subscribe and publish

With MQTT.js:

```js
import mqtt from 'mqtt';

const client = await mqtt.connectAsync('mqtt://localhost:1883', { protocolVersion: 5 });
const received = new Promise((resolve) => {
  client.on('message', (topic, payload) => resolve(`${topic} ${payload}`));
});
await client.subscribeAsync('guide/first/#');
await client.publishAsync('guide/first/a', 'hello');
console.log(await received);
await client.endAsync();
```

With this client:

```js
import { createTcpClient } from 'durable-mqtt';

let show;
const received = new Promise((resolve) => (show = resolve));
const session = await createTcpClient({
  host: 'localhost',
  port: 1883,
  clientId: 'guide-first',
  onMessage: (message) => show(`${message.topic} ${message.payload}`),
}).connect();
await session.subscribe('guide/first/#');
await session.publish('guide/first/a', 'hello');
console.log(await received);
await session.disconnect();
```

Both print:

```text
guide/first/a hello
```

`clientId` is required. An empty string lets the broker assign one, which `session.connection.clientId` then holds.

## Receive at QoS 1

MQTT.js acknowledges a message once the `message` listeners returned. It does not wait for a promise. Here the client waits for your handler. When the handler rejects, the client sends no acknowledgment and the session ends.

The broker sends that message again only when it keeps the session and the client resumes it. The example below uses the defaults, under which the broker drops the session at the end of the connection. An application that must not lose the message also needs a `sessionExpiryInterval` and [a resumed session](reconnect.md#resuming-the-session).

MQTT.js can start another async listener before the previous one finishes. By default this client runs one handler at a time in arrival order. For independent messages, import [`parallel`](qos1-receive.md#parallel-delivery) from `durable-mqtt/delivery` and set `delivery: parallel(8)` in the client options. Up to eight handlers can overlap. Their effects can finish out of order. The client still sends acknowledgments in arrival order.

With MQTT.js:

```js
import mqtt from 'mqtt';

const client = await mqtt.connectAsync('mqtt://localhost:1883', { protocolVersion: 5 });
const received = new Promise((resolve) => {
  client.on('message', (topic, payload, packet) => resolve(`${payload} at QoS ${packet.qos}`));
});
await client.subscribeAsync({ 'guide/orders': { qos: 1 }, 'guide/returns': { qos: 1 } });
await client.publishAsync('guide/orders', 'order 7', { qos: 1 });
console.log(await received);
await client.endAsync();
```

With this client:

```js
import { createTcpClient } from 'durable-mqtt';

let stored;
const received = new Promise((resolve) => (stored = resolve));
const session = await createTcpClient({
  host: 'localhost',
  port: 1883,
  clientId: 'guide-orders',
  async onMessage(message) {
    // Await your database here. The broker gets its acknowledgment afterwards.
    stored(`${message.payload} at QoS ${message.qos}`);
  },
}).connect();
await Promise.all(['guide/orders', 'guide/returns'].map((topic) => session.subscribe(topic, { qos: 1 })));
await session.publish('guide/orders', 'order 7', { qos: 1 });
console.log(await received);
// disconnect() does not wait for the handler, so give the acknowledgment one round trip to go out.
await session.ping();
await session.disconnect();
```

Both print:

```text
order 7 at QoS 1
```

MQTT.js `publishAsync()` returns a packet or `undefined`. Here `publish()` returns `undefined` at QoS 0 or a [`PublishResult`](publishing.md#the-brokers-answer) at QoS 1 and 2. Read `reasonCode` directly on the result.

`subscribe()` takes one filter. It rejects with `ERR_MQTT_REFUSED` when the broker refuses that filter. [`subscribeMany()`](concurrent-subscriptions.md#several-filters-in-one-call) takes several filters and resolves with one outcome for each. A refused filter is an `error` in its outcome and does not reject the call, so read the outcomes. The broker sends up to 16 QoS 1 and QoS 2 messages before it waits for an acknowledgment. MQTT.js names no limit in CONNECT unless you set one, and MQTT 5 then allows 65,535. Raise `receiveMaximum` for a fast stream over a connection with delay when the [memory it can take](qos1-receive.md#choosing-a-receive-maximum) is acceptable.

## Reconnect

With MQTT.js:

```js
import mqtt from 'mqtt';

const client = mqtt.connect('mqtt://localhost:1883', { protocolVersion: 5, reconnectPeriod: 1000 });
client.on('error', (error) => console.error(error.message));
const received = new Promise((resolve) => {
  client.on('message', (topic, payload) => resolve(`${payload}`));
});
client.on('connect', () => client.subscribe('guide/state'));
await client.publishAsync('guide/state', 'running', { retain: true });
console.log(await received);
await client.publishAsync('guide/state', '', { retain: true });
await client.endAsync();
```

With this client:

```js
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

let show;
const received = new Promise((resolve) => (show = resolve));
const client = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', port: 1883, clientId: 'guide-state' },
  {
    subscriptions: [{ topic: 'guide/state', onMessage: (message) => show(`${message.payload}`) }],
    onReconnect(event) {
      if (event.kind === 'retrying') console.error(event.error.message);
    },
  },
);
const session = await client.session();
await session.publish('guide/state', 'running', { retain: true });
console.log(await received);
await session.publish('guide/state', '', { retain: true });
await client.disconnect();
```

Both print:

```text
running
```

Call `await client.session()` before each piece of work and do not keep the session in a variable for long. It resolves at once while the client is connected, and otherwise it waits for the next session. That replaces the offline queue. [Prepare for an outage](reconnect.md#prepare-for-an-outage) shows the options for an application that must outlast one. Without `resume`, the client never repeats a publish by itself, because only your application knows whether a second copy does harm. This function repeats one, so the message can arrive twice, as with MQTT.js.

```js
import { createReconnectingClient, createTcpClient, isMqttError } from 'durable-mqtt';

const client = createReconnectingClient(createTcpClient, { host: 'localhost', port: 1883, clientId: 'guide-retry' });

async function publishAtLeastOnce(topic, payload) {
  for (;;) {
    // Rejects once the client has stopped, which ends the loop.
    const session = await client.session();
    try {
      return await session.publish(topic, payload, { qos: 1, wait: true });
    } catch (error) {
      if (isMqttError(error) && !error.fatal) throw error;
    }
  }
}

await publishAtLeastOnce('guide/retry', '21.5');
console.log('acknowledged by the broker');
await client.disconnect();
```

It prints:

```text
acknowledged by the broker
```

A successful PUBACK says that the broker accepted the message. It does not say that a subscriber exists or that the message is on disk.

## Answer a request

A broker can forward a reply and lose the connection before its PUBACK reaches the responder. The retry loop above then sends a second copy. Match the Correlation Data and accept only one reply for each request. If the request changes something, give the operation a stable ID and record its result before replying.

Each example below uses one client to send and answer a request. In an application the requester and responder usually run separately. Check the Response Topic against the topics that the responder may publish to. Copy the Correlation Data unchanged.

With MQTT.js:

```js
import mqtt from 'mqtt';

const client = await mqtt.connectAsync('mqtt://localhost:1883', { protocolVersion: 5 });
const responseTopic = 'guide/answers';
const correlationData = Buffer.from('reading-7');
const answer = Promise.withResolvers();
client.on('message', (topic, body, packet) => {
  const properties = packet.properties ?? {};
  const token = properties.correlationData;
  if (!token) return;
  if (topic === responseTopic && correlationData.equals(token)) answer.resolve(body);
  if (topic === 'guide/read' && properties.responseTopic === responseTopic) {
    client.publishAsync(responseTopic, '18', { qos: 1, properties: { correlationData: token } }).catch(answer.reject);
  }
});
await client.subscribeAsync(['guide/read', responseTopic], { qos: 1 });
await client.publishAsync('guide/read', 'meter/7', { qos: 1, properties: { responseTopic, correlationData } });
console.log(String(await answer.promise));
await client.endAsync();
```

With this client, call [`currentSession()`](reconnect.md#sessions) at handler entry, before the first `await`. It selects the connection that delivered the request. A call to `session()` can wait for a later connection, by which time the request may have expired.

```js
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const responseTopic = 'guide/answers';
const correlationData = Buffer.from('reading-7');
const answer = Promise.withResolvers();
const client = createReconnectingClient(createTcpClient, {
  host: 'localhost', port: 1883, clientId: 'guide-responder',
  async onMessage(message) {
    const session = await client.currentSession();
    const token = message.correlationData;
    if (!token) return;
    if (message.topic === responseTopic && correlationData.equals(token)) answer.resolve(message.payload);
    if (message.topic === 'guide/read' && message.responseTopic === responseTopic) {
      await session.publish(responseTopic, '18', { qos: 1, correlationData: token });
    }
  },
}, { subscriptions: [{ topic: 'guide/read', qos: 1 }, { topic: responseTopic, qos: 1 }] });
const session = await client.session();
await session.publish('guide/read', 'meter/7', { qos: 1, responseTopic, correlationData });
console.log(String(await answer.promise));
await session.ping();
await client.disconnect();
```

Both print:

```text
18
```

For several requests in flight, the [requester](request-response.md) matches replies and limits the wait.

## Options

MQTT.js ignores an option that it does not know. This client [rejects it](options.md) with `ERR_MQTT_INVALID_ARGUMENT`. If you forget to rename `keepalive`, the first `connect()` fails, and `subscribe()` rejects `nl`, `rap` and `rh`. Only `publish()` ignores an unknown name. Take the fields out of `properties` there, because the client does not read them from that object.

| MQTT.js | This client |
| --- | --- |
| `clean: false` | `cleanStart: false` with a `sessionState`, or `resume: true` in the reconnecting client. Both need a `sessionExpiryInterval` above 0 to keep the session after a lost connection. With `resume: true` alone, the first connection discards a session that the broker kept from an earlier process. [Resuming the session](reconnect.md#resuming-the-session) and [A session that the state does not hold](reconnect.md#a-session-that-the-state-does-not-hold) |
| `properties.sessionExpiryInterval` | `sessionExpiryInterval` |
| `properties.receiveMaximum` | `receiveMaximum`, 16 by default |
| `properties.maximumPacketSize` | `maxPacketBytes`, 1 MiB by default |
| `properties.topicAliasMaximum` | `inboundTopicAliasMaximum` |
| `autoAssignTopicAlias`, `autoUseTopicAlias` | `outboundTopicAliasMaximum` |
| `keepalive` | `keepAlive`, 60 seconds in both |
| `connectTimeout` | `connectTimeoutMs`, 30 seconds by default as in MQTT.js. `timeoutMs`, 3 seconds by default, limits each subscribe, publish, ping and disconnect |
| `reconnectPeriod` | `initialDelayMs` and `maxDelayMs` of the reconnecting client |
| `resubscribe` | `subscriptions` of the reconnecting client |
| `will.properties.willDelayInterval` | `will.delayInterval`. The other Will properties are also fields of `will` |
| `username`, `password` | The same names. `password` is a string or a `Uint8Array` |
| `ca`, `cert`, `key`, `pfx`, `servername`, `ALPNProtocols` | Use the same names inside `tls` for TCP and Node WebSocket. [TCP TLS](tcp-tls.md) |
| `rejectUnauthorized: false` | Not available, and rejected in `tls`. Pass the certificate of your authority as `ca` |
| `transformWsUrl` | Pass a function to `createReconnectingClient` that builds the factory with a fresh URL. It runs for each attempt |
| `incomingStore`, `outgoingStore` | One `sessionState` covers both directions. Use `createSessionState()` for memory or [`openSessionFile(path)`](session-file.md) from `durable-mqtt/session-file` for a file on Node. The client cannot read an MQTT.js store. Finish its exchanges before switching. |
| `queueQoSZero` | Not needed, because nothing is queued while offline |
| `customHandleAcks` | Not available. A handler either accepts the message or ends the session |

## Methods and messages

| MQTT.js | This client |
| --- | --- |
| `publish(topic, payload, { properties: { contentType } })` | `publish(topic, payload, { contentType })`. Every property is a field of the options |
| `properties.userProperties: { a: '1' }` | `userProperties: [['a', '1']]`, in the order you send them |
| `subscribe([a, b])` | `subscribeMany(session, [a, b])`. Read the outcomes, because a refused filter does not reject the call |
| `subscribe(topic, { nl, rap, rh })` | `subscribe(topic, { noLocal, retainAsPublished, retainHandling })` |
| `packet.properties.contentType` on a received message | `message.contentType` |
| `end()` | `disconnect()`. It waits for your QoS 1 and QoS 2 publishes in flight, and not for the handlers of received messages |
| `end(true)` | `disconnect({ drain: false })` |
| `connected` | `client.status().state === 'connected'` of the reconnecting client, or `session.status().state === 'active'` of one session. To wait for a connection, await `client.session()` |
| `reconnect()` | `retryNow()` of the reconnecting client. It ends the delay before the next attempt and does nothing in any other state |
| `serverProperties` and the `connect` event's packet | `session.connection` |
| `socksProxy` | An agent in `agent` for WebSocket, or your own connection for TCP. [Connect through a SOCKS proxy](tcp-tls.md#connect-through-a-socks-proxy) |
| `packetsend` and `packetreceive` events | [`onDiagnostic`](recipes/using-logs-to-debug.md) |

## Errors

A rejection is an `MqttError` with a stable `code`, unless the error came from [outside the client](errors.md#errors-from-outside-the-client), such as from a socket or from your handler. Compare the code and never the message text. `fatal` says whether the session ended.

```js
import { createTcpClient, isMqttError } from 'durable-mqtt';

const session = await createTcpClient({ host: 'localhost', port: 1883, clientId: 'guide-errors' }).connect();
try {
  await session.publish('guide/#', 'a wildcard is not a topic name');
} catch (error) {
  if (isMqttError(error, 'ERR_MQTT_INVALID_ARGUMENT')) console.log('invalid argument, fatal:', error.fatal);
}
await session.publish('guide/errors', 'the session still works');
await session.disconnect();
```

It prints:

```text
invalid argument, fatal: false
```

[Error codes](errors.md) lists the codes and what to do about each.

## How the examples are checked

[`test/packed/guide-check.ts`](../test/packed/guide-check.ts) takes a directory with a packed client, saves each example from this page there, runs it against a broker and compares the output with the block below it. CI runs it for the examples of this client. The examples for MQTT.js were run with the same script and MQTT.js 5.18.1 when this page was written. The script fails when an example has no output block or when a code block is neither `js` nor `text`, so none can be left out by accident.

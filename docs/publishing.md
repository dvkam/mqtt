# Publishing

`session.publish(topic, payload, options)` sends one PUBLISH. The payload is a string, which the client sends as UTF-8, or a `Uint8Array`, which it sends unchanged.

```ts
await session.publish('sensor/7/reading', '24.1');
await session.publish('sensor/7/frame', Uint8Array.of(0x01, 0x02, 0x03), { qos: 1 });
```

By default the client accepts 32 pending publications at a time, with 1 MiB together. The next call rejects with `ERR_MQTT_CAPACITY`. If you send 100 short messages at once, 68 calls reject. This is the same at every QoS. Pass `wait: true` and each call waits for its place instead.

```ts
const orders = Array.from({ length: 100 }, (_, index) => `order ${index}`);
await Promise.all(orders.map((order) => session.publish('orders/created', order, { qos: 1, wait: true })));
```

Up to 1,024 calls can wait, with 1 MiB together. A call beyond that rejects too. [Outgoing publication admission](outgoing-admission.md) describes the limits and how to change them.

The client keeps a reference to a `Uint8Array` payload and to Correlation Data, and copies them into the frame when it writes the PUBLISH. Do not change those bytes before the returned promise settles. Once it settled, also because of a [cancellation](#cancellation), the bytes are yours again.

## Handle every rejection

`publish()` rejects when the client has no room for the message, when the broker refuses it and when the connection ends first. If your code does not handle the rejection, [Node ends the process by default](https://nodejs.org/api/cli.html#--unhandled-rejectionsmode). With the default limits, a loop that starts 33 publications at once and awaits none of them can already do that. A browser reports an `unhandledrejection` event, and the page goes on.

Await each call. If you do not want to wait for the result, handle the error where you start the call:

```ts
session.publish('sensor/7/reading', '24.1', { wait: true }).catch((error: unknown) => {
  console.error('Reading not confirmed', error);
});
```

`wait: true` alone is not enough, because a call that waits still rejects when the connection ends.

`Promise.all` rejects with the first error and does not stop the other calls. If you then send the whole group again, some messages arrive twice. `Promise.allSettled` tells you the result of each message:

```ts
const invoices = ['invoice 1', 'invoice 2', 'invoice 3'];
const results = await Promise.allSettled(invoices.map((invoice) => session.publish('invoices', invoice, { qos: 1 })));
for (const [index, result] of results.entries()) {
  if (result.status === 'rejected') console.error(invoices[index], result.reason);
}
```

The client did not send a message that rejected with `ERR_MQTT_CAPACITY` and `fatal: false`, so you can send it again. With `fatal: true` the session has ended. After that, or after a lost connection, the broker may already have the message. [Lost publications](reconnect.md#lost-publications) explains how to find out which ones are uncertain.

## The broker's answer

At QoS 0 the broker sends no acknowledgment and `publish()` fulfills with `undefined`. At QoS 1 you get the answer from PUBACK. At QoS 2 you get the answer from PUBREC once PUBCOMP ends the exchange.

```ts
const answer = await session.publish('orders/created', 'order 7', { qos: 2 });
if (answer.reasonCode === 0x10) console.log('No matching subscribers');
```

Both `0` and `0x10` mean the broker accepted the message. A broker may report `0` even when no subscription matches. Neither code tells you whether a subscriber processed the message. See [MQTT 5 sections 3.4.2.1 and 3.5.2.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

The [`PublishResult`](public-types.md#broker-acknowledgment-results) also carries `reasonString` and `userProperties` when the broker supplied them. Repeated keys keep their wire order. A refusal still rejects with `ERR_MQTT_REFUSED` and the broker's reason. A resumed exchange belongs to an earlier call that already rejected. Use [reconnect events](reconnect.md) to follow it.

## When a QoS 0 publish settles

The promise fulfills once the socket took the bytes of the PUBLISH, and it rejects when that write fails. In a browser it fulfills after the browser's `send()` accepted them. The broker may still never see the message. Use QoS 1 when you need to know that it arrived.

A loop that awaits one publish at a time therefore gives each message its own write. The client can combine small publications that you send in the same turn, so send many messages in groups. The default limit is 32 pending publications, and every part of the application that publishes on the session shares it. `wait: true` lets a group wait when another part takes some of the places.

```ts
const readings = Array.from({ length: 1_000 }, (_, index) => `${index}`);
for (let start = 0; start < readings.length; start += 32) {
  const group = readings.slice(start, start + 32);
  await Promise.all(group.map((reading) => session.publish('sensor/7/reading', reading, { wait: true })));
}
```

On a laptop with an i7-7500U, a message of 64 bytes took about 18 µs of CPU time when each publish was awaited and about 4 µs in groups of 32. [Measurements](measurements.md#awaited-qos-0-publishes)

## Options

`PublishOptions` holds the QoS, the admission policy, a cancellation signal, the retain flag and the MQTT 5 PUBLISH properties. An omitted property is not sent.

| Option | Type | Sent as |
| --- | --- | --- |
| `qos` | `0`, `1` or `2` | The PUBLISH QoS. Defaults to 0. |
| `wait` | `boolean` | A local option. Set it to true to [wait for publication capacity](outgoing-admission.md#waiting-for-admission). Defaults to false. |
| `signal` | `AbortSignal` | Not sent. See [cancellation](#cancellation). |
| `tag` | String with a `length` of 1 to 256 | Not sent. Your own name for a QoS 1 or QoS 2 message. See [name a message](#name-a-message). |
| `retain` | `boolean` | The RETAIN flag. The broker keeps the message for later subscribers. |
| `payloadFormatIndicator` | `0` or `1` | 1 marks the payload as UTF-8 text. |
| `messageExpiryInterval` | Integer from 0 to 4,294,967,295 | Seconds the broker keeps an undelivered message. |
| `contentType` | MQTT UTF-8 string | A description of the payload, such as a MIME type. |
| `responseTopic` | Topic name without wildcards | The topic a responder publishes its reply to. |
| `correlationData` | `Uint8Array` of at most 65,535 bytes | Bytes that tie a reply to its request. |
| `userProperties` | Array of `[key, value]` string pairs | Sent in array order. A key can repeat. |

A received message has the same property fields, so a client can forward it to another broker:

```ts
import { createTcpClient } from 'durable-mqtt';

const archive = await createTcpClient({ host: 'archive.example', clientId: 'archive' }).connect();
const source = await createTcpClient({
  host: 'broker.example',
  clientId: 'forwarder',
  async onMessage(message) {
    await archive.publish('archive/' + message.topic, message.payload, message);
  },
}).connect();
```

The handler waits for `publish()`, so the client acknowledges a QoS 1 or QoS 2 message only after the archive broker accepted it. If `publish()` rejects, the handler fails and ends the `source` session without an acknowledgment. A handler that only logs the error would acknowledge a message that never reached the archive.

The client reads only the options above from the message, including its `retain` flag, and ignores the other fields.

## Name a message

The promise of `publish()` tells you how a message ended while its connection lasts. When the connection ends first, the promise rejects, and later reports about the message arrive as events. Set `tag` to recognize the message in them, for example with the key of its database row:

```ts
const order = { id: 'order-7', body: '{"items":3}' };
await session.publish('orders/created', order.body, { qos: 1, tag: order.id });
```

| Report | When it repeats the tag |
| --- | --- |
| `uncertain` in `onSessionEnd` and in `previous` of a `connected` event | The connection ended before the exchange did. |
| `sessionState.inFlight` and `resent` | A session holds or continues the exchange. |
| `puback`, `pubrec` and `pubcomp` events | The broker answered a continued exchange. |
| `dropped` in a `connected` or `stopped` event | The client gave the message up, because the broker lost the session or you called `resetSession()`. |

The tag stays on your side and never reaches the broker. A subscriber that must recognize a repeated message needs an identifier in the payload or in `userProperties`. The client does not check that a tag is unique. A [session file](session-file.md) stores tags in plaintext. A tag at QoS 0 rejects with `ERR_MQTT_INVALID_ARGUMENT`, because nothing reports on a QoS 0 message later.

## Request and response

[`durable-mqtt/request`](request-response.md) sends a request and waits for its answer, and it answers requests of others. To do it yourself, set `responseTopic` and `correlationData`. The responder publishes its reply to that topic with the same Correlation Data, and the requester compares the bytes.

```ts
await session.subscribe('reply/sensor-7');
await session.publish('commands/calibrate', JSON.stringify({ offset: 0.2 }), {
  qos: 1,
  responseTopic: 'reply/sensor-7',
  correlationData: crypto.getRandomValues(new Uint8Array(16)),
  contentType: 'application/json',
});
```

## Validation

Each check runs before the publication is admitted or written. A failed check rejects with `ERR_MQTT_INVALID_ARGUMENT`, and the session stays usable.

- A string payload with an unpaired surrogate is rejected. The UTF-8 encoder would otherwise replace it with U+FFFD.
- With `payloadFormatIndicator: 1`, a byte payload must be valid UTF-8.
- `retain: true` is rejected when the broker's CONNACK set Retain Available to 0.
- The Content Type, Response Topic and User Property strings follow the MQTT UTF-8 string rules: at most 65,535 bytes, no U+0000 and no unpaired surrogate. A text payload has no length or U+0000 limit, but it must not contain an unpaired surrogate.

The publication byte limit, `maxPendingPublishBytes`, counts the whole PUBLISH, including the property section. A publication that does not fit rejects with `ERR_MQTT_CAPACITY`. So does a PUBLISH larger than the Maximum Packet Size the broker sent in CONNACK. [Outgoing admission](outgoing-admission.md#maximum-packet-size)

## Cancellation

The signal must be an AbortSignal, from any realm. A signal that is already aborted rejects the call with the signal's reason, and nothing is sent. At any QoS, a later abort withdraws a call waiting for admission. Once admitted, a QoS 0 write ignores later aborts. At QoS 1 and 2, an abort withdraws a queued publication. After dispatch, the exchange continues and only the caller stops waiting. [QoS 1 publishing](qos1-publish.md)

# Publishing

`session.publish(topic, payload, options)` sends one PUBLISH. The payload is a string, which the client sends as UTF-8, or a `Uint8Array`, which it sends unchanged.

```ts
await session.publish('sensor/7/reading', '24.1');
await session.publish('sensor/7/frame', Uint8Array.of(0x01, 0x02, 0x03), { qos: 1 });
```

The client keeps a reference to a `Uint8Array` payload and to Correlation Data, and copies them into the frame when it writes the PUBLISH. Do not change those bytes before the returned promise settles. Once it settled, also because of a [cancellation](#cancellation), the bytes are yours again.

## The broker's answer

At QoS 0 the broker sends no acknowledgment and `publish()` fulfills with `undefined`. At QoS 1 you get the answer from PUBACK. At QoS 2 you get the answer from PUBREC once PUBCOMP ends the exchange.

```ts
const answer = await session.publish('orders/created', 'order 7', { qos: 2 });
if (answer.reasonCode === 0x10) console.log('No matching subscribers');
```

Both `0` and `0x10` mean the broker accepted the message. A broker may report `0` even when no subscription matches. Neither code tells you whether a subscriber processed the message. See [MQTT 5 sections 3.4.2.1 and 3.5.2.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

The [`PublishResult`](public-types.md#broker-acknowledgment-results) also carries `reasonString` and `userProperties` when the broker supplied them. Repeated keys keep their wire order. A refusal still rejects with `ERR_MQTT_REFUSED` and the broker's reason. A resumed exchange belongs to an earlier call that already rejected. Use [reconnect events](reconnect.md) to follow it.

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
import { createTcpClient } from 'mqtt';

const archive = await createTcpClient({ host: 'archive.example', clientId: 'archive' }).connect();
const source = await createTcpClient({
  host: 'broker.example',
  clientId: 'forwarder',
  onMessage(message) {
    archive.publish('archive/' + message.topic, message.payload, message).catch(console.error);
  },
}).connect();
```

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

Set `responseTopic` and `correlationData` on the request. The responder publishes its reply to that topic with the same Correlation Data.

```ts
const requestId = crypto.getRandomValues(new Uint8Array(8));
await session.subscribe('reply/sensor-7');
await session.publish('commands/calibrate', JSON.stringify({ offset: 0.2 }), {
  qos: 1,
  responseTopic: 'reply/sensor-7',
  correlationData: requestId,
  contentType: 'application/json',
});
```

The responder answers in its handler or queues the answer. It uses the topic and the bytes of the request.

```ts
import { createTcpClient } from 'mqtt';

const responder = await createTcpClient({
  host: 'localhost',
  clientId: 'sensor-7',
  onMessage(message) {
    const { responseTopic, correlationData } = message;
    if (responseTopic === undefined) return;
    responder.publish(responseTopic, '{"ok":true}', { qos: 1, correlationData }).catch(console.error);
  },
}).connect();
await responder.subscribe('commands/calibrate', { qos: 1 });
```

The requester compares the `correlationData` of each reply and gives up after a time of its own choice. A missing reply does not mean that the command had no effect. The [reliable service recipe](recipes/reliable-service.md) has a complete requester, and a responder that answers a repeated command without a second effect.

## Validation

Each check runs before the publication is admitted or written. A failed check rejects with `ERR_MQTT_INVALID_ARGUMENT`, and the session stays usable.

- A string payload with an unpaired surrogate is rejected. The UTF-8 encoder would otherwise replace it with U+FFFD.
- With `payloadFormatIndicator: 1`, a byte payload must be valid UTF-8.
- `retain: true` is rejected when the broker's CONNACK set Retain Available to 0.
- The Content Type, Response Topic and User Property strings follow the MQTT UTF-8 string rules: at most 65,535 bytes, no U+0000 and no unpaired surrogate. A text payload has no length or U+0000 limit, but it must not contain an unpaired surrogate.

The publication byte limit, `maxPendingPublishBytes`, counts the whole PUBLISH, including the property section. A publication that does not fit rejects with `ERR_MQTT_CAPACITY`. So does a PUBLISH larger than the Maximum Packet Size the broker sent in CONNACK. [Outgoing admission](outgoing-admission.md#maximum-packet-size)

## Cancellation

The signal must be an AbortSignal, from any realm. A signal that is already aborted rejects the call with the signal's reason, and nothing is sent. At any QoS, a later abort withdraws a call waiting for admission. Once admitted, a QoS 0 write ignores later aborts. At QoS 1 and 2, an abort withdraws a queued publication. After dispatch, the exchange continues and only the caller stops waiting. [QoS 1 publishing](qos1-publish.md)

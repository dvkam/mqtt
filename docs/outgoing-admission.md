# Outgoing publication admission

The TCP, Node WebSocket, browser and custom byte transport clients share one pool for QoS 0 writes and queued or active QoS 1 and QoS 2 publications. By default, `publish()` rejects with `ERR_MQTT_CAPACITY` when the pool has no room. Pass `wait: true` to wait for room instead.

```ts
await session.publish('meter/1', '42', { qos: 1, wait: true, signal });
```

| Option | Default | Meaning |
| --- | ---: | --- |
| `maxPendingPublishes` | 32 | Maximum admitted publications |
| `maxPendingPublishBytes` | 1,048,576 | Sum of their complete MQTT 5 PUBLISH wire sizes in bytes |
| `maxWaitingPublishes` | 1,024 | Maximum calls waiting to enter the pool |
| `maxWaitingPublishBytes` | 1,048,576 | Sum of the waiting calls' PUBLISH wire sizes in bytes |

Each limit must be a positive safe integer. Each factory validates and captures the limits when connecting, before opening the transport. Later changes to the caller's options have no effect.

## Waiting for admission

When a place and enough bytes are available, both modes reserve them in the calling turn. Otherwise a call with `wait: true` joins a queue. Only the oldest waiter can take the next place. Even a smaller call waits behind it. A call without `wait: true` rejects while anyone is waiting. The order is the order of admission. Broker quota and [resends](qos1-publish.md) can still delay a write. A call with `wait: true` also waits for the [native write budget](native-write-reserve.md).

A waiting call holds no publication slot, broker quota, Packet Identifier or operation timer. Aborting its signal removes it and rejects with the signal's reason. Use `AbortSignal.timeout(ms)` to bound the wait. Once admitted, the usual [cancellation rules](publishing.md#cancellation) apply. A valid `disconnect()` rejects waiters with `ERR_MQTT_CLOSING` even when it drains active exchanges. A session failure rejects them with the session's error. A reconnecting client does not transfer them to a new connection.

### Error messages

Each rejection has the code `ERR_MQTT_CAPACITY` and `fatal: false`. Its message says which limit was full and whether waiting helps.

| Message | What to do |
| --- | --- |
| `MQTT publication exceeds maxPendingPublishes. Pass wait: true to wait for a place` | Wait, or raise the option. |
| `MQTT publication exceeds maxPendingPublishBytes. Pass wait: true to wait for a place` | Wait, or raise the option. |
| `Earlier MQTT publications are waiting. Pass wait: true to wait for a place` | Wait as well. A call without `wait: true` cannot overtake the calls that wait. |
| `MQTT publication alone exceeds maxPendingPublishBytes` | It can never fit. Send less or raise the option. |
| `MQTT publication exceeds maxWaitingPublishes` | Too many calls wait. Send more slowly or raise the option. |
| `MQTT publication exceeds maxWaitingPublishBytes` | The calls that wait hold too many bytes. Send more slowly or raise the option. |

The first three messages end after the first sentence when a call with `wait: true` would reject too. That happens when the waiting calls leave no room for the publication, or when the [transport](#waiting-for-the-transport) can never write its full size.

The text can change in a later release. Check the code in your program.

### Waiting limits

If either waiting limit would be exceeded, the call rejects with `ERR_MQTT_CAPACITY` and `fatal: false`. A packet larger than the pending byte limit or the broker's Maximum Packet Size rejects at once even with `wait: true`. The waiting limits apply only when the call needs to queue.

The two pools together hold at most `maxPendingPublishes + maxWaitingPublishes` publications and `maxPendingPublishBytes + maxWaitingPublishBytes` bytes of PUBLISH data measured on the wire. The defaults give 1,056 publications and 2 MiB. This bounds the encoded data. Promises, signals, property objects, application strings and the backing buffers of byte views also take memory. A small view can keep a larger buffer alive. Keep the payload and Correlation Data unchanged until the promise settles.

The byte count includes the first header byte, Remaining Length encoding, two-byte Topic Name length, UTF-8 Topic Name, the property section with its length and the payload. QoS 1 and 2 add two identifier bytes. The client encodes a string payload once, before admission, and counts the encoded bytes. A string with more code units than the byte limit is rejected with `ERR_MQTT_CAPACITY` without encoding it. A string with an unpaired surrogate is rejected with `ERR_MQTT_INVALID_ARGUMENT`. Ordinary topic validation still occurs first.

### Waiting for the transport

A waiting publish needs enough room for its full topic, payload and properties, plus the transport's frame overhead. It cannot use the control reserve. If that charge exceeds the native publication budget even on an empty connection, the call rejects with `ERR_MQTT_CAPACITY`. A later Topic Alias can make the actual write smaller. A call without `wait: true` still checks the actual frame at the write.

TCP and TLS report a drain and completion of individual writes. A write can finish below the stream's high water mark without a drain event. Node WebSocket reports completion of a send and checks every 100 ms while blocked, because an automatic WebSocket reply can leave the queue without a callback on a client send. A custom byte writer can implement `onDrain(wake)` and return a function that removes the listener. The browser WebSocket has no drain event. The client checks its `bufferedAmount` every 10 ms while blocked. A custom writer without `onDrain` uses the same timer. The client shares one listener or timer across the connection and releases it once nothing waits.

A drain tells the client to check the counter again. A control packet can use the bytes before the waiting call runs. Broker quota, resends and durable commits can also delay a write after admission. If the native queue fills in that time, the dispatched writes wait in order and keep their original reservations. Their operation deadlines and the usual cancellation rules after dispatch still apply. The client never retries a write that reached the writer.

## Maximum Packet Size

A broker can set Maximum Packet Size in CONNACK, and MQTT 5 section 3.2.2.3.6 forbids the client to send a larger packet. Admission compares the PUBLISH size it counts above with that limit. A PUBLISH one byte larger rejects with `ERR_MQTT_CAPACITY`, `fatal: false` and the message `MQTT packet exceeds the Maximum Packet Size`. The rejection comes before anything is written, so the session stays usable. Admission checks the limit before it checks for a free slot and free bytes, so a PUBLISH larger than the limit gets this message even when the slots or the bytes are also exhausted. This message means that the packet can never be sent on this connection. [The other messages](#error-messages) name a limit of the client. A string payload with more code units than `maxPendingPublishBytes` is not encoded. The client compares the encoded size of its PUBLISH with the packet limit, counting the UTF-8 bytes only when one byte or three bytes per code unit would give different answers, and rejects with the matching message. A SUBSCRIBE or UNSUBSCRIBE whose topic filter makes it larger than the limit rejects with the same message, also before the subscription slot and byte checks. Without the property, the limit is 268,435,460 bytes, the largest packet MQTT can frame. `session.connection.maximumPacketSize` holds the broker's value.

The client sends CONNECT before CONNACK arrives, so the limit does not apply to CONNECT or its Will. PINGREQ, DISCONNECT and the client's PUBACK are at most four bytes. A CONNACK Maximum Packet Size from 1 to 3 leaves no room for the PUBACK, so the connection fails with `ERR_MQTT_PROTOCOL` and the message `Unsupported broker Maximum Packet Size`.

[Outbound Topic Aliases](outbound-topic-aliases.md) do not change publication admission. The client still counts a PUBLISH with its full topic and no alias. The final native budget check counts the actual encoded frame.

A reservation starts synchronously before transport work, including reentrant callbacks. For QoS 0 it ends when that actual send promise settles or the send throws. QoS 1 and 2 retain their reservations through queueing, the actual send and the acknowledgment exchange. The [QoS 1 guide](qos1-publish.md) covers cancellation and teardown. A timeout retires the session while a still-pending send keeps its reservation. A late completion releases only its original reservation. Applications can retry after capacity returns and create a new factory after terminal failure.

When a session [resumes](reconnect.md#resuming-the-session), each stored publication takes its place and bytes in the pool before `connect()` resolves, and it leaves with its acknowledgment. New publications wait or reject until there is room. With the same limits on every connection, a session state therefore never holds more than `maxPendingPublishes` publications, however often the connection drops. Stored publications go out again even when the new connection has lower limits, because the broker may already hold them (MQTT-4.4.0-1). A QoS 2 publication that has its PUBREC counts as a PUBLISH with its topic and no payload or properties, because the client dropped both.

Publication reservations do not consume the client's subscription registry, unnumbered ping slot or disconnect path. A full publication pool therefore permits core control work. A control packet cannot overtake a partial native write.

Browser sends settle after native admission, so browser-owned queued bytes can outlive their publication reservations. The separate [native write budget and control reserve](native-write-reserve.md) uses each supported adapter's observed queue. TCP callbacks, custom transport promises, native buffers, application-held strings and total process memory are distinct quantities. Custom adapters must report send settlement at their documented boundary.

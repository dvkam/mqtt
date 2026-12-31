# Memory limits

Every place where the client can hold data for a peer or an application that is too slow has a limit. This page lists them, and [`session.status()`](reconnect.md#read-the-current-state) returns the current numbers for publications and received messages. The options are for the TCP, Node WebSocket, browser and custom transport clients unless the row says otherwise.

## Outgoing data

| What waits | Limit in items | Limit in bytes | When the limit is reached |
| --- | --- | --- | --- |
| Publications that the client accepted and that are not finished, and those that a resumed session continues | `maxPendingPublishes`, 32 | `maxPendingPublishBytes`, 1 MiB | `publish()` rejects with `ERR_MQTT_CAPACITY`. With `wait: true` it waits, unless the publication is larger than the limit. |
| [Node outbox](outbox.md#bound-the-backlog) additions being committed | `maxPendingAdds`, 64 | `maxPendingBytes`, 4 MiB | `add()` rejects with `ERR_MQTT_CAPACITY` or waits with `wait: true`. |
| Node outbox additions waiting for space | `maxWaitingAdds`, 1,024 | `maxWaitingBytes`, 4 MiB | A new entry rejects with `ERR_MQTT_CAPACITY`. |
| Calls of `publish()` with `wait: true` | `maxWaitingPublishes`, 1,024 | `maxWaitingPublishBytes`, 1 MiB | `publish()` rejects with `ERR_MQTT_CAPACITY`. |
| QoS 1 and QoS 2 publications that the broker has not acknowledged | The smaller of `maxPendingPublishes` and the broker's Receive Maximum | Part of `maxPendingPublishBytes` | The next publication waits for an acknowledgment (MQTT-3.3.4-7). |
| Filters of `subscribe()`, `subscribeMany()` and `unsubscribe()` calls until the SUBACK or UNSUBACK arrived and the write of the packet completed | `maxPendingSubscriptions`, 32 | `maxPendingSubscriptionBytes`, 1 MiB | The call rejects with `ERR_MQTT_CAPACITY`. A `subscribeMany()` call takes one place for each filter. |
| Pings | 1 | 2 bytes | A second `ping()` rejects with `ERR_MQTT_CAPACITY`. While the client pings by itself, `ping()` shares that answer. |
| Packet Identifiers of unfinished QoS 1, QoS 2, SUBSCRIBE and UNSUBSCRIBE exchanges | 65,535 | A number for each | The call rejects with `ERR_MQTT_CAPACITY`. |
| Topic names behind outgoing Topic Aliases | `outboundTopicAliasMaximum`, 0, and at most the broker's Topic Alias Maximum | 65,535 for each name | The client sends the full topic name. |
| Bytes that the socket has not sent | None | `maxBufferedBytes`, 1 MiB, of which `reservedControlBytes` are for packets other than PUBLISH: 128 KiB, or a quarter of the total when that is less | `publish()` rejects with `ERR_MQTT_CAPACITY`. With `wait: true` it waits when the packet can fit later. A control packet that does not fit ends the session with `ERR_MQTT_TRANSPORT`. |

[Outgoing publication admission](outgoing-admission.md) and [native write admission](native-write-reserve.md) describe how the client counts. A session state holds a copy of each unfinished QoS 1 and QoS 2 publication of the first row, and only the topic once a QoS 2 publication has its PUBREC. A client that resumes sends them again before new ones, and they keep their place until the broker acknowledges them. When the new client has lower limits than the old one, the stored publications can exceed them. They still go out (MQTT-4.4.0-1), and new publications wait or reject until there is room.

## Incoming data

| What waits | Limit in items | Limit in bytes | When the limit is reached |
| --- | --- | --- | --- |
| QoS 1 and QoS 2 messages, including all [running deliveries](qos1-receive.md#parallel-delivery) | `receiveMaximum`, 16, and one more while an acknowledgment is being written | `receiveMaximum` times `maxPacketBytes` | The broker has to wait (MQTT-3.3.4-9). A broker that sends more ends the session with reason code 0x93. |
| Messages of every QoS that wait for a [batch](qos1-receive.md#batches) to start, when you use one | `maxWaitingItems`, 16,384 | `maxWaitingItems` times `maxPacketBytes` | The session ends with `ERR_MQTT_RECEIVE_LIMIT`. |
| Requests that wait for an answer, for each [requester](request-response.md) | `maxPending`, 32 | A copy of each payload until its publication ends | `request()` rejects with `ERR_MQTT_CAPACITY`. |
| An incomplete packet | 1 | `maxPacketBytes`, 1 MiB | The session ends with `ERR_MQTT_RECEIVE_LIMIT`. The broker [learns the limit](tcp-packet-input.md#maximum-packet-size-in-connect) when the caller sets it. |
| An incoming WebSocket message | 1 | `maxWebSocketMessageBytes`, twice `maxPacketBytes` | The session ends with `ERR_MQTT_RECEIVE_LIMIT`. |
| Packet Identifiers of incoming QoS 2 messages before PUBREL, with the state of each delivery | `receiveMaximum` for each connection, and 65,535 in a session state | A number for each | The broker has to wait, as in the first row. |
| Topic names behind incoming Topic Aliases | `inboundTopicAliasMaximum`, 0 | 65,535 for each name | The session ends with reason code 0x94. |

With parallel delivery the work queue and the waiting replies share the receive window. Finishing a handler makes room for another handler. It does not admit another message from the broker until PUBACK or PUBCOMP. A repeated QoS 2 PUBLISH can queue one more PUBREC per open exchange. It keeps only the identifier. Copies made for [overlapping handlers](subscription-handlers.md#several-handlers-for-one-message) and data retained by application code cost extra.

QoS 0 messages do not wait in the client. It calls `onMessage` while it reads and does not wait for a promise that the handler returns. An `async` handler for QoS 0 can therefore run many times at once, and the application has to limit that work. [`batch`](qos1-receive.md#batches) does it with one call at a time and a limit for the messages that wait. A rejection ends the session, even if the client has already delivered more messages. A handler that blocks the thread stops the client from reading. TCP then slows the broker down, and the broker drops or queues messages by its own rules. Use QoS 1 when a slow handler must not lose messages.

## What the client cannot limit

- The operating system buffers bytes that the socket accepted. On Linux that can be several megabytes for a loopback connection. A ping waits behind these bytes, so a full buffer on a slow link delays its answer. On the slow QoS 0 link below, the slowest answer took about 2 seconds.
- A page has no way to stop reading a WebSocket while it is idle. While its thread is busy, messages wait in the browser. Chromium 159 took [4 MiB in that case](websocket-comparison.md#websocketstream) and then made the server wait.
- Promises, `AbortSignal` objects and the strings of the application take memory beside the bytes in the tables.

## Sustained pressure

The [benchmark](../test/bench/sustained-pressure.ts) runs the packed Node TCP client on Node 26.13.0 against Mosquitto 2.0.22, on a laptop with an i7-7500U. MQTT.js 5.18.1 runs the same scenarios with `noDelay` on its socket. Payloads have 1 KiB, except 16 KiB in the QoS 0 cuts. Each number is the largest of three runs. The link and reader scenarios run for 5 seconds, and the last one cuts 30 connections. A number counts the heap and the buffers above the level before the scenario, after a full garbage collection.

| Scenario | QoS | mqtt peak | mqtt after | MQTT.js peak | MQTT.js after |
| --- | --- | ---: | ---: | ---: | ---: |
| Slow link | 0 | 2.3 MiB | 0.5 MiB | 112.2 MiB | 0.4 MiB |
| Slow link | 1 | 0.8 MiB | 0.5 MiB | 152.2 MiB | 0.8 MiB |
| Slow link with `wait: true` | 0 | 4.1 MiB | 0.5 MiB | not offered | not offered |
| Slow link with `wait: true` | 1 | 4.0 MiB | 0.5 MiB | not offered | not offered |
| Slow reader | 0 | 0.2 MiB | not measured | 0.4 MiB | not measured |
| Slow reader | 1 | 0.6 MiB | not measured | 0.6 MiB | not measured |
| Cut link, 30 times | 0 | not measured | 0.6 MiB | not measured | below the start |
| Cut link, 30 times | 1 | not measured | 0.5 MiB | not measured | below the start |

- Slow link: the application offers 10 MiB per second and the link takes 2. This client refused about 75% of the QoS 0 and 84% of the QoS 1 publications with `ERR_MQTT_CAPACITY`. MQTT.js accepted all of them and held up to 46,000 at once. An application that uses MQTT.js has to count its unfinished calls itself.
- Slow link with `wait: true`: the waiting publications hold 1 MiB of payload. The limits count encoded bytes and leave out the promises and objects of each call, so the peak is higher.
- Slow reader: the handler takes 0.5 ms of CPU time at QoS 0 and waits 1 ms at QoS 1. Neither client collects messages in its own memory. The benchmark does not show where the rest waited or whether the broker dropped any.
- Cut link: the link stops, the application publishes 8,000 messages, and the connection drops. After 30 cuts every one of the 240,000 calls of this client had settled. With MQTT.js at QoS 0, 232,200 of the 240,000 calls were still open at the end of the run. This client kept at most 0.6 MiB after the cuts. The memory of MQTT.js ended 4 MiB below the start, so this benchmark cannot tell how much its open calls hold.

With `wait: true` at QoS 0, a run of 12 seconds left as much memory behind as a run of 3 seconds, 0.6 MiB.

Run a scenario next to an installed package. The broker configuration needs `max_queued_messages 0`.

```sh
MQTT_TEST_PORT=18882 MQTT_TEST_SCENARIO=link MQTT_TEST_QOS=1 node --expose-gc bench/sustained-pressure.ts
```

`MQTT_TEST_SCENARIO` is `link`, `reader` or `cut`. Set `MQTT_TEST_WAIT=1` to publish with `wait: true`, and `MQTT_TEST_MQTTJS` to the entry of an installed MQTT.js to compare it. [The runner](../test/bench/sustained-pressure.ts)

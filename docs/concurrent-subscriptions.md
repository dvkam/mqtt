# Bounded concurrent subscriptions

The supported TCP, Node WebSocket, browser and custom byte transport clients can run several subscribe and unsubscribe requests concurrently. Each request reserves a packet identifier and waits for its own SUBACK or UNSUBACK. Reversed acknowledgment order does not complete the wrong request. Ping retains a separate, unnumbered response slot.

```ts
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'concurrent-dashboard',
  maxPendingSubscriptions: 8,
  maxPendingSubscriptionBytes: 65536,
}).connect();

try {
  await Promise.all([client.subscribe('sensors/+/temperature'), client.subscribe('sensors/+/humidity'), client.ping()]);
} finally {
  await client.disconnect();
}
```

Import `createTcpClient` from `durable-mqtt`. Use the same limits with `createWebSocketClient` from `durable-mqtt/ws`, `createBrowserClient` from `durable-mqtt/browser` or `createTransportClient` from `durable-mqtt` or `durable-mqtt/portable`.

## Subscription options

`subscribe()` accepts these options beside `qos` and [`onMessage`](subscription-handlers.md). An entry of `subscriptions` in the reconnecting client accepts them too.

| Option | Effect |
| --- | --- |
| `noLocal: true` | The broker does not send back what this client publishes itself. MQTT does not allow it for a `$share/` filter. |
| `retainAsPublished: true` | `message.retain` has the value that the publisher set. Without it, `retain` is true only for a stored message that the broker sends because of the SUBSCRIBE. |
| `retainHandling` | When the broker sends its retained messages for the filter. 0 is for every SUBSCRIBE and the default, 1 only when the subscription did not exist, and 2 never. |

```ts
await client.subscribe('rooms/+/state', { retainHandling: 1, noLocal: true });
```

The CONNACK can say that the broker supports no wildcard filters or no shared subscriptions. `subscribe()` then rejects such a filter with `ERR_MQTT_INVALID_ARGUMENT` and sends nothing. `session.connection.wildcardSubscriptionAvailable` and `sharedSubscriptionAvailable` have the values.

## Several filters in one call

`subscribeMany(session, topics, options)` subscribes to several filters with the same options. It resolves with one outcome for each filter, in the order of `topics`. Import it from `durable-mqtt`, `durable-mqtt/browser` or `durable-mqtt/portable`.

```ts
import { createTcpClient, subscribeMany } from 'durable-mqtt';

const client = await createTcpClient({ host: 'localhost', clientId: 'dashboard', onMessage() {} }).connect();
const outcomes = await subscribeMany(client, ['sensors/+/temperature', 'sensors/+/humidity'], { qos: 1 });
for (const outcome of outcomes) {
  if ('error' in outcome) console.warn(`${outcome.topic} was refused`, outcome.error);
  else console.log(`${outcome.topic} got QoS ${String(outcome.result.grantedQos)}`);
}
```

An outcome has `topic` and either `result` or `error`. `result` is the `SubscribeResult` that `subscribe()` returns. For a filter that the broker refuses, `error` is the `MqttError` that `subscribe()` rejects with. Its code is `ERR_MQTT_REFUSED`, `fatal` is false and `reasonCode` is the reason code of the filter in the SUBACK. For a session from another copy of the package, `error` is an instance of that copy's `MqttError`, so check `code` rather than `instanceof`. The other filters keep their grants. A SUBACK carries one Reason String and one set of User Properties for all its filters, so every outcome of one SUBSCRIBE has the same ones, also a granted filter. A SUBACK answers each filter on its own (MQTT 5 section 3.9.3), so the refusal of one filter does not fail the call, and the caller sees which filter the broker refused. The `connected` event of the [reconnecting client](reconnect.md) reports its `subscriptions` in a similar form, where `error` can be any rejection of `subscribe()`.

Every other error rejects the call, also an `ERR_MQTT_REFUSED` with `fatal` true, which ended the session. When several filters fail, the call rejects with the error of the first of them in `topics`, after every filter settled. A rejected call can therefore have subscribed some filters.

Two checks always run before anything is sent: `topics` must be an array, and no filter may appear twice. The checks of each filter and of the options run before anything is sent only for one SUBSCRIBE without `onMessage`, described below.

A filter that appears twice would replace its own subscription (MQTT 5 section 3.8.4), so its result would say nothing about the first one. An empty list resolves with an empty array and sends nothing. The call copies `topics` and reads each option once, so a change to the array or to the options during the call does not change what it sends.

Without `onMessage` in the options, a built-in session sends one SUBSCRIBE that carries every filter (MQTT 5 section 3.8.3), with one Packet Identifier and one acknowledgment. When a filter is invalid, the CONNACK rules it out because the broker supports no wildcard or no shared subscriptions, the options are invalid or the SUBSCRIBE does not fit a limit below, nothing is sent and no filter is subscribed.

With `onMessage`, the call makes one `subscribe()` call for each filter, as separate calls would. When the broker supports Subscription Identifiers, the client gives each filter with a handler an identifier of its own to route the messages, and a SUBSCRIBE carries at most one (MQTT 5 section 3.8.2.1.2). Filters that shared one identifier could not be told apart. A message that matches two of them, such as `a/b` for `a/+` and `a/b`, would reach the handler twice for each of its copies. Mosquitto 2.0.22 and EMQX 6.3.4 send a copy for each matching subscription, so it would arrive four times instead of twice. Each `subscribe()` call checks its own filter, the options and its own place. A call with an invalid filter, a filter that the CONNACK rules out or a filter for which no place is left therefore rejects, but the valid filters before and after that one can be subscribed. The same holds for a session of your own, a wrapper and a session from another copy of the package.

Each filter takes one place of `maxPendingSubscriptions`. A filter keeps its place until the broker answered it and the write of its SUBSCRIBE completed. A call that is refused before anything is sent holds no place and no Packet Identifier. With the default limit of 32 and no other pending subscription, 33 filters behave as follows:

```ts
import { createTcpClient, subscribeMany } from 'durable-mqtt';

const client = await createTcpClient({ host: 'localhost', clientId: 'rooms', onMessage() {} }).connect();
const rooms = Array.from({ length: 33 }, (_, index) => `rooms/${String(index)}/state`);
// One SUBSCRIBE with 33 filters does not fit, so nothing is sent.
await subscribeMany(client, rooms).catch((error: unknown) => console.warn('no filter subscribed', error));
// 33 subscribe() calls: the first 32 are sent, and the last one rejects with ERR_MQTT_CAPACITY.
await subscribeMany(client, rooms, { onMessage() {} }).catch((error: unknown) => console.warn('32 filters subscribed', error));
await client.disconnect();
```

Raise `maxPendingSubscriptions` for longer lists. The SUBSCRIBE of a call without `onMessage` counts toward `maxPendingSubscriptionBytes` and toward the broker's Maximum Packet Size as a whole. Some brokers limit the filters in one SUBSCRIBE. AWS IoT Core, for example, documents 8. Split longer lists for such a broker.

A filter that the broker granted is part of the session as if `subscribe()` had made it. A [session file](session-file.md) or session state records it in the same way. The reconnecting client still restores the entries of its `subscriptions` option one by one.

`ClientSession` has no method for several filters, so a session type of your own or a test double needs nothing new. For such a session `subscribeMany()` calls its `subscribe()` once for each filter, also without `onMessage`. A built-in session sends one SUBSCRIBE only while its `subscribe` is the session's own function. A wrapper that replaces `subscribe()` therefore gets one call for each filter, and a copy that keeps `subscribe`, such as `{ ...session }`, still sends one SUBSCRIBE.

MQTT.js 5.18.1 also sends several filters in one SUBSCRIBE, or in several with `subscribeBatchSize`. When the broker refuses any filter, it fails the whole call with the error of that reason code, and the caller has to read the SUBACK packet to find the filter. Eclipse Paho for Python 2 passes the list of reason codes, one for each filter, to `on_subscribe`.

## Limits

| Option                      | Default | Meaning                                                                      |
| --------------------------- | ------: | ---------------------------------------------------------------------------- |
| maxPendingSubscriptions     |      32 | Maximum filters in reserved subscription exchanges, from 1 through 65,535    |
| maxPendingSubscriptionBytes | 1048576 | Sum of their complete encoded MQTT 5 SUBSCRIBE and UNSUBSCRIBE request sizes |

Both values must be safe integers within their stated range. The byte limit must be positive. Factories validate and capture the values when connection starts, before native resource acquisition. Mutating the caller's settings during opening does not change them. Custom byte transport factories validate before calling `open`.

An excess request rejects with an `MqttError` whose code is `ERR_MQTT_CAPACITY` and whose `fatal` is `false`. It reserves no identifier, creates no operation timer and does not call the packet transport. There is no waiting queue. Other exchanges continue, and the caller may retry when capacity becomes available.

Ordinary filter validation runs first. An established terminal failure or an already-started disconnect retains its existing precedence. Validation can allocate temporary encoded strings and filter levels. These limits describe retained encoded request bytes and the count of filters, not JavaScript heap usage or total allocation.

For the one-filter SUBSCRIBE profile, Remaining Length is six plus the filter's UTF-8 byte length. For UNSUBSCRIBE it is five plus the filter's UTF-8 byte length because it has no subscription options byte. The complete charge adds the first header byte and Remaining Length encoding. It includes the packet identifier, Property Length, Topic Filter length and subscription options byte. A SUBSCRIBE with several filters has three bytes for the packet identifier and Property Length, and three bytes plus the UTF-8 byte length for each filter. A subscription with a [handler](subscription-handlers.md) adds a Subscription Identifier of two to five bytes. The accounting excludes TLS/WS framing, broker properties, native queues and application-held data. Those resources have separate limits.

## Completion and failure

The client registers the reservation before sending, so a synchronous custom-transport SUBACK is safe. Only the expected acknowledgment kind with the reserved identifier can complete the request. Wrong identifiers and other packet kinds do not complete that subscription at the core seam. The first matching result wins, and the client snapshots its scalar result rather than retaining the entire broker packet.

With a [session file](session-file.md), a QoS 1 or 2 SUBSCRIBE waits for the file to record the requested QoS. The wait counts toward `timeoutMs` and holds the request's identifier and capacity. Later SUBSCRIBE, UNSUBSCRIBE and PUBLISH packets wait behind it until the write starts. They need no SUBACK to proceed.

A subscription change retains its identifier and byte charge until both its actual send and matching acknowledgment settle. Neither an early acknowledgment nor an early write callback releases capacity alone. A legal refusal rejects only that request after send settlement and exposes its numeric reason. A QoS 0 request accepts grant 0. A QoS 1 request with an [inbound handler](qos1-receive.md) accepts grant 0 or 1. UNSUBACK reason 0 or 17 succeeds.

An invalid first matching SUBACK or UNSUBACK retires the session before admitting more work. An absent identifier or unreadable result shape uses Malformed Packet 0x81. A zero or out-of-range identifier, a nonempty result count other than the number of filters, a disallowed reason byte or a grant above the requested QoS uses Protocol Error 0x82. Identifier validation runs before matching. Unknown valid IDs, wrong ACK kinds and duplicate results for an already accepted lease do not complete a request. [MQTT 5 sections 2.2.1, 3.8–3.11 and 4.13](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

After accepting CONNACK, the client tries to write one reasoned DISCONNECT within the operation deadline before forced closure. While waiting for CONNACK it submits the notice and closes immediately. During the drain it can still report an error until it writes DISCONNECT. Pending callers retain the first Error instance.

Both built-in decoders report reserved SUBACK and UNSUBACK reason bytes as 0x82. The browser decoder also reports a zero identifier as 0x82 and an empty results list as 0x81. Node delivers those fields to the session for the same validation. The Node mapping for reserved reason bytes uses the pinned mqtt-packet parser diagnostics. Other decoder failures retain the adapter close path.

The browser dispatches complete packets before a later decoder error. An earlier CONNACK refusal keeps its reason and stops the batch. A successful CONNACK lets the session attempt a reasoned DISCONNECT for a classified acknowledgment error. The browser stops dispatch when the session removes its listener. Broader parser diagnostics remain under #9.

A subscription send rejection can mean that bytes reached the peer. The client retires the session, rejects other operations with its first failure and requests forced closure. It does not reuse that session's identifiers. A timeout or connection failure also retires all pending subscription ownership. Graceful disconnect rejects unfinished exchanges. A late acknowledgment or send callback cannot reactivate the session.

The browser codec supports ordinary filters. The session rejects a browser request for a shared filter before reservation. The Node adapters keep shared-filter support. A custom byte transport can declare the same restriction with `supportsSharedSubscriptions: false`.

Identifiers use the range 1 through 65,535. Allocation wraps and skips occupied identifiers. Each release owns its entry identity. An old callback cannot delete a newer entry after numeric identifier reuse. A local identity token cannot distinguish an arbitrary stale same-kind wire acknowledgment after legitimate reuse within one connection. This design assumes the peer follows MQTT exchange and ordering rules. Reconnect generation fencing remains separate work under #12.

The native [control reserve](native-write-reserve.md), [publication admission](outgoing-admission.md), subscription pool and ping response fence describe different resources. Concurrent subscriptions preserve native write order. [Outbound QoS 1 publications](qos1-publish.md) share the identifier allocator and own separate negotiated quota.

## Verification

The initial four regressions failed on the previous implementation. Focused tests cover both completion orders, reversed and wrong-kind replies, duplicate results, refusal, count/byte rejection, timeout, disconnect and uncertain sends. A full-range test keeps ID 1 occupied while allocation wraps and reuses ID 2. It also checks exhaustion and an old release after reuse. TCP, Node WS and browser wire fixtures independently exercise count and byte limits during mutable-option handoff. Packed Mosquitto fixtures run concurrent subscriptions through the installed public clients.

The SubscriptionOwnership model separates reservation, send completion, acknowledgment, successful release, old cleanup and terminal retirement. It uses three abstract identifiers and three lease identities, a two-entry limit, a three-unit byte budget and one- or three-unit request charges. It checks entry/byte bounds, ownership until completion, no early release, kind correlation and no new admission after retirement. Free-ID selection abstracts the numeric cursor. Concrete tests establish wraparound, UTF-8 arithmetic and the full identifier range.

The model assumes synchronous JavaScript state changes and conforming peer/session ordering. It checks safety without a liveness or scheduling guarantee. It excludes refusal codes, payload bytes, native buffers, physical closure and arbitrary stale same-kind wire frames after valid ID reuse. The existing lifecycle models retain their earlier scope. The [allocator comparison](baseline/packet-id-allocator.md) measures both sparse and nearly full ownership. See [inbound QoS 1](qos1-receive.md) for the receive window and delivery contract.

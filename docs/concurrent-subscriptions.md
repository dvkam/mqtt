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

## Multi-topic subscribe and unsubscribe

Use `subscribeMany(topics, options)` and `unsubscribeMany(topics)` to subscribe or unsubscribe a non-empty list of filters in one packet instead of one packet per filter. Combining filters saves per-packet framing and reduces multiple round trips to one.

```ts
const grants = await client.subscribeMany(['sensors/+/temperature', 'sensors/+/humidity'], { qos: 1 });
const removed = await client.unsubscribeMany(['sensors/+/temperature', 'sensors/+/humidity']);
```

`subscribeMany()` applies the same `qos`, subscription flags and optional `onMessage` handler to every filter in `topics`, and returns one `SubscribeResult` per filter in wire order. `unsubscribeMany()` returns one `UnsubscribeResult` per filter in wire order. When the broker refuses one or more filters in a batch, the client still settles each accepted filter's route and delivery QoS, rolls back each refused filter and rejects the call with `ERR_MQTT_REFUSED` carrying the first refusal reason code. An empty list rejects with `ERR_MQTT_INVALID_ARGUMENT` before writing anything.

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

## Limits

| Option                      | Default | Meaning                                                                      |
| --------------------------- | ------: | ---------------------------------------------------------------------------- |
| maxPendingSubscriptions     |      32 | Maximum reserved subscription exchanges, from 1 through 65,535               |
| maxPendingSubscriptionBytes | 1048576 | Sum of their complete encoded MQTT 5 SUBSCRIBE and UNSUBSCRIBE request sizes |

Both values must be safe integers within their stated range. The byte limit must be positive. Factories validate and capture the values when connection starts, before native resource acquisition. Mutating the caller's settings during opening does not change them. Custom byte transport factories validate before calling `open`.

An excess request rejects with an `MqttError` whose code is `ERR_MQTT_CAPACITY` and whose `fatal` is `false`. It reserves no identifier, creates no operation timer and does not call the packet transport. There is no waiting queue. Other exchanges continue, and the caller may retry when capacity becomes available.

Ordinary filter validation runs first. An established terminal failure or an already-started disconnect retains its existing precedence. Validation can allocate temporary encoded strings and filter levels. These limits describe retained encoded request bytes and exchange count, not JavaScript heap usage or total allocation.

For a one-filter SUBSCRIBE packet, Remaining Length is six plus the filter's UTF-8 byte length. For UNSUBSCRIBE it is five plus the filter's UTF-8 byte length because it has no subscription options byte. Multi-filter packets start with three bytes (two for the packet identifier and one for Property Length) plus three bytes and the UTF-8 length for each SUBSCRIBE filter, or two bytes and the UTF-8 length for each UNSUBSCRIBE filter. The complete charge adds the first header byte and Remaining Length encoding. A subscription with a [handler](subscription-handlers.md) adds a Subscription Identifier of two to five bytes. The accounting excludes TLS/WS framing, broker properties, native queues and application-held data. Those resources have separate limits.

## Completion and failure

The client registers the reservation before sending, so a synchronous custom-transport SUBACK is safe. Only the expected acknowledgment kind with the reserved identifier can complete the request. Wrong identifiers and other packet kinds do not complete that subscription at the core seam. The first matching result wins, and the client snapshots its scalar result rather than retaining the entire broker packet.

With a [session file](session-file.md), a QoS 1 or 2 SUBSCRIBE waits for the file to record the requested QoS. The wait counts toward `timeoutMs` and holds the request's identifier and capacity. Later SUBSCRIBE, UNSUBSCRIBE and PUBLISH packets wait behind it until the write starts. They need no SUBACK to proceed.

A subscription change retains its identifier and byte charge until both its actual send and matching acknowledgment settle. Neither an early acknowledgment nor an early write callback releases capacity alone. A legal refusal rejects only that request after send settlement and exposes its numeric reason. A QoS 0 request accepts grant 0. A QoS 1 request with an [inbound handler](qos1-receive.md) accepts grant 0 or 1. UNSUBACK reason 0 or 17 succeeds.

An invalid first matching SUBACK or UNSUBACK retires the session before admitting more work. An absent identifier or unreadable result shape uses Malformed Packet 0x81. A zero or out-of-range identifier, a nonempty result count that does not match the number of filters sent in that packet, a disallowed reason byte or a grant above the requested QoS uses Protocol Error 0x82. Identifier validation runs before matching. Unknown valid IDs, wrong ACK kinds and duplicate results for an already accepted lease do not complete a request. [MQTT 5 sections 2.2.1, 3.8–3.11 and 4.13](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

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

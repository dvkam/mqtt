# Handlers for one subscription

`subscribe()` accepts an `onMessage` handler for the messages of that subscription. `onMessage` in the client options receives every message that no subscription handler takes.

```ts
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'dashboard',
  onMessage: (message) => console.log('Other message', message.topic),
}).connect();

await client.subscribe('sensors/+/temperature', {
  onMessage: (message) => console.log(message.topic, message.payload.toString()),
});
await client.subscribe('alerts/#', {
  qos: 1,
  onMessage: async (message) => {
    await store(message);
  },
});
```

A handler receives the messages of every QoS, and `message.qos` says which one it was. A subscription at QoS 1 or QoS 2 needs a handler of its own or `onMessage` in the client options. A client with only subscription handlers refuses or drops a message that belongs to none of them. That can be a message which the broker still had queued when the UNSUBACK arrived. Set [`onDiagnostic`](recipes/using-logs-to-debug.md) to learn about it, or `onMessage` to receive it. [A message without a handler](qos1-receive.md#a-message-without-a-handler) has the details.

## When a handler starts and ends

- The handler takes effect when the client reads the SUBACK. A message that the broker sends before it, such as a retained one, already reaches the handler. When two `subscribe()` calls for one new filter wait at the same time, such a message goes to the handler of the first one. If the broker refuses the subscription, there is no handler.
- If the connection ends before the SUBACK, `subscribe()` rejects, but the broker can hold the subscription. The handler of a new filter then stays with the session, so that a resumed session does not lose its messages. Subscribe again to get an answer.
- `unsubscribe()` ends it when the client reads the UNSUBACK. You can call and await `unsubscribe()` inside the handler.
- A second `subscribe()` with the same filter replaces the handler, or removes it when it names none. The old handler stays until the broker accepts the new subscription.
- The client chooses the handlers of a message when the message arrives. A QoS 1 or QoS 2 message can wait while an earlier one is handled. It still goes to those handlers when their subscription ended or got another handler in the meantime. A handler can therefore run after `unsubscribe()` fulfilled.

## Several handlers for one message

With [parallel delivery](qos1-receive.md#parallel-delivery), these handlers together occupy one place in the limit. The same handler can run for several messages at once.

When filters overlap, every matching handler gets the message. Each one gets its own object with its own `payload` and `correlationData`, so it can change them. The arrays in `userProperties` and `subscriptionIdentifiers` are read-only, and the handlers share them.

At QoS 1 and QoS 2 the client sends the acknowledgment after all of them succeeded. They run at the same time. When one fails, the client waits for the others and then ends the session without the acknowledgment. The broker can deliver the message again after a resumed session, also to the handlers that succeeded. A QoS 0 handler that throws or rejects ends the session too.

## How the client finds the handler

A SUBSCRIBE with a handler carries a Subscription Identifier when the broker supports them. The broker names the identifier in each PUBLISH for the subscription, so the client looks the handler up directly. It also checks that the filter matches the topic. A filter keeps its identifier until its subscription ends, also when it gets another handler. `subscribeMany()` with a handler assigns one shared Subscription Identifier to all filters in the packet when none have conflicting existing identifiers and the session does not use per-filter session-file hashes, so messages are still routed to each matching filter without extra SUBSCRIBE packets. Every SUBSCRIBE without a handler stays without an identifier. When the session has one, a PUBLISH without an identifier belongs to it and goes to the handler in the client options. A filter that got its identifier only later can still have stored messages without one. They reach its handler when the client options have none.

Some brokers do not support identifiers. `session.connection.subscriptionIdentifiersAvailable` is then false, and the client compares each topic with every filter that has a handler. Two things differ then:

- MQTT lets a broker send one copy of a message for each overlapping subscription. The client cannot tell which copy is for which subscription, so each matching handler gets every copy.
- The time per message grows with the number of filters.

[The benchmark](../test/bench/subscription-handlers.ts) delivers QoS 0 messages of 16 bytes without a socket. Each run takes the median of 15 rounds. The table has the median and the range of 4 runs on Node 26.13.0 and an i7-7500U with two cores.

| Handler | Filters with a handler | Median in µs per message | Range |
| --- | ---: | ---: | ---: |
| Client options, no handler per subscription | 0 | 2.0 | 1.6 to 2.2 |
| Found by identifier | 1 | 2.4 | 2.3 to 2.6 |
| Found by identifier | 100 | 2.5 | 2.1 to 2.5 |
| Found by comparing filters | 1 | 2.3 | 2.2 to 2.4 |
| Found by comparing filters | 10 | 3.1 | 3.1 to 3.2 |
| Found by comparing filters | 100 | 11.8 | 11.6 to 12.1 |

The client keeps the handler with its filter, whatever the number of subscriptions, so bound the filters that you subscribe to from untrusted input. The identifier adds two to five bytes to the SUBSCRIBE, which count toward `maxPendingSubscriptionBytes` and the broker's Maximum Packet Size.

## Handlers and reconnecting

The handlers belong to the MQTT session. A session that the broker resumed delivers to its subscriptions without a new SUBSCRIBE, so a [`sessionState`](reconnect.md#resuming-the-session) keeps the handlers for the next connection. They end when the broker starts a new session.

`createReconnectingClient` takes the handler in its subscription list:

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'worker', onMessage: handle },
  { subscriptions: [{ topic: 'commands/#', qos: 1, onMessage: (message) => run(message) }] },
);
```

A message that the broker stored for an earlier subscription to the same filter goes to the handler that the filter has now. MQTT lets the broker send such a message with the identifier of the old or the new subscription (section 3.8.4), and the client uses one number for both.

### After a process restart

With a [session file](session-file.md) the broker can deliver to the subscriptions of the earlier process as soon as it accepted the connection. Give their handlers to the file, so that they are there in time.

```ts
import { createTcpClient, type MessageHandler } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

const onMessage: MessageHandler<Buffer> = (message) => run(message);
await using file = await openSessionFile('./worker.db', { handlers: [{ topic: 'commands/#', onMessage }] });
const session = await createTcpClient({
  host: 'localhost',
  clientId: 'worker',
  sessionState: file,
  sessionExpiryInterval: 3600,
}).connect();
await session.subscribe('commands/#', { qos: 1, onMessage });
```

Subscribe on every start, as in the example. The earlier process could have stopped before its SUBSCRIBE, and MQTT lets a client repeat a subscription.

A reconnecting client with `resume: true` takes the handlers from its `subscriptions`, so it needs no `handlers`. Only the first client that resumes the session after the file opened does this. For a later client, a filter gets its handler when the broker accepts the SUBSCRIBE. If you pass `handlers`, they are the whole list, and the client treats every other filter in `subscriptions` as new. Two different functions for one filter are an `ERR_MQTT_INVALID_ARGUMENT`. In both cases name every filter that the earlier process gave a handler. The file does not record the filters, so the client cannot tell that one is missing. A message of a missing one is [a message without a handler](qos1-receive.md#a-message-without-a-handler) unless `onMessage` in the client options receives it.

With a session file, the identifier of a filter is the FNV-1a hash of its UTF-8 bytes in the range of identifiers. A restarted process therefore finds the same handler without a record of the number. Such an identifier takes up to 4 bytes in each PUBLISH, while other sessions count from 1. Two filters can have the same hash. With 100 filters the chance is about 1 in 54,000. The client then compares the topic with both. Only if both match one topic and the broker sends a copy for each of them, each handler gets the message twice.

A message without an identifier can belong to a subscription that the earlier process made without a handler. It goes to `onMessage` in the client options. Without that option the client compares the topic with every filter that has a handler, as it does when the broker supports no identifiers.

The broker can change its support for identifiers between two connections of one session. When it had none before, the subscriptions of the earlier connection have no identifier. If such a filter overlaps with a newer one, the broker can send one copy that names only the newer subscription. The client then calls only the newer handler, because it cannot know whether another copy follows. Subscribe to the older filters again to give them an identifier.

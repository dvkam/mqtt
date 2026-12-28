# Handlers for one subscription

`subscribe()` accepts an `onMessage` handler for the messages of that subscription. The handlers in the client options receive every message that no subscription handler takes.

```ts
import { createTcpClient } from 'mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'dashboard',
  onMessage: (message) => console.log('Other message', message.topic),
  onQosOneMessage: (message) => console.log('Other message', message.topic),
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

One handler receives the messages of every QoS, and `message.qos` says which one it was. The handlers in the client options still decide the highest QoS that the client can receive. A QoS 1 subscription needs `onQosOneMessage`, and a QoS 2 subscription needs `onQosTwoMessage` too, also when the subscription has its own handler. A message can always reach them, for example after the subscription ended.

## When a handler starts and ends

- The handler takes effect when the client reads the SUBACK. A message that the broker sends before it, such as a retained one, already reaches the handler. If the broker refuses the subscription, there is no handler.
- `unsubscribe()` ends it when the client reads the UNSUBACK. You can call and await `unsubscribe()` inside the handler.
- A second `subscribe()` with the same filter replaces the handler, or removes it when it names none. The old handler stays until the broker accepts the new subscription.
- The client chooses the handlers of a message when the message arrives. A QoS 1 or QoS 2 message can wait while an earlier one is handled. If its handler ended by then, it goes to the handler in the client options, never to a newer one.

## Several handlers for one message

When filters overlap, every matching handler gets the message. Each one gets its own object with its own `payload` and `correlationData`, so it can change them. The arrays in `userProperties` and `subscriptionIdentifiers` are read-only, and the handlers share them.

At QoS 1 and QoS 2 the client sends the acknowledgment after all of them succeeded. They run at the same time. When one fails, the client waits for the others and then ends the session without the acknowledgment. The broker can deliver the message again after a resumed session, also to the handlers that succeeded. A QoS 0 handler that throws or rejects ends the session too.

## How the client finds the handler

A SUBSCRIBE with a handler carries a Subscription Identifier when the broker supports them. The broker names the identifier in each PUBLISH for the subscription, so the client looks the handler up directly. It also checks that the filter matches the topic. Every SUBSCRIBE without a handler stays without an identifier. When the session has one, a PUBLISH without an identifier belongs to it and goes to the handler in the client options.

Some brokers do not support identifiers. `session.connection.subscriptionIdentifiersAvailable` is then false, and the client compares each topic with every filter that has a handler. Two things differ then:

- MQTT lets a broker send one copy of a message for each overlapping subscription. The client cannot tell which copy is for which subscription, so each matching handler gets every copy.
- The time per message grows with the number of filters.

[The benchmark](../test/bench/subscription-handlers.ts) delivers QoS 0 messages of 16 bytes without a socket. These are medians of 15 rounds on Node 26.13.0 and an i7-7500U with two cores.

| Handler                                     | Filters with a handler | Time per message in µs |
| ------------------------------------------- | ---------------------: | ---------------------: |
| Client options, no handler per subscription |                      0 |                   1.86 |
| Found by identifier                         |                      1 |                   1.94 |
| Found by identifier                         |                    100 |                   1.96 |
| Found by comparing filters                  |                      1 |                   2.19 |
| Found by comparing filters                  |                     10 |                   3.12 |
| Found by comparing filters                  |                    100 |                  12.17 |

The client keeps the handler with its filter, whatever the number of subscriptions, so bound the filters that you subscribe to from untrusted input. The identifier adds two to five bytes to the SUBSCRIBE, which count toward `maxPendingSubscriptionBytes` and the broker's Maximum Packet Size.

## Handlers and reconnecting

The handlers belong to the MQTT session. A session that the broker resumed delivers to its subscriptions without a new SUBSCRIBE, so a [`sessionState`](reconnect.md#resuming-the-session) keeps the handlers for the next connection. They end when the broker starts a new session. A process that restarts has none, and its messages go to the handlers in the client options until it subscribes again. With `adoptBrokerSession`, the broker can still hold messages with the identifiers of the earlier process. The client then starts its own identifiers at a random number between 1 and 268,435,455, so it is very unlikely that such a message reaches a new handler.

`createReconnectingClient` takes the handler in its subscription list:

```ts
const client = createReconnectingClient(createTcpClient, options, {
  subscriptions: [{ topic: 'commands/#', qos: 1, onMessage: (message) => run(message) }],
});
```

When a client subscribes again with the same filter and the same function, it keeps the identifier. Messages that the broker stored for the earlier subscription then still reach the handler. With another function, a message that still has the old identifier goes to the handler in the client options. MQTT also allows the broker to send such a message with the new identifier (section 3.8.4), and then the new handler gets it.

The broker can change its support for identifiers between two connections of one session. When it had none before, the subscriptions of the earlier connection have no identifier. If such a filter overlaps with a newer one, the broker can send one copy that names only the newer subscription. The client then calls only the newer handler, because it cannot know whether another copy follows. Subscribe to the older filters again to give them an identifier.

# Options

These tables list every option that the client factories, `createReconnectingClient` and the session calls accept. [A test](../test/options-reference.test.ts) compares them with the declarations, the comments and most default values in the source. The options of `publish()` have [their own table](publishing.md#options).

The client rejects an option name that it does not know with `ERR_MQTT_INVALID_ARGUMENT`. The message names the option but never its value, for example `Unknown MQTT client option "keepalive"`. TypeScript reports such a name only in an object literal, not in a variable. The check covers the following options:

- The options of the client factories, with the names inside `will` and `tls`. `connect()` rejects before the transport opens.
- The reconnect options and each entry of `subscriptions`. `createReconnectingClient` throws. It does not check the client options itself, because your own factory can take more of them.
- The options of `subscribe()`, `subscribeMany()`, `disconnect()` and `reauthenticate()`.
- The options of `openSessionFile`, `openOutbox`, `outbox.add()` and `outbox.drain()`, and each entry of `handlers`.
- The options of `batch`, `createRequester`, `request()`, `respond`, `scram` and `watchPageLifecycle`.

The client does not check the names in the options of `publish()`, so that you can [pass a received message](publishing.md#options). It does not check the names in the reply of a `respond` handler, and the [codec](codec.md) does not check the names in its options.

An unknown name with the value `undefined` counts as not given. The client reads an unknown option to see if it is `undefined`, so a getter with that name runs. The one exception is a TLS option such as `ca` beside `url`, which `createWebSocketClient` rejects with any value. Symbols are ignored too. The client options, the reconnect options, `tls` and the options of `request()` and `outbox.add()` also count the names that an object inherits. If you pass an instance of a class there, its getters and methods count, so give a helper method a `#` name. All other checks look only at the object's own enumerable names.

If one object of yours holds more than the client options, take out the client options before you pass them:

```ts
import { createTcpClient } from 'durable-mqtt';

const config = { host: '127.0.0.1', clientId: 'meter-7', floor: 2 };
const { floor, ...options } = config;
const session = await createTcpClient(options).connect();
await session.publish('meters/7/floor', String(floor));
await session.disconnect();
```

The column "Playground" says whether the [playground](../playground/README.md) uses the option.

## Client factories

The `authenticationMethod` and `authenticationData` fields of the [codec](codec.md#supported-profile) belong to packets. The [client options](connack-agreement.md) still reject them.

`createTcpClient`, `createWebSocketClient`, `createBrowserClient` and `createTransportClient` take these options. The last column names the clients when not all of them have the option.

| Option | Default | Playground | Meaning | Only in |
| --- | --- | --- | --- | --- |
| `clientId` | Required | Yes | The Client Identifier. With an empty string the broker assigns one. | |
| `host` | Required | No | The broker's host name or address | TCP |
| `port` | 1883 or 8883 with `tls` | No | The broker's port | TCP |
| `url` | Required | Yes | The `ws:` or `wss:` URL of the broker | WebSocket, browser |
| `tls` | None | No | [TLS settings](tcp-tls.md) of Node. A Cloudflare Worker takes [only `{}`](recipes/cloudflare-workers.md#what-is-different-from-node). | TCP, WebSocket |
| `agent` | None | No | The Node HTTP agent of the handshake, for example for a proxy | WebSocket |
| `headers` | None | No | Extra HTTP headers of the handshake | WebSocket |
| `authentication` | None | Yes | A provider from [durable-mqtt/auth](authentication.md) for this connection and its renewals | |
| `username` | None | Yes | The CONNECT User Name | |
| `password` | None | Yes | The CONNECT Password, a string or bytes | |
| `will` | None | Yes | A [message that the broker publishes](will-message.md) when the connection is lost | |
| `keepAlive` | 60 | Yes | [Keep Alive](deadlines.md#keep-alive) in seconds. 0 turns automatic pings off, unless the broker sets a Server Keep Alive. | |
| `cleanStart` | false for a session file and true otherwise | No | False asks the broker to [resume the session](reconnect.md#resuming-the-session). | |
| `sessionExpiryInterval` | 0 | No | Seconds that the broker keeps the session after the connection closed | |
| `sessionState` | None | No | The state of a session to continue, such as a [session file](session-file.md) | |
| `onMessage` | None | Yes | Receives every message that no [subscription handler](subscription-handlers.md) takes. A QoS 1 or QoS 2 subscription needs this handler or its own. | |
| `onSessionEnd` | None | Yes | Called once when the session [ends](public-types.md#session-end) | |
| `onDiagnostic` | None | Yes | Receives [packet and session events](recipes/using-logs-to-debug.md) without payloads | |
| `signal` | None | No | An `AbortSignal` that ends the connection | |
| `delivery` | one delivery at a time | Yes | [`parallel(n)` from `durable-mqtt/delivery`](qos1-receive.md#parallel-delivery) runs up to `n` QoS 1 and QoS 2 deliveries at once. Set `n` between 1 and `receiveMaximum`. [`batch`](qos1-receive.md#batches) needs it to collect more than one message. | |
| `receiveMaximum` | 16 | Yes | [Incoming QoS 1 and QoS 2 messages](qos1-receive.md#choosing-a-receive-maximum) that the broker may send before it waits for an acknowledgment | |
| `connectTimeoutMs` | 30,000 | Yes | Limit for [one connection attempt](deadlines.md) in milliseconds | |
| `timeoutMs` | 3,000 | No | Limit for [one operation](deadlines.md) of an open session in milliseconds | |
| `handlerTimeoutMs` | None | No | Limit for one handler call at QoS 1 or QoS 2 in milliseconds | |
| `maxPacketBytes` | 1 MiB | No | The largest [incoming packet](receive-limits.md) | |
| `maxWebSocketMessageBytes` | twice `maxPacketBytes` | No | The largest [incoming WebSocket message](receive-limits.md#packets-and-websocket-messages) | WebSocket, browser |
| `maxPendingPublishes` | 32 | No | [Publications](outgoing-admission.md) that are accepted and not finished | |
| `maxPendingPublishBytes` | 1 MiB | No | The sum of their packet sizes | |
| `maxWaitingPublishes` | 1,024 | No | Calls with `wait: true` that [wait for a place](outgoing-admission.md#waiting-for-admission) | |
| `maxWaitingPublishBytes` | 1 MiB | No | The sum of their packet sizes | |
| `maxPendingSubscriptions` | 32 | No | Filters of [`subscribe()`, `subscribeMany()` and `unsubscribe()` calls](concurrent-subscriptions.md) that are not finished. A place is free once the SUBACK or UNSUBACK arrived and the write of the packet completed. | |
| `maxPendingSubscriptionBytes` | 1 MiB | No | The sum of their packet sizes | |
| `maxBufferedBytes` | 1 MiB | No | Bytes that the [socket has not sent](native-write-reserve.md) | |
| `reservedControlBytes` | 128 KiB or a quarter of `maxBufferedBytes` | No | The part of that budget which publications cannot use. The default is the smaller of the two values. | |
| `outboundTopicAliasMaximum` | 0 | No | [Topic Aliases](outbound-topic-aliases.md) that the client assigns by itself | |
| `inboundTopicAliasMaximum` | 0 | No | [Topic Aliases](inbound-publication-validation.md) that the broker may assign | |

## Reconnecting client

The third argument of `createReconnectingClient` takes these options. [Reconnecting](reconnect.md)

| Option | Default | Playground | Meaning |
| --- | --- | --- | --- |
| `subscriptions` | None | No | The subscriptions to restore on each new session |
| `resume` | false | No | Continue one MQTT session across connections. Needs `sessionExpiryInterval`. |
| `initialDelayMs` | 1,000 | Yes | The ceiling of the first delay |
| `maxDelayMs` | 30,000 | No | The highest ceiling. It doubles until it gets there. |
| `maxAttempts` | `Infinity` | No | Limit on all attempts since the last stable session, including network failures and login refusals |
| `retryLogin` | None | No | Retry selected CONNACK reasons (0x86, 0x87 or 0x8C) with [fresh credentials](reconnect.md#fresh-credentials-for-each-attempt). To limit only refused logins, count them in `onReconnect`. |
| `stableAfterMs` | `maxDelayMs` | No | How long a session must last after `connected` to reset the attempt count |
| `createTimeoutMs` | 30,000 | No | How long a promise that `create` returned may take before the client retries |
| `random` | `Math.random` | No | A source of numbers in [0, 1) for the delay. The client stops with reason `fatal` when it throws. |
| `onReconnect` | None | Yes | Receives the `connected`, `retrying` and `stopped` events, and the outcome of resumed publications |

## `subscribe()`

An entry of `subscriptions` has the same options and a `topic`.

| Option | Default | Playground | Meaning |
| --- | --- | --- | --- |
| `qos` | 0 | Yes | The highest QoS for delivery. The broker can grant less. |
| `onMessage` | None | Yes | [A handler](subscription-handlers.md) for the messages of this subscription |
| `noLocal` | false | Yes | The broker does not send back what this client publishes. |
| `retainAsPublished` | false | Yes | Messages keep the retain flag that they were published with. |
| `retainHandling` | 0 | Yes | When the broker sends retained messages: 0 on every SUBSCRIBE, 1 for a new subscription, 2 never |

## `reauthenticate()`

[Renew authentication](authentication.md) without replacing the connection.

| Option | Default | Playground | Meaning |
| --- | --- | --- | --- |
| `signal` | None | No | An AbortSignal that cancels renewal. After an AUTH write it also ends the session. |
| `timeoutMs` | the client timeoutMs | No | Limit for the complete renewal in milliseconds |

## `disconnect()`

| Option | Default | Playground | Meaning |
| --- | --- | --- | --- |
| `drain` | true | Yes | Wait for active QoS 1 and QoS 2 publications |
| `drainTimeoutMs` | `timeoutMs` | No | Limit for that wait in milliseconds |
| `reasonCode` | 0 | Yes | 4 asks the broker to publish the [Will](will-message.md). |

## `watchPageLifecycle()`

| Option | Default | Playground | Meaning |
| --- | --- | --- | --- |
| `checkAfterMs` | 0 | No | Skip the check when the page was away for less time than this |
| `onReturn` | None | Yes | Receives the result of each [check](page-lifecycle.md) |

## Node outbox

[Outbox limits](outbox.md#bound-the-backlog) apply to each open file. The browser playground does not open files.

| Call | Option | Default | Meaning |
| --- | --- | --- | --- |
| `openOutbox()` | `maxWaitingAdds` | 1,024 | The number of additions that can wait for room |
| `openOutbox()` | `maxWaitingBytes` | 4 MiB | The combined charge of those additions |
| `add()` | `wait` | false | Wait for space in call order |
| `add()`, `drain()` | `signal` | None | Cancel a waiting addition or a [wait for collection](outbox.md#wait-for-collection) |

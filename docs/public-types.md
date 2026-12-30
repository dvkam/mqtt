# Public client types

## Public API freeze

The public API is declared frozen. Every change to the declarations that a consumer can reach needs an explicit review, including additions. A change to a type that a factory returns counts even if the package does not export the type by name.

`pnpm test:types` compares the emitted declarations with [the public API record](../test/public-api.txt) on Ubuntu and Windows. The [check](../lint/publicApi.ts) starts with each entry and condition in [package.json](../package.json). It follows aliases and references to other declarations in this package. It leaves out comments, private fields and declarations that no public entry reaches.

If the check fails, read the diff. Revert an unintended change. For an intended change, explain its effect on existing callers and add a consumer test. Run `pnpm api:write`, review `git diff -- test/public-api.txt` and commit the updated record with the change. The check also compares every exported name and entry point with the table below. Update the table and review the [playground](../playground/README.md) for the same change.

The check compares declaration text. It records references to external types such as `Buffer`, but it does not copy their definitions. Moving a public type to another file or changing the compiler can also change the text. Review behavior separately. Adding a code to `MqttErrorCode` changes the record. Returning an existing code for a call that used to return another code can break a caller without changing the record. A different default timeout or a change to when the client acknowledges a message can do the same.

## What a minor release can add

From 1.0 on, a minor release keeps the documented uses of the API working. It can still add the following:

- A member of a union that the client gives to your code. That is a code in `MqttErrorCode`, a `kind` of `ClientDiagnostic`, `ReconnectEvent` or `SessionEnd`, a `reason` of the `stopped` event, or a packet in `BrokerPacket`, `ClientPacket`, `ReceivedPacket` or `WirePacket`.
- An optional option of a client, a publication, a subscription or `disconnect()`. An option can also accept a value that the client rejects today.
- A field or a method of an object that the client creates, such as an error, an event, a result, a session or `session.connection`.
- An export or an entry point.

For example, adding AUTH to the codec widens the packet unions. Include an `auth` case in exhaustive switches.

Code that follows these rules keeps compiling and running:

- Expect members of a union that you do not know. A `switch` over a `kind` needs a `default` branch, and an observer can do nothing there. An unknown error code still means that the call failed, so handle it like any other failure.
- Do not require that a union is complete, for example with an assignment to `never` or with a `Record<MqttErrorCode, string>`. Use `Partial<Record<MqttErrorCode, string>>` for a table of messages.
- Pass only documented options. The client reserves every other name, so keep your own fields in an object of your own.
- Use the types of results, sessions and events to read what the client gives you. A test double that builds a whole object of such a type can need a new field after an update.
- Export by name if your module passes on exports of this package. With `export *` from two packages, a new name here can collide with a name there.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

export const client = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'event-example' },
  {
    onReconnect(event) {
      switch (event.kind) {
        case 'connected':
          console.log('connected, session', event.generation);
          break;
        case 'stopped':
          console.error('stopped', event.reason);
          break;
        default:
          // The other kinds of today, and those of a later release.
          break;
      }
    },
  },
);
```

Only a major release can do one of these:

- remove or rename an export, an option, a field or a member of a union
- make an optional option required
- require another member of an object that your code supplies, such as a `ByteTransport`, a `ByteWriter`, or the client that a factory for `createReconnectingClient` returns
- change a documented default, or the error code of a failure that has one today

## Public exports

Use `import type` for types. Import `durable-mqtt` on Node and `durable-mqtt/browser` in a browser. The browser condition on the root entry throws an error that points to `durable-mqtt/browser`. In a [Cloudflare Worker](recipes/cloudflare-workers.md) both work, and the entries `durable-mqtt/ws`, `durable-mqtt/outbox` and `durable-mqtt/session-file` are closed.

In [React Native](recipes/react-native.md) `durable-mqtt` loads the same module as `durable-mqtt/portable`. There it has no `createTcpClient`, `TcpClientOptions`, `TcpTlsOptions`, `NodeMessage` or `UserProperty`, and payloads are `Uint8Array` values. The three entries above are closed there too.

TypeScript 7.0.2 is the supported compiler floor for the preview. The repository builds with 7.1.2. The packed CI job checks the installed Node and DOM-only browser consumers with both versions.

| Export | Entry points | Contract |
| --- | --- | --- |
| `createTcpClient`, `TcpClientOptions`, `TcpTlsOptions` | `durable-mqtt` | Connect to a host and port over TCP with optional [TLS settings](tcp-tls.md). In a Cloudflare Worker `TcpTlsOptions` is [an empty object](recipes/cloudflare-workers.md#what-is-different-from-node). |
| `createWebSocketClient` | `durable-mqtt/ws` | Connect over a Node WebSocket with the optional `ws` peer. |
| `createBrowserClient` | `durable-mqtt/browser` | Connect over a browser WebSocket. |
| `createTransportClient` | `durable-mqtt`, `durable-mqtt/portable` | Connect over a custom byte transport. The Node entry delivers `Buffer` payloads and the portable entry delivers `Uint8Array` payloads. |
| `withJoinedWrites` | `durable-mqtt`, `durable-mqtt/portable` | [Join bursts](byte-transport.md#join-writes) on a custom byte writer to reduce native calls. |
| `MessageHandler`, `ReceivedMessage` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable`, `durable-mqtt/ws` | The type of `onMessage`, in the client options and for one subscription, and the message it receives. |
| `MessageProperties` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | MQTT 5 properties of a received message. |
| `UserProperty` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/codec` | One name and value pair in the order sent. |
| `PublishMessage`, `ReceivedPacket` | `durable-mqtt/portable`, `durable-mqtt` in React Native | A QoS 0 message and the union of packets a session can receive. |
| `parallel`, `DeliveryOptions`, `DeliveryPolicy` | `durable-mqtt/delivery` | Run [several handlers at once](qos1-receive.md#parallel-delivery) with ordered acknowledgments. |
| `batch`, `BatchHandler`, `BatchOptions` | `durable-mqtt/delivery` | Hand [several messages to one handler call](qos1-receive.md#batches), for example for one transaction. |
| `packBatch`, `unpackBatch`, `UnpackBatchOptions` | `durable-mqtt/compact` | Synchronously pack and unpack [compact binary message batches](compact-wire.md). |
| `compressPayload`, `decompressPayload`, `CompressOptions`, `DecompressOptions` | `durable-mqtt/compact` | Compress and decompress [single or batched payloads](compact-wire.md) with deflate-raw and raw fallback. |
| `createCompactPublisher`, `CompactClient`, `CompactPublisher`, `CompactPublisherOptions`, `CompactPublishOptions` | `durable-mqtt/compact` | Buffer outbound publications per topic and QoS into [compact MQTT PUBLISH frames](compact-wire.md). |
| `unpackMessages`, `UnpackMessagesOptions` | `durable-mqtt/compact` | Unpack [compact batch frames](compact-wire.md) in order inside a message handler with decompression limits. |
| `createRequester`, `Requester`, `RequesterOptions`, `RequestOptions` | `durable-mqtt/request` | [Send a request](request-response.md#send-a-request) and wait for its answer. |
| `respond`, `ReplyClient`, `RequestHandler`, `Reply`, `RespondOptions` | `durable-mqtt/request` | [Answer requests](request-response.md#answer-a-request) in a message handler. |
| `RequestProperties` | `durable-mqtt/request` | The PUBLISH properties that a request and a reply can set. |
| `enhancedAuthentication`, `Authentication`, `AuthenticationProvider` | `durable-mqtt/auth` | Create a reusable [authentication provider](authentication.md). |
| `AuthenticationStart`, `AuthenticationExchange`, `AuthenticationInput`, `AuthenticationReply` | `durable-mqtt/auth` | One exchange and the inputs and replies of its callbacks. |
| `scram`, `ScramOptions` | `durable-mqtt/scram` | Log in with [SCRAM-SHA-256 or SCRAM-SHA-512](authentication.md#log-in-with-scram). |
| `ReauthenticateOptions` | `durable-mqtt/auth` | Cancellation and timeout for `session.reauthenticate()`. |
| `AuthPacket` | `durable-mqtt/codec` | An AUTH packet in either direction, including the required Authentication Method. |
| `BrokerPacket`, `ClientPacket` | `durable-mqtt/portable`, `durable-mqtt` in React Native, `durable-mqtt/codec` | Packets sent by the broker and by the client, respectively. |
| `PacketDecoder`, `encodePacket`, `WirePacket`, `WillMessage` | `durable-mqtt/codec` | Incremental decoding, packet encoding, the packet union and the Will carried by CONNECT. |
| `WebSocketClientOptions` | `durable-mqtt/ws` | Pass the URL, optional `tls` and `agent`, session options and local write budget here. |
| `NodeMessage` | `durable-mqtt` | A received message of any QoS with a mutable Buffer payload, short for `ReceivedMessage<Buffer>` |
| `BrowserClientOptions` | `durable-mqtt/browser` | URL, session options, cancellation and independent byte and packet budgets |
| `BrowserMessage` | `durable-mqtt/browser` | A received message of any QoS with a mutable Uint8Array payload, short for `ReceivedMessage` |
| `QosOneMessage`, `QosTwoMessage` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | A received message type with `qos` 1 or 2, a `messageId` and a `dup` flag |
| `ClientDiagnostic`, `DiagnosticObserver` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | Optional packet command, connection state and refusal metadata |
| `SessionEnd`, `SessionEndObserver`, `UncertainPublication` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | First logical retirement, the QoS 1 and QoS 2 publications in flight at that point with their `qos`, `tag`, optional [`outboxId`](outbox.md#connect-the-sender) and `acknowledged` flag, and its optional observer |
| `DroppedPublication` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | A stored publication that the client [gave up](reconnect.md#dropped-publications), with its payload and options unless the broker had it |
| `PublicationTag` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | The `tag` option that [names a message](publishing.md#name-a-message) in later reports |
| `createReconnectingClient`, `ReconnectOptions`, `ReconnectEvent`, `ReconnectingClient`, `Reconnectable`, `SubscriptionIntent`, `SubscriptionRestore` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | A client that retries temporary failures. Set [`retryLogin`](reconnect.md#fresh-credentials-for-each-attempt) on `ReconnectOptions` to retry selected login refusals with fresh credentials. |
| `SessionStatus`, `ReconnectStatus`, `ReconnectFailure` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | What `status()` of a session and of a reconnecting client returns. See [read the current state](reconnect.md#read-the-current-state). |
| `watchPageLifecycle`, `PageLifecycleOptions`, `PageReturn` | `durable-mqtt/browser` | Checks a reconnecting client each time the page comes back. See [page lifecycle](page-lifecycle.md). |
| `ClientFactory` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | One cached connection attempt through `connect()` |
| `ClientSession` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | Subscribe, unsubscribe, text and byte publish, ping and disconnect promises |
| `BrowserSession` | `durable-mqtt/browser` | Alias for `ClientSession` |
| `PublishOptions`, `PublishProperties`, `SubscribeOptions` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | QoS, cancellation, retain and the MQTT 5 PUBLISH properties. See [publishing](publishing.md). |
| `DisconnectOptions` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | QoS 1 and QoS 2 drain, drain timeout, and normal or Will disconnection reason |
| `WillOptions` | `durable-mqtt`, `durable-mqtt/ws`, `durable-mqtt/browser`, `durable-mqtt/portable` | Will topic, string or byte payload, QoS 0, 1, or 2, retain, and Will properties |
| `PublishResult` | `durable-mqtt`, `durable-mqtt/ws`, `durable-mqtt/browser`, `durable-mqtt/portable` | The broker's answer to a successful QoS 1 or QoS 2 publication. |
| `ConnectionInfo`, `SubscribeResult`, `UnsubscribeResult` | `durable-mqtt`, `durable-mqtt/ws`, `durable-mqtt/browser`, `durable-mqtt/portable` | Negotiated connection snapshot and successful subscription outcomes |
| `openOutbox`, `Outbox`, `OutboxOptions`, `OutboxStats` | `durable-mqtt/outbox` | Open a [Node outbox](outbox.md), inspect its storage and reporting state and [wait for collection](outbox.md#wait-for-collection). |
| `OutboxAddOptions`, `OutboxReceipt`, `OutboxEntry`, `OutboxResult`, `OutboxSettledError` | `durable-mqtt/outbox` | Record a QoS 1 publication or an [ordered retained update](outbox.md#publish-retained-state), look it up by ID and handle a terminal decision. |
| `openSessionFile`, `SessionFile`, `SessionFileOptions`, `SessionFileHandler` | `durable-mqtt/session-file` | A [session file](session-file.md) for Node that holds QoS 1 and QoS 2 exchanges across restarts, and the handlers of its subscriptions. |
| `SessionOptions`, `SessionState`, `createSessionState` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | Clean Start, Session Expiry Interval and the state, held in memory, that keeps unfinished QoS 1 and QoS 2 exchanges for the next connection. A file from `openSessionFile` is also a `SessionState`. See [resuming the session](reconnect.md#resuming-the-session). |
| `ByteClientOptions`, `ByteTransport`, `ByteInbound`, `ByteWriter`, `OpenContext` | `durable-mqtt`, `durable-mqtt/portable` | Session options and the [custom transport contract](#custom-transport-contract) |
| `ReadonlyBytes` | `durable-mqtt`, `durable-mqtt/portable`, `durable-mqtt/codec` | The parameter of `ByteInbound.bytes` and of `PacketDecoder.push`: a `Uint8Array` that the receiver only reads. Every `Uint8Array` is assignable to it. |
| `MqttError`, `isMqttError`, `MqttErrorCode`, `MqttErrorDetails` | `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/portable` | Errors created by the client carry a stable `code`, a `fatal` flag and an optional MQTT `reasonCode`. See [error codes](errors.md). |
| `ProtocolInputError`, `ProtocolInputCode` | `durable-mqtt/portable`, `durable-mqtt` in React Native | Decoder rejection. An `MqttError` with code `ERR_MQTT_PROTOCOL` and `reasonCode` 0x81, 0x82, 0x94 or 0x9B |

Check `isMqttError(error, 'ERR_MQTT_RECEIVE_LIMIT')` for a packet or WebSocket message over the receive limit. Only the packet case carries reason code `0x95`. Errors that come from [outside the client](errors.md#errors-from-outside-the-client) can have a different type.

`subscribe()` accepts an `onMessage` handler for one filter. `MessageHandler` and `ReceivedMessage` name its type and its message. See [handlers for one subscription](subscription-handlers.md). The rest of this section is about `onMessage` in the client options.

The client calls message handlers and observers without a receiver. If a method uses `this`, bind it first, for example `onMessage: inbox.receive.bind(inbox)`.

`onMessage` receives each message that no subscription handler takes, at every QoS. A subscription at QoS 1 or QoS 2 needs it or a handler of its own. A throw or a rejected promise ends the session.

| QoS | When the client goes on |
| --- | --- |
| 0 | At once. It keeps reading while a returned promise is pending. |
| 1 | It sends PUBACK after the handler returned or its promise fulfilled. See [inbound QoS 1 delivery](qos1-receive.md). |
| 2 | It sends PUBREC after the handler returned or its promise fulfilled. A duplicate PUBLISH of the same exchange calls the handler again only when the earlier call failed. See [QoS 2](qos2.md#receive-at-qos-2). |

`MessageHandler` also accepts a function that returns another value, such as `message => list.push(message)`, whose numeric result the client ignores. A message that [no handler takes](qos1-receive.md#a-message-without-a-handler) is refused at QoS 1 and dropped at QoS 0 and QoS 2. `ClientDiagnostic` has a `refused` and a `dropped` event for these cases.

Node and browser factories share a session interface. Repeated `connect()` calls return the same promise. Browser declarations compile using DOM libraries with no Node ambient types. Factory options hold the requested client identifier. `session.connection.clientId` exposes the identifier accepted for that connection. `createReconnectingClient` builds a new factory for each attempt, so this promise identity holds for each factory. A one-shot factory resumes a session when it gets `cleanStart: false` and the `SessionState` an earlier factory used. After [an unanswered Clean Start](connack-agreement.md#an-unanswered-clean-start) for a state that held a session, the next connection needs `cleanStart: true`. On Node a [session file](session-file.md) survives a process restart. Identity continuity remains under #19.

`ClientFactory.sessionState` and `ClientSession.sessionState` expose the supplied state or the one the client creates for a positive effective Session Expiry Interval. `ReconnectingClient.sessionState` exposes the last accepted state. Check `sessionState !== undefined` on all three. The property can exist before there is any state, even with TypeScript’s `exactOptionalPropertyTypes`. `SessionState.clientId` is the Client Identifier, including one the broker assigned, or `undefined` when the state holds no session. [Keep the state for a manual resume](reconnect.md#keep-the-state-for-a-manual-resume)

The connection options accept `username` and `password`. Pass an `authentication` provider from [durable-mqtt/auth](authentication.md) for enhanced authentication. If JavaScript sets `authenticationMethod` or `authenticationData` to any value other than `undefined`, `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before opening the transport.

Each acknowledgment in `ReconnectEvent` has its own `kind`. For example, `Extract<ReconnectEvent, { kind: 'puback' }>` selects the QoS 1 acknowledgment. Use `'pubrec'` or `'pubcomp'` for either step of QoS 2.

## Broker acknowledgment results

`publish()` returns `Promise<void>` for QoS 0, including an omitted QoS, and `Promise<PublishResult>` for QoS 1 or 2. A QoS that could be either returns `Promise<void | PublishResult>`. Check the result for `undefined` before reading it. A callback that must return `Promise<void>` can await the publication and discard the result. See [the broker's answer](publishing.md#the-brokers-answer).

`session.connection` is the frozen snapshot of the successful CONNACK. It contains the assigned client identifier when CONNECT requested an empty one. A missing Receive Maximum defaults to 65,535, Maximum QoS defaults to 2, and Topic Alias Maximum defaults to 0. `keepAlive` is the Keep Alive in effect: the Server Keep Alive when the broker sent one, or else the `keepAlive` of CONNECT. `serverKeepAlive` is only what the broker sent, 0 when absent. The broker capability flags default to true when absent. `sessionPresent` is the CONNACK flag, true only after `cleanStart: false`. `sessionExpiryInterval` is the broker's CONNACK value, or else the value CONNECT sent, or else 0. Maximum Packet Size, Response Information, Server Reference, and User Properties remain optional. The client rejects a PUBLISH, SUBSCRIBE or UNSUBSCRIBE larger than Maximum Packet Size with `ERR_MQTT_CAPACITY` before it writes the packet. [Outgoing admission](outgoing-admission.md#maximum-packet-size) The object's User Property tuples and array are also frozen. These are broker capabilities. The preview still has its own supported operations. [Codec profile](codec.md#supported-profile)

Set `outboundTopicAliasMaximum` on the client factory options to opt in to [outbound Topic Aliases](outbound-topic-aliases.md) for repeated publication topics. `session.connection.topicAliasMaximum` still reports the broker's limit, not the local cap.

`subscribe()` returns the granted QoS and reason code, with Reason String and ordered User Properties when supplied. The broker can grant less than the request, so a QoS 2 request can succeed with `grantedQos` 0, 1 or 2. `unsubscribe()` returns reason `0` for success or `17` for no subscription, with an optional Reason String. Both results wait for the matching broker acknowledgment and native write settlement. A refusal rejects with `ERR_MQTT_REFUSED` and carries the broker's numeric `reasonCode`. [Error codes](errors.md)

The Promise types change from `Promise<void>` to `Promise<SubscribeResult>` and `Promise<UnsubscribeResult>`. Calls that await and ignore the result keep working. A callback that requires `Promise<void>` can await the operation without returning its value. Code that constructs a `ClientSession` test double supplies `connection` and the result objects.

## Received message fields

Every handler receives one flat object on every platform. The Node and browser messages differ only in their byte types.

| Field                     | Type                                          | Notes                                                 |
| ------------------------- | --------------------------------------------- | ----------------------------------------------------- |
| `cmd`                     | `'publish'`                                   |                                                       |
| `topic`                   | `string`                                      |                                                       |
| `payload`                 | `Buffer` on Node, `Uint8Array` in the browser |                                                       |
| `qos` | `0`, `1` or `2` | The QoS the broker delivered the message with. It tells the members of `ReceivedMessage` apart |
| `dup` | `boolean` | `false` at QoS 0 |
| `retain`                  | `boolean`                                     |                                                       |
| `messageId` | `number` | Absent at QoS 0. `if (message.qos !== 0)` narrows it to a number |
| `payloadFormatIndicator`  | `0` or `1`                                    |                                                       |
| `messageExpiryInterval`   | `number`                                      | Seconds                                               |
| `contentType`             | `string`                                      |                                                       |
| `responseTopic`           | `string`                                      |                                                       |
| `correlationData`         | `Buffer` on Node, `Uint8Array` in the browser |                                                       |
| `subscriptionIdentifiers` | `readonly number[]`                           | Wire order                                            |
| `userProperties`          | `readonly UserProperty[]`                     | `[key, value]` pairs in wire order. A key can repeat. |

The last seven fields are the PUBLISH properties, and `MessageProperties` names them. Its type parameter is the byte type. `NodeMessage` and `BrowserMessage` are the same received-message type with `Buffer` and `Uint8Array` bytes, so the two platforms cannot drift apart. A property the broker left out is an absent key. Both client entries export `MessageProperties` and `UserProperty`.

On Node, `payload` and `correlationData` are views of the one allocation the decoder made for the packet. Keeping either one keeps the whole packet in memory. When a message has several [subscription handlers](subscription-handlers.md#several-handlers-for-one-message), all but the last get copies instead. Copy the bytes with `Buffer.from(message.payload)` to keep a payload for a long time.

The client does not check a received payload as UTF-8 when `payloadFormatIndicator` is 1. MQTT 5 section 3.3.2.3.2 makes that check optional for a receiver.

### Change from the mqtt-packet shape

`NodeMessage` used to be mqtt-packet's `IPublishPacket` with a Buffer payload. It now matches `BrowserMessage`. `BrowserMessage` gained the six properties other than `userProperties`, which it dropped before.

| Before                                                                       | After                                                  |
| ---------------------------------------------------------------------------- | ------------------------------------------------------ |
| `message.properties?.contentType`                                            | `message.contentType`                                  |
| `message.properties?.responseTopic`                                          | `message.responseTopic`                                |
| `message.properties?.messageExpiryInterval`                                  | `message.messageExpiryInterval`                        |
| `message.properties?.correlationData`                                        | `message.correlationData`                              |
| `message.properties?.payloadFormatIndicator`, a `boolean`                    | `message.payloadFormatIndicator`, `0` or `1`           |
| `message.properties?.subscriptionIdentifier`, a `number` or `number[]`       | `message.subscriptionIdentifiers`, always a list       |
| `message.properties?.userProperties`, a map of `string` or `string[]` values | `message.userProperties`, ordered `[key, value]` pairs |
| `message.length`                                                             | Removed                                                |
| `message.messageId` and `message.properties?.topicAlias` on a QoS 0 message | Removed. Neither was ever set |
| `message.dup`, a `boolean` | `false` on a QoS 0 message, `boolean` on a QoS 1 or QoS 2 message |

The old map kept the order of values under one key but lost the order between keys. The pairs keep the order the broker sent, which MQTT 5 requires a forwarder to keep (MQTT-3.3.2-18).

## Custom transport contract

Call `createTransportClient(transport, options).connect()`. Import it from `durable-mqtt` for Buffer messages or from `durable-mqtt/portable` for Uint8Array messages and a browser bundle. In React Native both give Uint8Array messages. Both entries export the transport types and [`withJoinedWrites(writer)`](byte-transport.md#join-writes), which returns a `ByteWriter` that combines small writes. The factory caches one connection attempt. Create a new factory to retry.

- `ByteTransport.open(inbound, context)` opens one connection. Install readers before returning its writer. If `context.signal` aborts during the open, release the connection and reject. The signal also aborts when `connectTimeoutMs` passed. `context.timeoutMs` is the operation timeout, for a graceful close that waits for the peer. `context.maxPacketBytes` is the validated MQTT packet limit, which an adapter can use to size its own receive limit.
- Pass received bytes to `inbound.bytes(chunk)` at any chunk boundary. Pass a peer end to `inbound.end()` and a transport error to `inbound.fail(error)`. The core copies the bytes it keeps and owns framing, decoding, and MQTT validation.
- Return a `ByteWriter` whose `bufferedBytes` reports accepted bytes that have yet to flush. Use `frameOverhead(length)` when the transport adds bytes per write. Hand each chunk to the transport in call order and settle `write` when the transport takes it.
- `close(false)` closes gracefully. `close(true)` releases the transport promptly, settles pending writes, and makes later writes reject. Close must accept repeated calls. Each transport owns its close deadline and any limits on its own messages, including WebSocket messages.
- Set `supportsSharedSubscriptions` or `supportsPassword` to `false` if the transport cannot support that option. Both default to `true`. The built-in browser client disables shared subscriptions.

See [Using a custom transport](recipes/using-custom-transports.md) for a Node `Duplex` example, [Connect from React Native](recipes/react-native.md) for one over a native WebSocket module and [Byte transport and transport core](byte-transport.md) for lifecycle details.

## Migrate removed transport hooks

| Previous API | Replacement |
| --- | --- |
| `connectPortable` and `PortableOptions` from `mqtt/portable` | Call `createTransportClient(transport, options).connect()`. Use `ByteClientOptions<Buffer>` in Node or `ByteClientOptions` for `Uint8Array` callbacks. |
| `PacketTransport` from `mqtt/portable` | Implement `ByteTransport`. Pass bytes, end, and error events through `ByteInbound`. Move packet encoding, decoding, and validation out of the adapter. |
| `openBrowserTransport`, `BrowserTransport`, `BrowserTransportOptions`, `BrowserCloseKind`, and `WriteTraffic` from `mqtt/browser` | Use `createBrowserClient` for a standard MQTT WebSocket session or implement `ByteTransport` for your own connection. |
| `openMqttWebSocket` from `mqtt/websocket` | Use `createBrowserClient` for a session on a native WebSocket. For raw frames, open a native `WebSocket` with the `mqtt` subprotocol and set `binaryType` to `arraybuffer`. |
| `WebSocketOptions` from `mqtt/websocket` | Remove the import. No function accepted this type any more, and the entry `mqtt/websocket` is gone. |

`durable-mqtt/portable` still exports the packet types and `ProtocolInputError` for code that works with the codec directly.

## Packed verification

Build and pack the package. Install the tarball and the pinned Node types into a clean ESM consumer. Run `test/packed/tcp-only-check.mjs` there before anything else, because it needs a consumer without `ws`. Then install `ws` at the version in `devDependencies` because the Node fixtures import `durable-mqtt/ws`.

For a single browser check, copy `consumer.ts`, `consumer.cts`, `tsconfig.json` and `browser.mjs` from `test/packed` into the consumer. For [repeated checks](packed-batch-network.md#reproduction), copy those files into a fresh subdirectory each time. The launcher leaves a link to `mqtt-packet` in the directory you pass to it.

The packed browser launcher copies the DOM-only fixture and uses the locked `typescript-stable` alias to check both projects. The normal build, Node packed step and browser launcher use the 7.1.2 compiler. The fixtures check contextual callbacks, mutable platform payloads, QoS discriminants and invalid publish options. The browser tsconfig uses an empty `types` list.

Run Publint 0.3.25 and Are the Types Wrong 0.18.5 against the tarball. Use the latter's `esm-only` profile for the package's ESM and bundler resolution modes. The profile excludes Node 10 and Node 16 CommonJS resolution. The latter predates Node's support for loading ES modules with `require()`. The packed checks use `nodenext` for the [CommonJS consumer](../test/packed/consumer.cts) and check module identity in Node.

Refs #50.

## Session end

Set `onSessionEnd` on a TCP, Node WebSocket, browser or custom transport client to observe its first MQTT retirement. The observer runs after pending protocol work has been retired. It can run during MQTT connection setup if the transport has already reached the portable session. Use the `connect()` rejection for failures before that point.

- `{ kind: 'disconnect' }` means the local MQTT DISCONNECT write completed and won the retirement race. An application queue can drain its admitted messages. The native socket may still be closing, so await `disconnect()` for that result.
- `{ kind: 'error', error }` carries the original Error used to retire protocol work. A broker DISCONNECT, transport close, cancellation and protocol failure can all produce this outcome. Treat the error as application data. Use `onDiagnostic` for redacted command and state metadata. After a broker DISCONNECT the client sends no DISCONNECT in reply and force-closes the transport.

When a message handler ends the session, `onSessionEnd` receives the Error the handler threw or rejected with. A non-fatal `MqttError` becomes a fatal copy whose `cause` is the original. A plain Error wraps any other thrown value as its `cause`. A [reconnecting client](reconnect.md#retries) reports the same error in its `retrying` event.

The callback is queued once. Its return value never delays socket closure or protocol settlement, and thrown or rejected callbacks leave the first outcome intact. Application cancellation of a message consumer is separate from cancellation of its session.

`TcpTlsOptions` names the native TLS settings accepted by `TcpClientOptions.tls` and `WebSocketClientOptions.tls`. See the [TCP TLS guide](tcp-tls.md).

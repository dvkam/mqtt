# Changelog

Each release lists what an application notices: new features, changed behavior and fixed bugs. While the version starts with 0, a minor release can change the public API. An entry then says what to change in the application.

## Unreleased

Nothing is on npm yet. The first release will contain the following.

- The package is called [`durable-mqtt`](docs/design-decisions.md#the-package-is-called-durable-mqtt). If you installed a preview tarball, remove `mqtt` and change each import, for example from `mqtt/browser` to `durable-mqtt/browser`.
- A [reconnecting client](docs/reconnect.md#retries) now retries when a message handler throws or rejects, including with a `RangeError` or an `MqttError`. The interval that resets the attempt count starts at `connected`. A broker that never answers SUBSCRIBE can no longer keep the client retrying past `maxAttempts`.
- `createReconnectingClient` now keeps options that a class supplies through a getter or a method. Before, it lost them. With a `tls` getter it connected without encryption.
- A client that receives several QoS 1 messages together now [acknowledges them in one write](docs/qos1-receive.md#flow-control), and the next handler no longer waits for the PUBACK of the message before it. When a connection breaks, the broker can repeat every message of such a group, up to the Receive Maximum.
- A refused login now includes the numeric CONNACK reason code in the error message.
- When `create` fetches fresh credentials for each attempt, set [`retryLogin`](docs/reconnect.md#fresh-credentials-for-each-attempt) to the CONNACK reasons you want to retry. The default still stops on a refused login. The guide shows how to limit refused logins while continuing to retry network failures.
- Pass `delivery: parallel(4)` from [`durable-mqtt/delivery`](docs/qos1-receive.md#parallel-delivery) to run up to four QoS 1 and QoS 2 deliveries together. Effects can finish in any order. PUBACK and PUBREC still leave in arrival order. The default stays at one delivery at a time.
- Wrap a handler in [`batch({ maxItems: 64 }, handler)`](docs/qos1-receive.md#batches) from `durable-mqtt/delivery` to get several messages in one call, for example for one database transaction. The client acknowledges them after the call succeeded.
- [Wait for space](docs/outbox.md#wait-for-space) with `box.add(topic, payload, { wait: true, signal })`. Use `await box.drain({ signal })` to wait for collection of earlier additions.
- Use [`openOutbox`](docs/outbox.md) from `durable-mqtt/outbox` on Node to store QoS 1 publications offline. Pass it as `sessionState` to send and recover committed work. A lost session requeues live entries. Collect broker answers and local outcomes in pages with `onResults`. Retained updates and deletions wait for earlier retained work on the same topic.
- After `disconnect()` or an abort during a connection attempt, `close()` of a session file or an outbox now waits until that attempt has let go of the file. It rejected with `ERR_MQTT_INVALID_ARGUMENT` before.
- `createRequester` and `respond` from [`durable-mqtt/request`](docs/request-response.md) send a request, wait for its answer in one call and answer requests of others. A missing answer gives the new code `ERR_MQTT_NO_RESPONSE`.
- On Node, pass a [session file](docs/session-file.md) from `openSessionFile` in `durable-mqtt/session-file` as `sessionState` to resume after a process restart. A file defaults to Clean Start false. Opening can fail with `ERR_MQTT_SESSION_IN_USE` or `ERR_MQTT_SESSION_STORE`. A failed commit ends the connection.
- The option `adoptBrokerSession` is gone. A client continues a session only with the state of that session. Pass a session file to continue it in a new process, or connect with `cleanStart: true` to replace it.
- Log in with SCRAM-SHA-256 or SCRAM-SHA-512 through [`scram`](docs/authentication.md#log-in-with-scram) from `durable-mqtt/scram`. The password does not leave the client.
- Pass an [authentication provider](docs/authentication.md) from `durable-mqtt/auth` to any factory. Use `session.reauthenticate()` to renew credentials. Session test doubles need this method. A failed provider gives `ERR_MQTT_AUTHENTICATION`.
- The [codec](docs/codec.md) reads and writes AUTH and the authentication properties of CONNECT and CONNACK. Packet switches may need an `auth` case. Client sessions still reject unsolicited authentication.
- Import `durable-mqtt` in a [Cloudflare Worker](docs/recipes/cloudflare-workers.md) to publish over TCP or TLS. `createTcpClient` accepts only `tls: {}` there and throws for a setting that Workers would ignore. `durable-mqtt/browser` works there too. The entries `ws`, `outbox` and `session-file` fail when Wrangler builds.
- In [React Native](docs/support.md#react-native) `connect()` over a WebSocket now names the missing `bufferedAmount`. Before, it reported an exceeded write budget.
- The client also runs in [Bun and Deno](docs/support.md#bun-and-deno), and CI tests one version of each. In Deno, closing a session file or an outbox no longer prints an error.
- MQTT 5 over TCP, TLS and WebSocket in Node, over WebSocket in browsers, and over a custom byte transport.
- `publish()` now returns a `PublishResult` at QoS 1 and 2. Code that needs `Promise<void>` can await the call and discard the result. QoS 0 still returns no value.
- A connection attempt may now take 30 seconds. Set `connectTimeoutMs` to change that. `timeoutMs` no longer covers it.
- A handler for a QoS 1 or QoS 2 message may take as long as it needs. `timeoutMs` ended the session after 3 seconds before. Set `handlerTimeoutMs` to end the session when a handler takes too long.
- Move Node WebSocket certificate and key settings into `tls`, for example `createWebSocketClient({ url, clientId, tls: { ca } })`. A TLS setting at the top level now makes `connect()` reject.
- Publishing and subscribing at QoS 0, 1 and 2, with retain, a Will, User Properties, Topic Aliases and the other PUBLISH properties.
- A subscription can receive a message above the Maximum QoS in CONNACK. The client sends DISCONNECT 0x9B only when the message also exceeds the session's highest granted or pending subscription QoS.
- An empty Topic Name with an unbound in-range Topic Alias and a Session Expiry Interval in a broker DISCONNECT now cause protocol error 0x82.
- One `onMessage` handler in the client options for the messages of every QoS. The client acknowledges a QoS 1 or QoS 2 message after the handler's promise fulfilled. A rejected promise ends the session at every QoS.
- The client calls handlers and observers without a receiver. Bind any method that needs `this` before passing it to the client.
- A handler for each subscription, with the subscription options of MQTT 5. `onMessage` in the client options receives every message that no subscription handler takes.
- A QoS 1 or QoS 2 subscription with its own handler no longer needs `onMessage` in the client options. Pass the handlers of an earlier process to `openSessionFile(path, { handlers })`. A reconnecting client takes them from `subscriptions`.
- A message goes to the handlers that its subscriptions had when it arrived. A handler can therefore run after `unsubscribe()` fulfilled. Before, a waiting message went to `onMessage` in the client options.
- Without a handler the client refuses a QoS 1 message with reason code 0x83, accepts and drops a QoS 2 message, and drops a QoS 0 message. `onDiagnostic` reports all three.
- Until the client writes DISCONNECT it still acknowledges completed deliveries and answers QoS 2 exchanges. Calling `disconnect()` stops new deliveries and does not wait for running handlers.
- A protocol error during the drain replaces the requested DISCONNECT reason with the error code. Before CONNACK the client tries to report the error without delaying the rejection of `connect()`.
- Over WebSocket, the packets of one turn share a message of up to 16 KiB. A broker that accepts only one packet for each message does not follow MQTT 5.
- `create` in `createReconnectingClient` can return a promise, for example to fetch a new token or a signed URL for each attempt. The options it gets always have a `signal`. `createTimeoutMs` limits the wait.
- `currentSession()` of a reconnecting client returns the session of [the latest attempt](docs/reconnect.md#sessions), so a message handler can publish on the connection that delivered the message. Test doubles of the client need this method.
- `status()` on a session and on a reconnecting client returns the [current state](docs/reconnect.md#read-the-current-state): the connection state, the last failure without its text, and how many messages wait or have no acknowledgment. Test doubles of both need this method.
- Automatic Keep Alive, reconnecting with restored subscriptions, and resuming an MQTT session within one process.
- `createReconnectingClient` now retries temporary failures indefinitely by default, including before the first connection. Set `maxAttempts: 10` to keep the previous limit.
- When the broker or the client sets a positive effective Session Expiry Interval, the client keeps unfinished exchanges in memory. The factory, session and reconnecting client expose `sessionState` for a [manual resume](docs/reconnect.md#keep-the-state-for-a-manual-resume).
- Name a QoS 1 or QoS 2 message with `tag` in the publish options. `uncertain`, `inFlight`, `resent`, `dropped` and the acknowledgment events of a reconnecting client repeat it.
- A session file now has format version 2, because it stores tags. The client refuses a file of version 1 with `ERR_MQTT_SESSION_STORE` and leaves it unchanged. Finish its exchanges with the earlier build, or start with a new file.
- An entry of `dropped` now carries the `payload` and `options` of the message unless the broker had accepted it at QoS 2, so an application can publish it again. The `stopped` event has the field too.
- Limits in items and bytes for pending publications, waiting publications and subscription calls, and `publish(..., { wait: true })` to wait for a free place.
- `MqttError` with a stable `code` for every error that the client creates.
- An encoder and a decoder for MQTT 5 packets without a client.
- An inline `will` with a `qos` and an inline `tls` with a version now compile in the options of `createReconnectingClient`.
- TypeScript now checks that a reconnect factory accepts the values the client supplies on each attempt. Each acknowledgment in `ReconnectEvent` has a distinct `kind`. Check `sessionState !== undefined` before using the state.
- Pass a code to `isMqttError` to narrow `error.code`. For a CONNACK packet, set `maximumQoS` to 0 or 1 or omit it for QoS 2.
- No required runtime dependency. Applications using `durable-mqtt/ws` need `ws` 8.23.4 or later in the 8.x line. Update older installations with `npm install ws@^8.23.4`.

Known limits:

- MQTT 3.1.1 and automatic server redirects are not supported.
- Browser session state lasts only as long as the page keeps it.
- The browser client rejects shared subscriptions.
- [The profile](docs/mqtt5-profile.md) maps the MQTT 5 clauses that apply to this client to their status.

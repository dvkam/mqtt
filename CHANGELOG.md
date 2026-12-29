# Changelog

Each release lists what an application notices: new features, changed behavior and fixed bugs. When an application has to change something, the entry says what.

## Unreleased

The first release on npm contains the following.

### Connections

- MQTT 5 over TCP, TLS and WebSocket in Node, over WebSocket in browsers, and over [a byte transport of your own](docs/byte-transport.md).
- A [reconnecting client](docs/reconnect.md) restores the subscriptions that you pass in its `subscriptions` option. It retries temporary failures without a limit unless you set `maxAttempts`. It also retries when a message handler fails.
- A refused login stops the reconnecting client. Set [`retryLogin`](docs/reconnect.md#fresh-credentials-for-each-attempt) to retry it, for example when `create` fetches a new token for each attempt.
- Log in with a user name and password, with [SCRAM-SHA-256 or SCRAM-SHA-512](docs/authentication.md#log-in-with-scram) from `durable-mqtt/scram`, or with [your own provider](docs/authentication.md) for enhanced authentication from `durable-mqtt/auth`. `session.reauthenticate()` renews the credentials on an open connection.
- [`client.status()`](docs/reconnect.md#read-the-current-state) of a reconnecting client returns the connection state, the last failure and how many messages wait or have no acknowledgment.
- Automatic Keep Alive, and separate limits for the time to connect (`connectTimeoutMs`), for an operation (`timeoutMs`) and for the handler of a QoS 1 or QoS 2 message (`handlerTimeoutMs`). [Deadlines](docs/deadlines.md)

### Sending

- [Publish](docs/publishing.md) at QoS 0, 1 and 2 with retain, User Properties, Topic Aliases and the other PUBLISH properties. A [Will](docs/will-message.md) is part of the client options.
- At QoS 1 and QoS 2, `publish()` returns the answer of the broker. After a lost connection the client lists the publications that have no final answer. Give a message a [`tag`](docs/publishing.md#name-a-message) to recognize it there.
- [Limits in messages and bytes](docs/memory-limits.md) for everything that waits. `publish(topic, payload, { wait: true })` waits for a free place.
- An [outbox](docs/outbox.md) on Node from `durable-mqtt/outbox` stores QoS 1 publications in a file while the client is offline, and sends them later.
- [Request and response](docs/request-response.md) in one call with `createRequester` and `respond` from `durable-mqtt/request`.

### Receiving

- One `onMessage` handler for all messages, or [a handler for each subscription](docs/subscription-handlers.md) with the subscription options of MQTT 5.
- The client [acknowledges a QoS 1 or QoS 2 message](docs/qos1-receive.md) after the handler succeeded. A handler that fails ends the session, so the broker can send the message again.
- QoS 1 and QoS 2 deliveries run one at a time by default. [`delivery: parallel(4)`](docs/qos1-receive.md#parallel-delivery) runs up to four together. QoS 0 handlers can overlap without a limit.
- [`batch({ maxItems: 64 }, handler)`](docs/qos1-receive.md#batches) passes several messages to one call. Set `delivery: parallel(64)` and a `receiveMaximum` of at least 64 with it, because a batch of QoS 1 or QoS 2 messages holds one message otherwise. `batch` and `parallel` come from `durable-mqtt/delivery`.
- Without a handler the client refuses a QoS 1 message with reason code 0x83, accepts and drops a QoS 2 message, and drops a QoS 0 message. `onDiagnostic` reports all three.

### Sessions

- Set `resume: true` and a positive `sessionExpiryInterval` on a reconnecting client to [continue unfinished QoS 1 and QoS 2 exchanges](docs/reconnect.md#resuming-the-session) after a lost connection, when the broker kept the session. The client reports the messages that it had to drop. The state lives in memory.
- A [session file](docs/session-file.md) on Node from `durable-mqtt/session-file` keeps the state, so a new process can continue the session.

### Platforms and types

- ES modules for Node 24.24.0 or later in the 24.x line, Node 26.13.0 or later in the 26.x line, and [Chrome 119, Firefox 124 and Safari 17.4 or later](docs/support.md). The types need TypeScript 7.0.2 or later.
- Import `createBrowserClient` from [`durable-mqtt/browser`](docs/browser-client.md) in a browser.
- CI also tests the package in one version of [Bun and of Deno](docs/support.md#bun-and-deno) and in the [Cloudflare Workers](docs/recipes/cloudflare-workers.md) runtime, without a promise of support. In Workers `createTcpClient` accepts only `tls: {}`, and the entries `ws`, `outbox` and `session-file` do not work.
- [`watchPageLifecycle`](docs/page-lifecycle.md) from `durable-mqtt/browser` checks the connection when a browser page comes back.
- Every error that the client creates is an [`MqttError`](docs/errors.md) with a stable `code`.
- An [encoder and a decoder](docs/codec.md) for MQTT 5 packets without a client in `durable-mqtt/codec`.
- No required runtime dependency. `durable-mqtt/ws` needs `ws` 8.23.4 or later in the 8.x line.

### Known limits

- MQTT 3.1.1 and automatic server redirects are not supported.
- The state of a session in a browser lasts only as long as the page keeps it.
- The browser client rejects shared subscriptions.
- In [React Native](docs/support.md#react-native) `connect()` over a WebSocket rejects.
- [The profile](docs/mqtt5-profile.md) maps the MQTT 5 clauses that apply to this client to their status.

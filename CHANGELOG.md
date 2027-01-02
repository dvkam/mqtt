# Changelog

Each release lists what an application notices: new features, changed behavior and fixed bugs. The package follows semantic versioning. A release candidate, such as `1.0.0-rc.1`, can still change the public API before the release it prepares. An entry then says what to change in the application.

## 1.0.0-rc.1

This is the first version on npm and a release candidate for 1.0.0. It contains the following.

### Connections

- The client speaks MQTT 5. Use `createTcpClient` from `durable-mqtt` for TCP and TLS in Node, `createWebSocketClient` from `durable-mqtt/ws` for WebSocket in Node, and `createBrowserClient` from [`durable-mqtt/browser`](docs/browser-client.md) in a browser. You can also supply [your own byte transport](docs/byte-transport.md).
- [`withJoinedWrites(writer)`](docs/byte-transport.md#join-writes) combines up to eight chunks per native call on a custom transport. Chunks over 8,192 bytes leave immediately.
- A [reconnecting client](docs/reconnect.md) restores the subscriptions that you pass in its `subscriptions` option. It retries temporary failures without a limit unless you set `maxAttempts`. It also retries when a message handler fails.
- When the reconnecting client stops, its [`stopped` event](docs/reconnect.md#retries) names the reason. The event has an `error` for every reason except `disconnect`.
- A refused login stops the reconnecting client. Set [`retryLogin`](docs/reconnect.md#fresh-credentials-for-each-attempt) to the CONNACK reasons that it should retry, for example `[0x86]` when `create` fetches a new token for each attempt.
- Log in with a user name and password, with [SCRAM-SHA-256 or SCRAM-SHA-512](docs/authentication.md#log-in-with-scram) from `durable-mqtt/scram`, or with [your own provider](docs/authentication.md) for enhanced authentication from `durable-mqtt/auth`. With the last two, `session.reauthenticate()` renews the credentials on an open connection.
- [`client.status()`](docs/reconnect.md#read-the-current-state) of a reconnecting client returns the connection state, the last failure and how many messages wait or have no acknowledgment.
- With a positive Keep Alive the client sends PINGREQ when the connection is idle. It has [separate limits](docs/deadlines.md) for the time to connect (`connectTimeoutMs`), for an operation (`timeoutMs`) and for the handler of a QoS 1 or QoS 2 message (`handlerTimeoutMs`).

### Sending

- You can [publish](docs/publishing.md) at QoS 0, 1 and 2 with retain, User Properties, Topic Aliases and the other PUBLISH properties, and set a [Will](docs/will-message.md) in the client options.
- With [`outboundTopicAliasMaximum`](docs/outbound-topic-aliases.md) the client assigns Topic Aliases by itself. The option is off by default. When every alias is taken, a topic that appears again while the client still remembers it takes the least recently used alias. The PUBLISH packets after a binding use the alias as soon as the transport took the binding. If the write of a binding fails, the connection ends. A PUBLISH with an alias and no other properties is encoded in one pass.
- At QoS 1 and QoS 2, `publish()` returns the answer of the broker. At QoS 0 it settles once the socket took the bytes. After a lost connection the client lists the QoS 1 and QoS 2 publications that it had written and that have no final answer. Give a message a [`tag`](docs/publishing.md#name-a-message) to recognize it there.
- The client processes acknowledgments that arrive together in one microtask. If you abort a queued publication from a later microtask, it may already have left the queue. An abort after dispatch stops the caller’s wait and the exchange continues.
- If a write fails after the broker acknowledged another QoS 1 or QoS 2 publication in the same turn, the acknowledged publication fulfills. Only the publications without a final answer reject and stay in the list of uncertain publications.
- Pending publications, waiting publications and subscription calls have [limits in number and bytes](docs/memory-limits.md). By default the client accepts 32 pending publications and rejects the next one with an error that names the limit. With `publish(topic, payload, { wait: true })` a publication waits for a free place. It still rejects when the waiting queue is full or the message can never fit.
- An [outbox](docs/outbox.md) from `durable-mqtt/outbox` stores QoS 1 publications in a file on Node while the client is offline and sends them later. If the broker loses the session, the outbox queues unfinished entries again unless they have expired.
- `createRequester` from [`durable-mqtt/request`](docs/request-response.md) creates a requester whose `request()` sends a request and waits for its answer. `respond` creates the handler that answers requests.

### Receiving

- Pass one `onMessage` handler for all messages, or [a handler for each subscription](docs/subscription-handlers.md). `onMessage` then gets the messages that no subscription handler takes. A subscription at QoS 1 or QoS 2 needs one of the two.
- The client [acknowledges a QoS 1 or QoS 2 message](docs/qos1-receive.md) after the handler succeeded. A handler that fails ends the connection. The broker can send the message again when the client resumes the session.
- [`subscribeMany(session, topics, options)`](docs/concurrent-subscriptions.md#several-filters-in-one-call) subscribes to several filters with the same options and returns one outcome for each. A filter that the broker refused has its own `ERR_MQTT_REFUSED` error, and the other filters keep their grants. Any other error rejects the call, which can then have subscribed some filters. Without `onMessage`, a built-in session sends one SUBSCRIBE that carries every filter. With it, and for a session of your own, the call makes one `subscribe()` call for each filter. Each filter takes one place of `maxPendingSubscriptions`.
- QoS 1 and QoS 2 deliveries run one at a time by default. [`delivery: parallel(4)`](docs/qos1-receive.md#parallel-delivery) runs up to four together. QoS 0 handlers can overlap without a limit.
- [`batch({ maxItems: 64 }, handler)`](docs/qos1-receive.md#batches) passes several messages to one call. With the default of one delivery at a time, each QoS 1 or QoS 2 message gets its own batch. To collect up to 64, set `delivery: parallel(64)` and `receiveMaximum: 64`. `batch` and `parallel` come from `durable-mqtt/delivery`.
- Without a handler the client refuses a QoS 1 message with reason code 0x83, accepts and drops a QoS 2 message, and drops a QoS 0 message. `onDiagnostic` reports all three.
- `disconnect()` stops new deliveries and does not wait for running handlers.

### Sessions

- Set `resume: true` and a positive `sessionExpiryInterval` on a reconnecting client to [continue unfinished QoS 1 and QoS 2 exchanges](docs/reconnect.md#resuming-the-session) after a lost connection, when the broker kept the session. The client reports the messages that it had to drop. Once it has accepted a CONNACK, it continues that session, even if the connection ends at once. The state lives in memory.
- A [session file](docs/session-file.md) on Node from `durable-mqtt/session-file` keeps the state, so a new process can continue the session. A session file or an outbox belongs to one Client Identifier. If the `clientId` in the options is missing or differs, `resetSession()` stops the reconnecting client with reason `fatal` and deletes nothing.

### Platforms and types

- The package contains ES modules for Node 24.24.0 or later in the 24.x line, Node 26.13.0 or later in the 26.x line, and [Chrome 119, Firefox 124 and Safari 17.4 or later](docs/support.md). The types need TypeScript 7.0.2 or later.
- On these Node versions, CommonJS applications can load any public entry with `require()`. It returns the same module as `import()`.
- CI also tests the package in one version of [Bun and of Deno](docs/support.md#bun-and-deno) and in the [Cloudflare Workers](docs/recipes/cloudflare-workers.md) runtime, without a promise of support. In Workers `createTcpClient` accepts only `tls: {}`, and the entries `ws`, `outbox` and `session-file` do not work.
- In [React Native](docs/recipes/react-native.md) `durable-mqtt` is the portable client, and the guide has a transport over `react-native-nitro-websockets`. We ran it on one Android phone, without a promise of support. The entries `ws`, `outbox` and `session-file` do not work there.
- [`watchPageLifecycle`](docs/page-lifecycle.md) from `durable-mqtt/browser` checks the connection when a browser page comes back.
- Every call of the client and its helpers except `publish()` [rejects an option name that it does not know](docs/options.md) with `ERR_MQTT_INVALID_ARGUMENT`, for example `keepalive` instead of `keepAlive`.
- Every error that the client creates is an [`MqttError`](docs/errors.md) with a stable `code`.
- `durable-mqtt/codec` contains an [encoder and a decoder](docs/codec.md) for MQTT 5 packets without a client.
- The package has no required runtime dependency. `durable-mqtt/ws` needs `ws` 8.23.4 or later in the 8.x line.

### Known limits

- MQTT 3.1.1 and automatic server redirects are not supported.
- The state of a session in a browser lasts only as long as the page keeps it.
- `subscribe()` and `unsubscribe()` take one topic filter for each call.
- The browser client rejects shared subscriptions.
- In [React Native](docs/support.md#react-native) `createBrowserClient` rejects, because the WebSocket there does not count its unsent bytes.
- [The profile](docs/mqtt5-profile.md) maps the MQTT 5 clauses that apply to this client to their status.

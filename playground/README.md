# MQTT playground

Use this page to try the packed client in either mode.

- **Scripted broker in the page.** A small broker runs inside the page through `createTransportClient` from `durable-mqtt/portable`. No server is needed. It rejects shared subscriptions, as the browser client does. It grants other valid subscriptions with their MQTT 5 options and sends no more unacknowledged messages than the Receive Maximum of the page allows. It keeps retained messages until the page closes and publishes the Will when a connection ends without a normal DISCONNECT. At QoS 1 and 2 it refuses `playground/refused` with reason 0x87 and never acknowledges `playground/unacknowledged`.
- **Local broker over WebSocket.** The page connects with `createBrowserClient` from `durable-mqtt/browser`. `mosquitto.conf` here starts a WebSocket listener on 127.0.0.1:18900.

For a broker that requires a login, use the user name and password fields. Check "Log in to the local broker with SCRAM-SHA-256" for a broker with [SCRAM](../docs/authentication.md#log-in-with-scram), and the page then does not send the password. The scripted broker ignores that choice. The scripted broker demonstrates [enhanced authentication](../docs/authentication.md). Choose **Re-authenticate** and read the two AUTH entries in Diagnostics. The demo checks that the broker echoes a fresh number on the same connection. Anyone can echo the number, so it authenticates no identity. Only scripted mode offers this method. The real broker form sends no demonstration data.

The page uses the credentials you entered. It stops on a refused login so you can correct them before choosing **Connect again**. An application that fetches fresh credentials on each attempt can use [`retryLogin`](../docs/reconnect.md#fresh-credentials-for-each-attempt). A broker can lock an account after repeated refusals. The guide shows how to stop after several refused logins while still retrying network failures.

The `durable-mqtt` client library also supports session `resume`, as [the reconnect guide](../docs/reconnect.md#resuming-the-session) describes. This page does not use it, so each connection starts a new session. An automatic reconnect restores the filters. An explicit disconnect clears them. The page requests no Session Expiry Interval. If the broker sets a positive interval, the Reconnect panel reports that the client keeps the session in memory. The page checks `session.sessionState !== undefined` because the property exists even when the client has no state to keep. The page never writes the state to browser storage. [Session files](../docs/session-file.md) and [sending stored outbox entries](../docs/outbox.md#connect-the-sender), including [ordered retained changes](../docs/outbox.md#publish-retained-state) and [waiting for space](../docs/outbox.md#wait-for-space), use Node and are unavailable in the playground.

## Panels

- **Connection.** Keep Alive, Receive Maximum and concurrent deliveries apply to the next connection. The [handler limit](../docs/qos1-receive.md#parallel-delivery) defaults to one. Set it to four to run up to four QoS 1 or QoS 2 deliveries at once. It must fit the Receive Maximum. The page has no handler that fails, so it does not use [`limitFailures()`](../docs/qos1-receive.md#a-message-that-always-fails), which gives up on a message that always fails. An attempt ends after 10 seconds (`connectTimeoutMs`). The status line shows the state of the connection. After a failure it names the likely cause and what to do, and a button beside it does that: "Retry now" while the client waits, "Connect again" after it stopped, or "Use ws://..." for a URL that starts with `http://`. If you enter a Will topic, the client registers a retained Will with the payload "offline" and the default QoS 0. The broker publishes it on a drop or when you ask for it on disconnect. A normal disconnect cancels it.
- **Subscribe and publish.** Subscribe with `noLocal`, `retainAsPublished`, `retainHandling` and a handler for one filter, and end a subscription with "Unsubscribe". "Subscribe to each filter separated by spaces" passes the filters in the field to one [`subscribeMany()`](../docs/concurrent-subscriptions.md#several-filters-in-one-call) call with the same options. Without a handler of its own the client sends one SUBSCRIBE for all of them, and the results show each filter's grant or refusal. Publish up to 1,000 copies at once to see `ERR_MQTT_CAPACITY` and what `wait` changes. Give a QoS 1 or QoS 2 message a `tag`, publish it and drop the connection before the broker answers. The next connection then lists the unfinished message with its tag. Results show each grant, each publish outcome and each rejection with its stable code, reason code and `fatal` flag. In scripted mode publish at QoS 1 or 2 before subscribing. The results show `0x10, No matching subscribers` from PUBACK or PUBREC. At QoS 2 the client waits for PUBCOMP before showing the result. A message that arrives for a new subscription from the broker's store is marked "retained".
- **Request and response.** "Send the payload as a request to playground/echo" uses [`durable-mqtt/request`](../docs/request-response.md). The first call on each connection subscribes the page to `playground/echo`, where it answers its own requests. The answer goes to `playground/replies/` with the encoded client identifier. Leave the filter `playground/#` subscribed to see both messages arrive.
- **Disconnect.** A disconnect can wait for open QoS 1 and QoS 2 publications, and it can ask the broker to publish the Will.
- **Reconnect.** Both modes connect through `createReconnectingClient`. The list shows each `connected` event with its generation, attempt and the end of the previous session, including the QoS 1 and QoS 2 publications whose outcome is unknown, each `retrying` event with its delay, error and recovery, and the `stopped` event. In scripted mode, "Drop connection" ends the broker's connection. Temporary failures retry indefinitely, even before the first connection. Choose "Disconnect" to stop. The first retry waits 2.5 to 5 seconds. Choose "Retry now" beside the connection status to skip the wait. In the Reconnect panel, "Call retryNow()" shows the return value. It is true when the call started the attempt at once and false while a session is connected or an attempt opens. "Call status()" logs the [current state](../docs/reconnect.md#read-the-current-state) of the client. Publish several copies to `playground/unacknowledged` at QoS 1 first to see numbers above 0. The page also runs `watchPageLifecycle`, and the list shows each return of the page with its trigger, the time away and the outcome of the check. Publish to `playground/unacknowledged` at QoS 1 or 2 and then drop the connection to see an uncertain publication.
- **Diagnostics.** The client's diagnostics hold packet commands and connection states, never topics, payloads or credentials.

Each list keeps its 200 most recent entries in a `log` region that a screen reader announces and the keyboard can scroll. The focus moves to "Disconnect" when "Connect" becomes unavailable, and back.

For a secure broker, use a `wss:` URL. The browser manages certificate trust. In a Node application the same connection can use [`createWebSocketClient({ url, clientId, tls: { ca } })`](../docs/tcp-tls.md) with a private certificate authority.

The page keeps the mode, the URL, the client identifier, the Will topic, the Keep Alive, the Receive Maximum, the handler limit, the filter, the topic and the QoS choices in `sessionStorage`, so a reload restores them. It never stores the user name, the password or the payload, and it stores only WebSocket URLs without credentials, a query or a fragment. Keep secrets out of the URL path. The user name and the password stay in their form fields until the page reloads or closes.

The page uses `onMessage` in the client options for messages without a subscription handler. A client whose subscriptions all have a handler of their own [does not need it](../docs/subscription-handlers.md). Both handlers and the observers that update the panels use local variables. The client calls them without a receiver, so a method that needs `this` must be bound first.

## Programmatic API

Every form control and button in the playground delegates to `PlaygroundApi` from `playground/src/api.ts`, and the browser page exposes the active instance on `window.mqttPlayground`. Callers in Node or browser automation can drive the same interactions without touching the DOM: `setFields`, the individual field setters, `connect`, `recover`, `subscribe`, `subscribeMany`, `unsubscribe`, `publish`, `request`, `disconnect`, `drop`, `retryNow`, `clientStatus`, `getState` and `onStateChange`.

## Run it

Vite bundles the [ES modules](../docs/support.md) for both modes from the installed tarball. Use a checkout of the repository and the Node and pnpm versions in the [README](../README.md). Run these commands from its root.

```sh
pnpm install
pnpm build
pnpm pack --pack-destination playground
npm install --prefix playground --no-save ./playground/durable-mqtt-*.tgz
pnpm exec vite playground
```

Open the local URL that Vite prints. To try the page without a broker, leave "Scripted broker in the page" selected.

1. Choose "Connect". Leave the filter at `playground/#` and choose "Subscribe".
2. Leave the topic at `playground/hello` and choose "Publish". Look for that topic in the received messages.
3. Choose "Drop connection". Wait for the automatic retry or choose "Retry now" beside the connection status. The second connection restores the filter. Publish again without subscribing.
4. Choose "Disconnect" before changing modes.

For a real broker, start `mosquitto -c playground/mosquitto.conf` in another terminal from the same directory. Choose "Local broker over WebSocket" and use `ws://127.0.0.1:18900`. If you already started the [sample broker](../docs/running-the-sample.md), enter `ws://127.0.0.1:18884/mqtt` instead. Repeat the first two steps and disconnect. If the handshake fails, check the selected URL and start the matching broker before choosing "Retry now".

## Check it

Install Chromium once with `pnpm exec playwright install --with-deps chromium` on a supported Linux host. The command can require administrator access for system libraries.

```sh
pnpm exec tsc -p playground/tsconfig.json
pnpm lint:playground
node --test playground/test/scripted.test.mjs
node --test playground/test/api.test.mjs
node playground/test/smoke.mjs
```

`scripted.test.mjs` drives the scripted broker through its byte transport. It checks that the broker reads several packets in one write from [`withJoinedWrites`](../docs/byte-transport.md#join-writes). The page itself passes each write straight to the in-memory broker because there is no native call to save. The test also checks topic matching, the Packet Identifier after 65,535 deliveries, the delivered QoS, the QoS 2 exchange, the Receive Maximum, the subscription options, retained messages and the Will.

`api.test.mjs` drives every playground interaction headlessly through `createPlayground()` in Node, checking field setters, nonsecret storage persistence, URL validation and recovery, publish/subscribe, retained messages, a handler for one filter, the subscription options, several filters in one `subscribeMany()` call, copies over the publication limit, connection drop recovery and disconnect.

`smoke.mjs` builds the page, fails when Vite reports an import of a Node built-in, serves the build and drives it in Chromium. Set `MQTT_PLAYGROUND_WS_URL=ws://127.0.0.1:18900` to run the same steps against the broker too. In each mode it checks the `log` and `status` roles, the focus after "Connect" and "Disconnect", QoS 0, 1 and 2, a handler for one filter, two filters in one `subscribeMany()` call, copies over the publication limit with and without `wait`, "Unsubscribe", a retained message and its removal, "Retry now" while connected, a page return, an invalid topic that leaves the session usable, the contrast of the result colors in the light and the dark scheme, and that a reload restores the nonsecret fields. It dispatches the visibility events with a replaced `document.visibilityState` getter, because a headless page stays visible. In scripted mode it connects with a user name and a password and checks that the page neither shows nor stores them. It then drops the connection with a QoS 1 publication in flight, uses the recovery button, and checks that the second session connects within 2 seconds, lists the publication as uncertain and receives the retained Will. A last run enters an `http://` URL, takes the suggested `ws://` URL and checks the recovery text after the failed handshake, and an API parity run drives the live page through `window.mqttPlayground` to confirm DOM and programmatic state stay in sync. CI runs all five commands in the `playground` job.

A real back-forward cache restore is covered for the client by `test/packed/page-lifecycle.ts`, not for this page.

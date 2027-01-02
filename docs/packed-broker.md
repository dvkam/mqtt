# Packed broker checks

Required CI runs the installed tarball against the official Eclipse Mosquitto 2.0.22 container. The consumer installs `ws` next to the tarball, because the WS and WSS sessions use `durable-mqtt/ws` and `ws` is an optional peer. The launcher pins the multi-platform manifest to `sha256:81a6193ae693942a3231cd3ac52875b02b7e3a19da671b2fb4b55cc874c5b279`, checked from the official image metadata on 11 November 2026. [Official image](https://hub.docker.com/_/eclipse-mosquitto)

The workflow pulls the image with a 180-second deadline before starting the ten-second broker readiness check. TCP and WS/WSS use the same image and existing configurations. The container shares the Linux runner's network, runs with the runner's UID and GID, and mounts the broker configuration and generated certificates read-only at their existing absolute paths. The launcher replaces its shell with the Docker process so the existing broker PID trap can send termination to it. Docker forwards that signal to Mosquitto and removes the stopped container.

The required checks cover the public MQTT 5 clients, unknown CA, hostname mismatch, client certificates and the proxy paths. They use the existing consumer deadlines and preserve their exit status. Scheduled browser tools still use the runner's package setup.

## Capability map

The [CI workflow](../.github/workflows/ci.yml) runs the installed package against local brokers. `packed-consumer` requires Mosquitto. The optional `packed-emqx` job uses the same tarball. The browser jobs build their own tarball from the same commit. They run on pull requests that touch the paths in `browser-changes`, on a schedule and on request. No job needs a hosted MQTT service.

| Capability | What the check exercises |
| --- | --- |
| Runnable examples | The [quickstart check](../test/packed/quickstart-check.ts) runs the README TCP echo, the README outbox program, the TypeScript sample and the custom Duplex recipe. It kills the first process of the outbox program while no broker listens, and the second one has to send the saved readings. The [connection examples](../test/packed/connection-examples.ts) use the README WebSocket listener and a private CA. The [launcher](../test/packed/mosquitto-ws.sh) restarts Mosquitto after the reconnect example reports its first subscription and waits for the second. |
| Node TCP, WS and the MQTT 5 handshake | [The echo check](../test/packed/broker.mjs) connects to both brokers on both transports, subscribes, publishes, pings and unsubscribes. |
| Node TLS, WSS, client certificates and proxies | [The Mosquitto launcher](../test/packed/mosquitto-ws.sh) checks trusted certificates, unknown issuers, wrong hostnames, missing client certificates and [proxies](../test/packed/websocket-proxy-check.ts). |
| Browser WebSocket and the portable codec | [The Chromium check](../test/packed/websocket-session-check.ts) runs [the browser client and codec](../test/packed/websocket-session.mjs) over WS with both brokers. Mosquitto also covers WSS and certificate failures. |
| Electron | [The Electron check](../test/packed/electron.ts) runs [the recipe](recipes/electron.md) from an ASAR archive on Linux. It checks sender validation, binary delivery, a ping after a simulated resume, session resumption and an outbox write. |
| Custom byte transports | [The Node client](../test/packed/custom-transport.mjs) uses a TCP stream to Mosquitto. [The portable client](../test/packed/browser.mjs) uses a scripted transport in the browser jobs. |
| Credentials and refusals | [The browser client in Node](../test/packed/browser-password.mjs) checks text, bytes, wrong and missing passwords against Mosquitto. [EMQX](../test/packed/emqx-container.sh) refuses long Client Identifiers on TCP and WS. |
| QoS 0 and 1, Receive Maximum and cancellation | [The echo check](../test/packed/broker.mjs) checks message order with a pending QoS 1 handler and aborts a live session on each broker. [Receive Maximum tests](../test/receive-maximum.test.ts) exercise larger windows and excess packets. |
| QoS 2, Clean Start and Session Expiry | [The EMQX check](../test/packed/session-state.ts) resumes a subscription and receives queued and retained messages on TCP and WS. [The Mosquitto check](../test/packed/qos2.mjs) drops each acknowledgment in both directions. It also checks that a client without session state closes when the broker resumes a session. See the [EMQX limitations](#emqx-611-limitations). |
| Retain, byte payloads and PUBLISH properties | [The TCP check](../test/packed/publish-properties.mjs) sends binary data, a Response Topic, Correlation Data, Content Type, expiry and repeated User Properties through both brokers. [The property tests](../test/publish-options.test.ts) cover Payload Format Indicator. |
| Topic Aliases | [The wire check](../test/bench/wire-bytes.ts) requires compact packets in both directions on EMQX. [Mosquitto sent full topic names](#differences-between-the-brokers). |
| Subscription options and routing | [The echo check](../test/packed/broker.mjs) exercises No Local, Retain As Published, all Retain Handling values and overlapping filters with separate handlers on both brokers. [Scripted tests](../test/subscribe-options.test.ts) cover shared filters and unsupported capabilities. |
| Broker limits | [The CONNACK tests](../test/connack-agreement.test.ts) check the negotiated values. Scripted peers limit [Maximum QoS and Receive Maximum](../test/qos1-publish.test.ts), [retained messages](../test/publish-options.test.ts) and [outgoing packet size](../test/maximum-packet-size.test.ts). |
| Framing and incoming limits | [The echo check](../test/packed/broker.mjs) verifies that each broker skips an oversized message and delivers the next one. [Node](../test/node-receive-limit.test.ts) and [browser](../test/browser-receive-limit.test.ts) tests send oversized input to the client. |
| Diagnostics | [The portable tests](../test/portable.test.ts) check that diagnostics carry only connection states and packet commands. [The browser tests](../test/browser-core-changes.test.ts) check that the password stays out. |
| Keep Alive, timeouts and errors | [A scripted TCP peer](../test/packed/server-keep-alive.mjs) sets Server Keep Alive. [The recovery check](../test/packed/first-connection-recovery.mjs) withholds CONNACK. [Error tests](../test/mqtt-error.test.ts) check codes and whether a session can continue. |
| Backpressure and concurrent operations | Scripted tests control [subscription replies](../test/concurrent-subscriptions.test.ts), [publication limits](../test/outgoing-admission.test.ts), [waiting publishes](../test/publish-wait.test.ts) and [native write space](../test/native-wait.test.ts). |
| Will and graceful shutdown | [The Will check](../test/packed/will-scenario.mjs) covers a normal disconnect, a dropped connection and reason 4 on both brokers. Scripted tests hold [QoS 1](../test/qos1-publish.test.ts) and [QoS 2](../test/qos2-publish.test.ts) acknowledgments during the drain. |
| Cloudflare Workers | [The Workers check](../test/packed/cloudflare.ts) bundles the package with Wrangler and runs it in the Workers runtime over TCP, TLS and WebSocket. |
| Request and response | [Two clients](../test/packed/request.mjs) exchange requests and answers through Mosquitto. |
| Reconnect and recovery | A proxy drops TCP to Mosquitto for [subscription restoration](../test/packed/reconnect.mjs) and [session resumption](../test/packed/session-resume.mjs). [The restart check](../test/packed/emqx-restart.ts) restarts EMQX itself. [Page lifecycle checks](../test/packed/page-lifecycle.sh) use Mosquitto. |

The [MQTT 5 profile](mqtt5-profile.md) lists the individual protocol rules and the tests for malformed packets.

## A second MQTT 5 broker

The optional `packed-emqx` job downloads the tarball that `packed-consumer` tested. It installs the tarball and `ws` in a fresh directory. [The launcher](../test/packed/emqx-container.sh) starts one EMQX 6.1.1 container on two ephemeral loopback ports. It waits for a successful MQTT connection on each port and removes the container even when a check fails.

On TCP and WebSocket the clients exchange messages at QoS 0, 1 and 2. They check handlers for overlapping filters, Will delivery and the packet size limit. A subscriber disconnects and a publisher sends a QoS 2 message while the subscriber is away. The subscriber resumes with the same `createSessionState()` object. Its handler gets the queued message without another SUBSCRIBE. After the subscriber unsubscribes, the publisher sends a retained message. A new subscription gets that message with RETAIN set.

EMQX limits Client Identifiers to 64 bytes in this fixture. On each transport the client checks that a 65-byte identifier gets `ERR_MQTT_REFUSED` with reason `0x85` and that 64 bytes connect. The Chromium job starts its own EMQX container for the browser session and Will checks.

The last TCP check keeps a reconnecting client alive across a container restart. Docker can change the host port. The check waits for the new startup banner, reads the current port and calls `retryNow()`. It requires a new session, a successful SUBACK and an echo on the same topic as before the restart. This checks subscription restoration. The separate session resumption check leaves the broker running.

### Differences between the brokers

EMQX sent one message for each overlapping filter. It acknowledged the unsubscribe before it delivered a buffered message for that filter. Mosquitto delivered the message first. [MQTT 5 section 3.10.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901186) allows a broker to send buffered messages after an unsubscribe. The shared check waits for the handlers before it unsubscribes.

On TCP, [the wire check](../test/bench/wire-bytes.ts) sends six publications per workload. For the mixed workload the client advertises a Topic Alias Maximum of three. EMQX binds the three topics and sends the next three messages with empty topic names and the corresponding aliases. Mosquitto sends all six full topic names. Both brokers accept the client's aliases. [MQTT 5 section 3.3.2.3.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901113) lets each sender decide whether to use aliases.

### A session that Mosquitto forgets

Mosquitto 2.0.22 with `persistence true` keeps sessions across a restart. In our tests it forgot a session when the connection that was open at the restart had started with Clean Start true. It answered the next CONNECT with Session Present false. From then on it kept the session across every restart. MQTT.js and this client got the same answers over TCP and over a WebSocket. A [reconnecting client](reconnect.md#resuming-the-session) with `resume` and no [session file](session-file.md) sends Clean Start true first unless you set `cleanStart: false`. With that option the session also survived the first restart. Use it with a new Client Identifier for each process. The client [stops](reconnect.md#a-session-that-the-state-does-not-hold) if the broker resumes a session that its state does not hold, such as one from an earlier process. A session file sends Clean Start false by default and can continue the session of an earlier process.

### EMQX 6.1.1 limitations

Extra checks found broker behavior that the passing cases above avoid.

- On WebSocket, a subscriber disconnected with an active QoS 2 subscription. Another client published a retained message while the subscriber was away. On resume, EMQX sent the queued PUBLISH with header byte `0x35` in six runs. The original SUBSCRIBE had options byte `0x02`, so [MQTT-3.3.1-12](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901104) requires RETAIN clear for this delivery. Mosquitto cleared it. The CI check uses separate messages for the offline queue and the new subscription.
- [The Mosquitto fault check](../test/packed/qos2.mjs) drops a PUBREC. On resume the client resends the PUBLISH with DUP and the same Packet Identifier as [MQTT-4.4.0-1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901238) requires. Mosquitto acknowledges it and the exchange completes. [EMQX keeps the identifier](https://github.com/emqx/emqx/blob/6.1.1/apps/emqx/src/emqx_session_mem.erl#L372-L386) and replies with PUBREC `0x91`, Packet Identifier in use. The client must stop the exchange. A separate TCP probe then sent a new PUBLISH with DUP clear and that identifier. EMQX returned `0x91` again, although [MQTT-4.3.3-9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901237) requires the broker to treat it as a new message after the refusal.
- These identifiers add up on a link that breaks often. EMQX counts each QoS 2 message whose PUBREL it has not received. With 100 of them, the default `max_awaiting_rel`, it answers the next QoS 2 PUBLISH with DISCONNECT `0x93`, and the publish rejects with `ERR_MQTT_BROKER_DISCONNECT`. `await_rel_timeout` removes old ones after 300 seconds by default, but [EMQX does not start that timer again](https://github.com/emqx/emqx/blob/6.1.1/apps/emqx/src/emqx_channel.erl#L1616-L1619) when a session resumes. In a probe with a timeout of 2 seconds, a resumed session that held 100 of them was closed again 4.6 seconds later. A new session or a higher `max_awaiting_rel` avoids it. [The connection loss test](measurements.md#connection-loss) got there after six seconds with several broken connections a second. It did not happen with `max_awaiting_rel` set to `infinity`.
- EMQX can deliver a QoS 2 message twice when a subscriber reconnects. [What we traced](qos2.md#a-message-that-emqx-delivers-twice)

### Image choice

We chose [EMQX 6.1.1](https://hub.docker.com/v2/repositories/emqx/emqx/tags/6.1.1) for the smaller download and the inbound Topic Alias check. Its compressed Linux amd64 image was 147 MB. [HiveMQ CE 2026.6](https://hub.docker.com/v2/repositories/hivemq/hivemq-ce/tags/2026.6) was 204 MB. With the images cached, the median time from `docker run` to a successful MQTT 5 CONNACK was 8.6 seconds for EMQX and 4.6 seconds for HiveMQ CE. Each ran three times with two CPUs and 1,500 MiB of memory. Both starts fit the five-minute budget.

[The EMQX 6.1.1 license](https://github.com/emqx/emqx/blob/6.1.1/LICENSE#L33-L37) permits non-production use. [EMQX lists testing](https://www.emqx.com/en/content/license-faq) as one such use. [HiveMQ CE uses Apache 2.0](https://github.com/hivemq/hivemq-community-edition).

## Local reproduction

The existing local checks can use native Mosquitto. For a Linux host with Docker, set the broker directory before invoking the container launcher.

```sh
bash test/packed/mosquitto-container.sh --pull
MQTT_BROKER_DIR="$broker_dir" bash test/packed/mosquitto-container.sh -c "$broker_dir/broker.conf"
```

The Linux launcher tests check the digest, network mode, user, read-only mount, argument forwarding and nonzero exit propagation with a scripted Docker command. They run before the hosted job exercises a real container. Windows skips these Linux shell checks. Existing library tests continue to run on Windows.

For EMQX, start with a clean consumer directory that contains the installed tarball and the version of `ws` in `devDependencies`. Run these commands from the checkout.

```sh
cp test/packed/{broker.mjs,will.mjs,will-scenario.mjs,publish-properties.mjs,session-state.ts,emqx-restart.ts} test/bench/wire-bytes.ts "$consumer/"
bash test/packed/emqx-container.sh "$consumer"
```

For the browser check, install the checkout dependencies and Playwright Chromium, then use the same consumer directory.

```sh
cp test/packed/{native-websocket,websocket-session}.mjs "$consumer/"
MQTT_TEST_CHROMIUM=1 bash test/packed/emqx-container.sh "$consumer"
```

## Check the packed types

Build and pack the package. Install the tarball and the pinned Node types into a clean ESM consumer. Copy `test/packed/tcp-only-check.mjs` into the consumer and run it there before anything else, because it needs a consumer without `ws`. Then install `ws` at the version in `devDependencies` because the Node fixtures import `durable-mqtt/ws`.

For a single browser check, copy `consumer.ts`, `consumer.cts`, `tsconfig.json` and `browser.mjs` from `test/packed` into the consumer. For repeated checks, copy those files into a fresh subdirectory each time. The launcher leaves a link to `mqtt-packet` in the directory you pass to it.

The packed browser launcher copies the DOM-only fixture and uses the locked `typescript-stable` alias to check both projects. The normal build, Node packed step and browser launcher use the 7.1.2 compiler. The fixtures check contextual callbacks, mutable platform payloads, QoS discriminants and invalid publish options. The browser tsconfig uses an empty `types` list.

Run Publint 0.3.25 and Are the Types Wrong 0.18.5 against the tarball. Use the latter's `esm-only` profile for the package's ESM and bundler resolution modes. The profile excludes Node 10 and Node 16 CommonJS resolution. The latter predates Node's support for loading ES modules with `require()`. The packed checks use `nodenext` for the [CommonJS consumer](../test/packed/consumer.cts) and check module identity in Node.

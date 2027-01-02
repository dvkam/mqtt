# Implementation notes for the guides

The guides in [docs](../docs) describe what an application sees. This page keeps the details of the code, the tests and the models behind them. The text comes from the guides of January 2027. If a guide says something else, the guide is right.

## Browser client

Guide: [browser-client.md](../docs/browser-client.md)

The preview opens an MQTT 5 session with a [Keep Alive](../docs/deadlines.md#keep-alive) of 60 seconds by default, a clean one unless `cleanStart` is false, and honors a CONNACK Server Keep Alive override. It supports ordinary QoS 0, 1 and 2 subscriptions, text and byte [publishing](../docs/publishing.md) with retain and the MQTT 5 PUBLISH properties, binary received payloads, ping and graceful disconnect. A received message carries every PUBLISH property the broker sent as a flat field. User Properties keep their order and duplicates. [Public client types](../docs/public-types.md#received-message-fields) lists the fields. The codec profile in docs/codec.md defines the accepted broker packets and properties.

The shared session rejects empty subscription filters, misplaced wildcards, NUL, lone UTF-16 surrogates and filters exceeding 65,535 UTF-8 bytes before reserving an identifier or sending. Invalid input leaves an active session usable. An existing terminal failure retains precedence. Valid Unicode pairs, byte-order marks and exact byte-limit filters preserve their original text. Publishing applies the same string limits and rejects both wildcard characters before sending. Invalid publication input leaves the session usable. The browser client rejects shared subscriptions. Set `inboundTopicAliasMaximum` and `outboundTopicAliasMaximum` to opt in to Topic Aliases in each direction.

Subscriptions can run concurrently with independent identifiers. The [subscription guide](../docs/concurrent-subscriptions.md) defines maxPendingSubscriptions, maxPendingSubscriptionBytes, acknowledgment ownership and refusal behavior.

The optional signal applies while opening and during the active connection. Cancellation rejects pending operations and prevents later writes. Cancellation that wins before the final connection handoff rejects `connect`.

The [inbound publication checks](../docs/inbound-publication-validation.md) cover empty names, wildcards and unnegotiated Topic Aliases.
[Outbound Topic Aliases](../docs/outbound-topic-aliases.md) are a separate opt-in option.

The supported TCP, Node WebSocket and browser clients reject CONNECT, SUBSCRIBE, UNSUBSCRIBE and PINGREQ packets from the broker on their first byte, with protocol error `0x82`. They stop processing at that packet and attempt to send DISCONNECT after a successful CONNACK, while the client is still open. The standalone codec can decode packets from both directions. [MQTT 5 sections 2.1.2 and 4.13](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

An empty client ID requires a nonempty server assignment on successful CONNACK. The browser adapter forwards that identifier for the shared session's agreement check. Unsolicited authentication remains unsupported. [Connection agreement](../docs/connack-agreement.md) documents the rules, refusal handling and identity-consistency policy.

A peer close completes the framer. If MQTT input ends inside a packet, pending operations reject with the truncation error. A clean packet boundary retains the transport close reason. Local disconnect, cancellation, an operation timeout and earlier errors stop the framer instead and keep their original outcome, even with partial input.

The browser client applies the same inbound rules as the Node clients. The owner decided this on 16 November 2026, and [design-decisions.md](design-decisions.md) records it.

- AUTH is a protocol error with reason code 0x82, and the client sends DISCONNECT.
- A QoS 0 PUBLISH with DUP set is a protocol error with 0x81, also with DISCONNECT.
- The client refuses a QoS 1 message that no handler takes with reason code 0x83. It accepts and drops such a message at QoS 2. The session goes on. [Inbound QoS 1](../docs/qos1-receive.md#a-message-without-a-handler)
- PUBREC, PUBREL and PUBCOMP reach the session, which uses them for [QoS 2](../docs/qos2.md) exchanges. Without an exchange, a PUBREC gets PUBREL and a PUBREL gets PUBCOMP, each with reason 0x92, and a PUBCOMP is ignored.
- A fixed header with invalid flags fails on its first byte.

`test/browser-core-changes.test.ts` pins each change from the earlier browser client.

Write admission and per-packet receive allocation have separate budgets. A successful QoS 0 publish means local send admission. The [QoS 1 publishing](../docs/qos1-publish.md) and [delivery](../docs/qos1-receive.md) guides describe their separate acknowledgment contracts.

The browser client joins chunks from one turn in WebSocket messages of up to 16 KiB. A chunk is one packet or a group of acknowledgments that the client has already joined. A packet larger than 16 KiB travels alone. The first chunk leaves at once unless the previous turn wrote several chunks. In that case the first chunk joins the rest. If a WebSocket message arrived since the previous turn that wrote, the client sends the [first joined group](../docs/measurements.md#when-the-browser-sends-a-burst) as soon as it holds eight chunks. Later groups, and every group while nothing arrives, use only the byte limit. The last partial group leaves at the end of the turn. MQTT 5 requires a broker to accept several packets in one message (MQTT-6.0.0-2).

The browser client also limits aggregate incoming WebSocket messages with maxWebSocketMessageBytes. The default is twice maxPacketBytes, or two MiB with the default packet limit. A larger batch retires the connection before decoder entry, including a batch whose prefix contains a valid acknowledgment. Pending operations and later writes receive the original error, whose code is `ERR_MQTT_RECEIVE_LIMIT`. It takes precedence over partial MQTT input discarded during cleanup. The limit accepts integers from 1 through 2,147,483,647 and is checked before the socket opens. An exact-limit message is admitted, and a text message fails the session. The browser has already reassembled, and possibly decompressed, a message before the client sees it. So the limit bounds the library's own work, not browser allocation, total receive memory or network backpressure. WebSocket protocol fragments count together, while MQTT fragments sent as separate WebSocket messages are checked one by one. Per-packet maxPacketBytes still applies to MQTT assembled across multiple admitted messages.

A failed ping retires the session before another ping can reuse the acknowledgment slot. Forced retirement starts native close but settles locally, so a silent peer adds no second native-close deadline to the operation timeout. Graceful disconnect waits for native closure up to the operation timeout. A browser cannot cut a WebSocket off, so after that the client stops waiting and resolves. Before step 4 of #171 it rejected with `MQTT WebSocket close timed out`.

Browser TLS trust, client certificates and proxy settings belong to the browser. The packed tests exercise the public client against Mosquitto over WS, WSS through an HTTP/1.1 TLS gateway and a CONNECT proxy.

The packed Vite SSR check covers import and factory construction with WebSocket, window, document and navigator absent. It exercises Vite's default externalized dependency and ssr.noExternal with durable-mqtt bundled. Import and construction start no connection. Create a factory per application session and call connect from the application's client startup hook. Server rendering, hydration, framework lifecycle and server-side connection policy need their own application handling. This check does not claim those behaviors.

The [playground](../playground/README.md) runs the browser client in a page against a scripted broker or a local Mosquitto. [Page lifecycle](../docs/page-lifecycle.md) describes `watchPageLifecycle`, which checks a [reconnecting client](../docs/reconnect.md) when the page comes back from hiding, a freeze or the back-forward cache, and lists the browsers it was not checked in. [QoS 2](../docs/qos2.md) describes QoS 2 publishing and delivery; the playground exposes QoS 0 and 1. The client uses `WebSocket` and not [WebSocketStream](websocket-comparison.md#websocketstream). The bounded consumption experiment and its remaining lifecycle work are documented in engineering/message-stream-comparison.md and #54.

## Codec

Guide: [codec.md](../docs/codec.md)

The browser adapter forwards Receive Maximum, Maximum QoS and PUBACK identifiers and reason codes to the session. The [outbound QoS 1 guide](../docs/qos1-publish.md) describes quota and acknowledgment ownership. The [inbound QoS 1 guide](../docs/qos1-receive.md) describes the opt-in callback and receive window. The [QoS 2 guide](../docs/qos2.md) describes both directions of the four-packet exchange.

The bounded CodecFrames model checks allocation admission, completion before emission and no output after failure. It abstracts complete header validation, byte content and copying. UTF-8, property rules and concrete fragmented parsing are covered by wire-vector tests.

The bounded CodecEndOfInput model checks truncation rejection, no output after successful completion and failure reporting on repeated completion. It uses five abstract states for an open boundary, partial header, partial body, successful end and failure. Sequential method calls and ordinary byte-view reads are assumptions. It does not prove packet conformance, garbage collection behavior or transport shutdown.

The [fixed-wire comparison](codec-comparison.md) records how the pinned decoders handle length encodings, AUTH and repeated User Properties.

The wire rules come from MQTT 5 sections 1.5, 2.1, 2.2 and 3.1 through 3.14. [MQTT 5 specification](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) · [Upstream codec roadmap](https://github.com/mqttjs/mqtt-packet/issues/159)

## Concurrent subscriptions

Guide: [concurrent-subscriptions.md](../docs/concurrent-subscriptions.md)

Both built-in decoders report reserved SUBACK and UNSUBACK reason bytes as 0x82. The browser decoder also reports a zero identifier as 0x82 and an empty results list as 0x81. Node delivers those fields to the session for the same validation. The Node mapping for reserved reason bytes uses the pinned mqtt-packet parser diagnostics. Other decoder failures retain the adapter close path.

The browser dispatches complete packets before a later decoder error. An earlier CONNACK refusal keeps its reason and stops the batch. A successful CONNACK lets the session attempt a reasoned DISCONNECT for a classified acknowledgment error. The browser stops dispatch when the session removes its listener. Broader parser diagnostics remain under #9.

Identifiers use the range 1 through 65,535. Allocation wraps and skips occupied identifiers. Each release owns its entry identity. An old callback cannot delete a newer entry after numeric identifier reuse. A local identity token cannot distinguish an arbitrary stale same-kind wire acknowledgment after legitimate reuse within one connection. This design assumes the peer follows MQTT exchange and ordering rules. Reconnect generation fencing remains separate work under #12.

The initial four regressions failed on the previous implementation. Focused tests cover both completion orders, reversed and wrong-kind replies, duplicate results, refusal, count/byte rejection, timeout, disconnect and uncertain sends. A full-range test keeps ID 1 occupied while allocation wraps and reuses ID 2. It also checks exhaustion and an old release after reuse. TCP, Node WS and browser wire fixtures independently exercise count and byte limits during mutable-option handoff. Packed Mosquitto fixtures run concurrent subscriptions through the installed public clients.

The SubscriptionOwnership model separates reservation, send completion, acknowledgment, successful release, old cleanup and terminal retirement. It uses three abstract identifiers and three lease identities, a two-entry limit, a three-unit byte budget and one- or three-unit request charges. It checks entry/byte bounds, ownership until completion, no early release, kind correlation and no new admission after retirement. Free-ID selection abstracts the numeric cursor. Concrete tests establish wraparound, UTF-8 arithmetic and the full identifier range.

The model assumes synchronous JavaScript state changes and conforming peer/session ordering. It checks safety without a liveness or scheduling guarantee. It excludes refusal codes, payload bytes, native buffers, physical closure and arbitrary stale same-kind wire frames after valid ID reuse. The existing lifecycle models retain their earlier scope. The [allocator comparison](baseline/packet-id-allocator.md) measures both sparse and nearly full ownership. See [inbound QoS 1](../docs/qos1-receive.md) for the receive window and delivery contract.

## Connection agreement

Guide: [connack-agreement.md](../docs/connack-agreement.md)

The constructor captures the requested client ID before listener registration. Both CONNECT and agreement checks use that snapshot. Mutating caller options during registration or after send cannot change it. Validation consumes reply metadata synchronously, without retaining mutable authentication or assignment fields for later acceptance.

The original agreement work ended with 54 cases. It covered every split in the portable codec, custom decoded transports, caller-option mutation, refusal ownership, coalesced success followed by AUTH, and native transport cleanup. The #149 cases exercise back-to-back QoS 0 delivery, refusal, and a CONNECT write failure after an accepted prefix. Public adapter tests also check peer closure and abort-listener removal before fixture cleanup.

Without a provider, ConnackAgreement explores empty and named requested IDs, caller-option mutation, method/data presence, four assignment classes, refusal, acceptance, activation and unsolicited AUTH. Its Deliver transition represents QoS 0 from acceptance onward. Its checks cover the captured wire identity, validation before acceptance and retirement on unsolicited AUTH. String validity is abstracted. The refusal transition represents a refusal without authentication properties. Exact Error identity, UTF-8 arithmetic, negotiated numeric bounds, native closure and server uniqueness remain outside this finite model.

SessionPresentAgreement assumes Clean Start true, and `test/session-resume.test.ts` covers both Session Present values after Clean Start false. SessionHeld covers whether a session state continues the broker's session then.

The baseline replay passed 39 configurations and detected 137 expected faults. The updated replay passes 40 and detects 143. Eight actual source faults remove method rejection, data rejection, AUTH rejection, the missing-assignment check, identity replacement rejection, the wire-ID snapshot, browser assignment forwarding or codec duplicate rejection. Each fails a regression and was restored.

Run `pnpm exec vitest run test/connack-agreement.test.ts test/portable.test.ts`. The [model notes](../verification/README.md) describe source mappings and deliberate fault checks. Broader negotiated MQTT behavior remains under #16, the [enhanced exchange](../docs/authentication.md) under #17, and codec comparison under #9/#111.

## Deadlines

Guide: [deadlines.md](../docs/deadlines.md)

The validation review added failing-before tests for TCP endpoint access, opening a custom transport and fractional native WebSocket timeouts. It also caught a browser handoff leak introduced by revalidating caller-mutated options after opening the socket. A regression now changes timeoutMs during each adapter's handshake and checks that the original attempt completes and disconnects.

The TimeoutAdmission model abstracts valid and invalid configuration, resource acquisition, one caller mutation and one operation. It checks admission before acquisition and reuse of the accepted deadline. Concrete tests cover actual numeric boundaries and adapter handoff. The model does not prove native timer behavior, callback fairness or physical socket cleanup.

## Inbound publication validation

Guide: [inbound-publication-validation.md](../docs/inbound-publication-validation.md)

Run the fixed-wire cases with:

```sh
pnpm exec vitest run test/inbound-publish-topic.test.ts
```

The tests use independent bytes through each public client. They check the coded error, a valid publication before the invalid name, suffix fencing, failure identity and the reason observed by the peer. The original run failed all nine new Topic Name cases. All twelve alias cases also failed before the alias guard was added. A fault that rejected only alias zero failed the nonzero-alias tests. The focused source run passed 144 tests.

The ParserAckNotice, NodeInputLifecycle and BrowserAckOrder models cover downstream ownership and retirement. InboundTopicAliases covers connection-local bindings and alias rejection before delivery. Byte-level name validation and the exact reason codes are checked by the wire tests.

[Property decoding](property-decoding.md) covers the checks on property strings. Other packet-property validation remains under #9.

## Native write reserve

Guide: [native-write-reserve.md](../docs/native-write-reserve.md)

The browser client applies the same reserve through the shared transport core, which classifies each packet before it writes. The raw browser byte transport and its `WriteTraffic` type were removed in step 4 of #171.

### Controlled validation observations

Source pin is 47432a7. The local run used Node 26.13.0 and ws 8.22.1 in Ubuntu 24.04 under WSL. From that checkout, reproduce the real corked checks with `pnpm exec vitest run test/tcp-client.test.ts test/websocket-client.test.ts -t 'reserves native|reserves framed'`. The supported browser and controlled-counter checks are in test/browser-client.test.ts, test/browser-core-changes.test.ts and test/websocket-client.test.ts.

The TCP test corks a real client socket with a total of 32 bytes and an eight-byte reserve. A 24-byte publication fills its allowance; an excess publication leaves writableLength at 24. PINGREQ adds two bytes to 26. The peer sees no new command before uncorking, then receives publication before ping.

The Node ws corked tests use a sixteen-byte reserve and verify these exact frame charges:

| MQTT bytes | Masked header bytes | Observed queued frame bytes |
| ---------: | ------------------: | --------------------------: |
|          6 |                   6 |                          12 |
|        125 |                   6 |                         131 |
|        126 |                   8 |                         134 |
|      65535 |                   8 |                       65543 |
|      65536 |                  14 |                       65550 |

Each case rejects a larger publication before native growth, admits the exact frame and queues an eight-byte framed ping behind it. The WebSocket classification tests also use simulated live counters while exchanging real packets. These deterministic observations establish admission and ordering at the tested seam. They are not throughput or sustained-backpressure measurements. The finite model checks admission projections; concrete tests supply framing and native behavior. The mixed-packet soak remains under #11 with #18.

### QoS 1 refusal before submission

In the TCP regression, a 24-byte QoS 0 write fills the corked publication allowance. A refused QoS 1 request leaves writableLength at 24 bytes and releases its identifier. The two-byte PINGREQ fits behind the queued write. After uncorking, a second QoS 1 request succeeds on the same connection with broker Receive Maximum one.

The Node WebSocket and browser client tests hold the native counter at the publication allowance while checking control and retry on the same connection. The packed browser test runs the public adapter against a scripted peer in Chromium, Firefox and WebKit. The peer observes PINGREQ, the second QoS 1 PUBLISH, another PINGREQ and DISCONNECT in order. The browser regression also replays the Error from an earlier budget refusal through a later native send. The later failure retires the session because its write outcome is uncertain.

Run the focused source checks with `pnpm exec vitest run test/tcp-client.test.ts test/native-qos-one-budget.test.ts test/qos1-publish.test.ts`. These checks exercise admission and cleanup at controlled queue sizes.

## Inbound QoS 1

Guide: [qos1-receive.md](../docs/qos1-receive.md)

Fixed wire vectors cover CONNECT Receive Maximum, QoS 1 SUBSCRIBE and DISCONNECT 0x93. Scripted peers cover separate ID directions, opening delivery, held handlers and writes, overflow, failures and the graceful-close fence. `test/receive-maximum.test.ts` covers the option, the order of handlers and acknowledgments, the limit and the waiting publications at a close, for QoS 1, QoS 2 and both together. Packed Mosquitto fixtures verify that ping still succeeds with the first handler held, then confirm the second QoS 1 delivery after release. The DOM-only type fixture checks that the browser callback and subscription types compile without Node declarations. `test/unhandled-message.test.ts` covers `onMessage` at every QoS and refused messages. `test/inbound-acknowledgement.test.ts` covers a message without a handler over a scripted transport and over the TCP, Node WebSocket and browser clients. It also covers each packet before CONNACK and the granted QoS in the session state.

## QoS 2

Guide: [qos2.md](../docs/qos2.md)

`test/qos2-inbound.test.ts`, `test/qos2-publish.test.ts`, `test/qos2-resume.test.ts` and `test/qos2-held-duplicate.test.ts` drive the public clients over a scripted byte transport and assert the wire bytes. `test/qos2-inbound-fuzz.test.ts` runs 200 seeded random walks for each of six models of a conforming broker, with handlers that settle and connections that end at random steps. The broker keeps its session, loses it and says so, or answers Session Present true for the session that replaced the lost one, and in each case the first copy of a PUBLISH either arrives or may be lost with its connection. In five models the test asserts that every PUBREC follows a fulfilled handler call, that no finished exchange lacks one, and that no handler runs again for a message while an earlier call is pending or fulfilled. The sixth model, a replaced session together with lost first copies, is the [known limit](../docs/qos2.md#known-limit-a-new-message-that-first-arrives-with-dup), and the test asserts that its walks break only that invariant. `test/qos2-codec.test.ts` pins the packet bytes against mqtt-packet. The packed `qos2.mjs` check runs both directions between two installed TCP clients and Mosquitto, through a proxy that logs each PUBLISH, PUBREC, PUBREL and PUBCOMP. The proxy then drops each of PUBREC, PUBREL and PUBCOMP once in each direction and closes the connection. For each of the six losses the check asserts the packets that the resumed session and the broker exchange, with the DUP flag and the reason code 0x92. It also asserts the `resent` list, the `pubrec` and `pubcomp` events and one handler call per message. The check then ends a connection while a handler runs. It asserts that the resumed session writes no PUBREC while that handler runs, calls the handler again after it failed, and writes PUBREC after the second call. The QosTwoOutbound and QosTwoInbound models in `verification/` check the quota slot, the resume phase, one delivery per exchange and an acknowledgment only after a fulfilled handler on bounded instances.

## TCP and TLS

Guide: [tcp-tls.md](../docs/tcp-tls.md)

A real TCP peer holds the TLS handshake open. The test observes the actual TLS socket after TCP connection and checks that no MQTT CONNECT is submitted. A controlled timer checks timeout cleanup, and another test injects a native failure followed by cancellation. Source faults for early MQTT, replaced failure and retained abort listeners fail their regressions.

The installed tarball completes MQTT 5 exchanges over TLS and mutual TLS against Mosquitto. It rejects an unknown CA, a wrong hostname and a missing client certificate. The same broker script retains WS/WSS and proxy checks.

A test connects over TCP and WebSocket to brokers on `127.0.0.1` and `::1`. It checks the server name that the broker sees and that a certificate without the address is rejected.

The opening model checks authentication before MQTT, first failure and release of opening resources. It abstracts cryptography, byte contents, event-loop timing, native TLS buffers and MQTT acknowledgment processing.

TCP and TLS sockets disable Nagle buffering before opening completes. The [socket-delay experiment](baseline/native-socket-delay.md) records the local evidence and its limits.

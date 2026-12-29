# QoS 2 publishing and delivery

QoS 2 delivers each message once through four packets. The sender writes PUBLISH, the receiver answers PUBREC, the sender writes PUBREL and the receiver answers PUBCOMP. The TCP, Node WebSocket, browser and custom transport clients support it in both directions. [MQTT 5 section 4.3.3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

## Publish at QoS 2

```ts
await session.publish('orders/created', payload, { qos: 2 });
```

The promise settles as the table shows.

| Broker answer | Publish promise | What the client does |
| --- | --- | --- |
| PUBREC with a reason below 0x80 | Stays pending | Writes PUBREL on the next microtask, without waiting for any other write. The PUBRELs therefore go out in the order the PUBRECs arrive (MQTT-4.6.0-4), also while an earlier PUBLISH write is still pending. |
| PUBREC with a reason of 0x80 or above | Rejects with `ERR_MQTT_REFUSED`, `fatal: false` and the `reasonCode` | Writes no PUBREL, and frees the quota slot and the Packet Identifier |
| PUBCOMP with reason 0 or 0x92, after the client wrote its PUBREL | Resolves with the [PUBREC result](publishing.md#the-brokers-answer) | Frees the quota slot and the Packet Identifier |

A PUBREC below 0x80 means the broker took ownership of the message. A broker may still wait for the PUBREL before it sends the message to subscribers, and Mosquitto does. The promise therefore resolves at PUBCOMP, when the broker has released the message and the exchange is over.

A PUBCOMP with reason 0x92, Packet Identifier not found, also ends the exchange and resolves the promise. The broker sends it when it no longer knows the identifier. That happens when it released the message earlier and its first PUBCOMP was lost with an earlier connection. The PUBREC had already accepted the message, so the client does not treat 0x92 as a failure.

### When the session ends first

Every pending publish promise rejects with the session's error. `onSessionEnd` and the next `connected` event of a [reconnecting client](reconnect.md#lost-publications) list each written publication in `uncertain`, with its `qos`, its [`tag`](publishing.md#name-a-message) and an `acknowledged` flag.

| `uncertain` entry | What is known | What a resumed session sends |
| --- | --- | --- |
| `qos: 2, acknowledged: false` | No PUBREC below 0x80 arrived. In the usual case none arrived at all, and the broker may or may not have the message. | The PUBLISH again, with DUP set and the same Packet Identifier. The broker recognizes the identifier, so no second copy results. |
| `qos: 2, acknowledged: true` | A PUBREC below 0x80 arrived, so the broker has the message. In the usual case the PUBCOMP is missing, so the broker may not have released the message to subscribers. | Only the PUBREL, never the PUBLISH (MQTT-4.3.3-6). |

After a resume, a `pubrec` event with reason code 0x91 (Packet Identifier in use) means that the broker still has the identifier. It [may already have delivered](packed-broker.md#emqx-611-limitations) the original message, so publishing it again risks a duplicate.

An entry describes a publication whose promise the session end rejected. The exchange itself can be over by then, because an acknowledgment may arrive while the PUBLISH write is still pending. The session state follows the acknowledgments, so `sessionState.inFlight` says what a resumed session continues.

| Arrived while a write of the exchange was pending | `uncertain` entry | Session state and resumed session |
| --- | --- | --- |
| A PUBREC of 0x80 or above | `acknowledged: false` | The exchange ended (MQTT-4.4.0-2). The state no longer holds the publication, and a resumed session sends nothing for it. |
| A PUBREC below 0x80 and then the PUBCOMP | `acknowledged: true` | The exchange ended. The state no longer holds the publication, and a resumed session sends nothing for it. |

Without a resumed session the client sends neither packet again. An entry with `acknowledged: true` then tells you that publishing the message a second time may duplicate it.

## Quota, order and deadlines

- The session reads Maximum QoS from CONNACK. A publish with a higher QoS rejects with `ERR_MQTT_INVALID_ARGUMENT` before anything is written. `session.connection.maximumQos` holds the value.
- QoS 1 and QoS 2 publications share the broker's Receive Maximum and one queue, so they go out in call order. A QoS 2 exchange keeps its quota slot and its Packet Identifier until PUBCOMP, or until a refusing PUBREC. [MQTT 5 section 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)
- Queued and active QoS 2 publications count toward `maxPendingPublishes` and `maxPendingPublishBytes`, as QoS 1 publications do. [Outbound QoS 1](qos1-publish.md#admission-and-quota)
- Each step has its own operation deadline of `timeoutMs`. The first covers the PUBLISH write and the PUBREC. The second starts when the PUBREC arrives and covers the PUBREL write and the PUBCOMP. A missed deadline ends the session with `ERR_MQTT_TIMEOUT`. The exchange keeps its slot until both writes have settled.
- A `signal` withdraws a publication that is still queued. After dispatch an abort rejects the caller's promise with the abort reason, and the exchange still runs to PUBCOMP and keeps its slot until then.
- A built-in transport that refuses the PUBLISH at its write budget rejects that publish with `ERR_MQTT_CAPACITY` and leaves the session usable, as at QoS 1.

### Unexpected acknowledgments

| Packet from the broker | What the client does |
| --- | --- |
| A second PUBREC for an exchange, or a PUBREC for the identifier of a QoS 1 exchange | Ignores it. The exchange keeps the reason code of its first PUBREC. |
| A PUBREC below 0x80 for an identifier without an exchange | Writes PUBREL with reason 0x92, so the broker can drop what it holds. It can still send this reply during the drain. A four-byte Maximum Packet Size leaves no space for the reason code. |
| A PUBREC for a stored PUBLISH that a resumed session has not sent again yet, because it waits for a quota slot | Ignores it. The PUBLISH goes out again with DUP set, and the PUBREC that answers it continues the exchange. |
| A PUBREC of 0x80 or above for an identifier without an exchange | Ignores it |
| A PUBCOMP for an exchange that has no PUBREC yet or whose PUBREL the client has not written yet, or for an identifier without an exchange | Ignores it. The exchange stays pending. |
| A PUBACK for a QoS 2 exchange | Ignores it |
| Packet Identifier 0, an unknown reason code or invalid fixed-header flags | Ends the session. [Error codes](errors.md) |

## Disconnect

`disconnect()` waits for the active QoS 2 exchanges as it waits for QoS 1. A PUBREC that arrives during the drain still gets its PUBREL, and the publish resolves on PUBCOMP before DISCONNECT goes out. When `drainTimeoutMs` passes first, every publication without PUBCOMP rejects with `ERR_MQTT_TIMEOUT` and the message `MQTT publish drain expired. Delivery outcome is unknown`. That includes a publication whose PUBREC already arrived. The client writes nothing after DISCONNECT (MQTT-3.14.4-1), so a PUBREC that arrives then gets no PUBREL. A session state keeps the unfinished exchanges for a resume.

## Receive at QoS 2

```ts
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'qos2-reader',
  async onMessage(message) {
    await saveOrder(message.topic, message.payload);
  },
}).connect();

const { grantedQos } = await client.subscribe('orders/#', { qos: 2 });
```

A QoS 2 subscription needs `onMessage` in the client options or in its own options. Otherwise `subscribe` rejects with `ERR_MQTT_INVALID_ARGUMENT` before it writes. The broker delivers each publication at the lower of its own QoS and the granted QoS (MQTT 5 section 3.8.4), so the handler can also receive messages at QoS 1 and QoS 0. `message.qos` says which one it was. `grantedQos` is 0, 1 or 2, because the broker may grant less than you asked for.

The handler receives the [flat message fields](public-types.md#received-message-fields). At QoS 2 `messageId` is a number and `dup` is a boolean. `QosTwoMessage` names that member of the message type. [A message without a handler](qos1-receive.md#a-message-without-a-handler) says what the client does without `onMessage`.

For each QoS 2 PUBLISH the client takes these steps.

1. It records the delivery under the Packet Identifier and calls the handler.
2. After the handler returns or its promise fulfills, it sends PUBREC in arrival order. [Parallel delivery](qos1-receive.md#parallel-delivery) lets later handlers work while it waits.
3. Until PUBREL arrives, a further PUBLISH with that identifier starts no second handler call (MQTT-4.3.3-10). On the connection that received the first PUBLISH that holds with or without the DUP flag. On a later connection of a resumed session it holds for a PUBLISH with DUP, and one without DUP is a [new message](#a-publish-without-dup-for-a-stored-identifier). One that arrives after step 2 gets PUBREC again. With parallel delivery the repeated PUBREC waits its turn, covers further copies while pending and becomes unnecessary if PUBREL arrives first. One that arrives while the handler still runs gets no PUBREC of its own, because the PUBREC of step 2 answers it. A resumed session holds the PUBREC in the same way while a handler of an earlier connection still runs. [Handler failures](#handler-failures)
4. PUBREL gets PUBCOMP and frees the identifier. A later PUBLISH with it is a new message.

The handler has no time limit unless you set `handlerTimeoutMs`, as at QoS 1. When that limit passes, the session ends with `ERR_MQTT_TIMEOUT` and the transport closes without DISCONNECT, so the broker publishes the Will. The client cannot cancel the handler, which may still finish its own work. On a resumed session the limit also covers the wait for a handler that an earlier connection started. The PUBREC write has the operation deadline of `timeoutMs`. [Inbound QoS 1](qos1-receive.md#flow-control)

A PUBREL for an identifier the client does not know gets PUBCOMP with reason 0x92. When the broker's Maximum Packet Size is 4, that PUBCOMP and the PUBREL with 0x92 above go out in their four-byte form without a reason code, because MQTT-3.2.2-15 forbids a larger packet.

### Handler failures

A handler that throws or rejects ends the session without PUBREC, as a QoS 1 handler does. The client forgets that delivery, so the PUBLISH that a resumed session receives again reaches the handler a second time, with `dup: true`.

A handler can still run when its connection ends, for example after the deadline above. Its delivery stays recorded, and its own outcome settles it later.

| The earlier handler | What a resumed session does with the duplicate PUBLISH |
| --- | --- |
| Fulfilled before the duplicate arrived | Sends PUBREC and does not call the handler |
| Rejected before the duplicate arrived | Calls the handler again, with `dup: true` |
| Still runs when the duplicate arrives | Holds the PUBREC until the handler settles. When it fulfills, the client sends PUBREC on the current connection. When it fails, the client calls the handler again on the current connection, with `dup: true`, and continues as for any delivery. |

In the third case the current connection treats the duplicate as the connection that started the handler would. The broker cannot finish the exchange before the PUBREC, so a handler that fails afterwards does not lose the message, and a duplicate starts no second handler while the first still runs. Each publication waits for its own outcome, even if several handlers outlive the connection. The client sends PUBREC, and later PUBCOMP, only for a publication whose handler fulfilled.

- The publication counts against the Receive Maximum of the current connection. A QoS 0 PUBLISH still flows, and a second duplicate changes nothing. A further QoS 1 or QoS 2 PUBLISH waits for a handler slot, or ends the session with DISCONNECT 0x93 when it exceeds the Receive Maximum, as it does while a handler of the current connection runs.
- The wait has no limit unless you set `handlerTimeoutMs`, which then counts from the duplicate. When it passes, the session ends with `ERR_MQTT_TIMEOUT` and the transport closes without DISCONNECT. A handler call that follows a failed handler gets the whole limit again. A handler that runs longer ends each connection that waits for it, so set `handlerTimeoutMs` above the longest run of the handler.
- A PUBREL that arrives before the PUBREC is a protocol error with reason 0x82. That also holds when no duplicate arrived on the current connection.

| While the client holds the PUBREC | What happens |
| --- | --- |
| The current connection ends | The client writes nothing for the publication. The handler keeps running, and the next resumed session holds the PUBREC of the next duplicate in the same way. |
| `disconnect()` is called | If the earlier handler fulfills during the drain, the client can send PUBREC until it writes DISCONNECT. If the handler fails, the client leaves the publication for the next resume. |
| A later connection gets Session Present false | The client forgets the publication. A PUBLISH with its Packet Identifier is then a new message, and the outcome of the old handler changes nothing. |
| No connection follows | The outcome of the handler changes nothing. The client still observes a rejection, so the runtime reports no unhandled rejection. |

The outcome of a handler changes only its own delivery. After Session Present false a message that got the same Packet Identifier in the new session is neither delivered twice nor taken for a duplicate. When the handlers of two earlier connections still run, each answers only the duplicate of its own publication.

### Flow control

The client sends a Receive Maximum in CONNECT, 16 unless `receiveMaximum` sets another value. A QoS 2 publication counts against it from its PUBLISH until the client has submitted its PUBCOMP. A PUBLISH that exceeds it ends the session with `ERR_MQTT_PROTOCOL` and DISCONNECT 0x93. By default handlers run one at a time in arrival order, and the publications behind the running one wait. The next one can start as soon as the PUBREC before it was written, so it does not wait for the PUBREL of the publication before. In this serial mode a publication that arrives during a PUBCOMP write waits for it to settle. With [parallel delivery](qos1-receive.md#parallel-delivery), a handler can start during a PUBCOMP write. [Choosing a Receive Maximum](qos1-receive.md#choosing-a-receive-maximum) A PUBREL that arrives before the client sent its PUBREC, and a PUBLISH that uses the identifier of an open exchange for another message before the client sent its PUBCOMP, are protocol errors with reason 0x82. An identifier that has waited for PUBREL since an earlier connection does not count, because the Receive Maximum starts over with each connection. Its PUBLISH counts when the broker sends it again on this connection.

During the drain the client still answers PUBREL with PUBCOMP and a repeated PUBLISH for an earlier delivery with PUBREC. A handler that finishes successfully during the drain also gets its PUBREC. A [session file](session-file.md) must commit the delivery before PUBREC and its removal before PUBCOMP. These commits share the drain deadline with outbound exchanges. If DISCONNECT goes out first, the client writes no further packet (MQTT-3.14.4-1).

### Known limit

Calling `disconnect()` stops new deliveries. The client discards queued messages and leaves them and new PUBLISH packets unanswered. MQTT-4.5.0-2 requires acknowledgment even when the application ignores a message, but sets no deadline. The client leaves these deliveries unfinished so the broker can send them again when the session resumes. Acknowledging them now would lose them. Without a resume the broker drops them when the session expires. The client never waits for a handler to finish because the handler may itself await `disconnect()`.

### A message that Mosquitto delivers twice

Mosquitto up to and including version 2.1.4 can send a QoS 2 message again after its exchange is over, and the handler then gets it twice. MQTT-4.3.3-6 forbids the broker to send the PUBLISH again once it has sent PUBREL. It happens in this order.

1. A connection ends after the client has sent PUBCOMP and before Mosquitto has read it.
2. The client resumes the session, and that connection ends before Mosquitto has sent the PUBREL again.
3. On the next connection [Mosquitto has forgotten](https://github.com/eclipse-mosquitto/mosquitto/blob/v2.1.4/src/database.c) that only the PUBREL was left. It sends the PUBLISH with DUP.

The client cannot tell this PUBLISH from a new message whose first copy was lost. MQTT-4.3.3-12 makes the client treat a PUBLISH as a new message once it has sent PUBCOMP for that Packet Identifier. We saw the repeats when connections broke several times a second and thousands of messages waited in the broker. Two commits on the master branch of Mosquitto fix this together, [45a934ba](https://github.com/eclipse-mosquitto/mosquitto/commit/45a934ba) and [9e81ccc5](https://github.com/eclipse-mosquitto/mosquitto/commit/9e81ccc5). Version 2.1.4, the newest on 28 December 2026, contains neither.

### A message that EMQX delivers twice

EMQX 6.1.1 can forward one QoS 2 message to a subscriber twice, as two messages with different Packet Identifiers and without DUP. We traced it on 29 December 2026. The publisher sent the message once and finished its exchange, and both copies reached the subscriber on one connection. The connections of the subscriber broke several times a second in this test.

The source suggests how it happens. While EMQX transfers a session that it holds in memory, [the new process subscribes and checks its mailbox](https://github.com/emqx/emqx/blob/6.1.1/apps/emqx/src/emqx_session_mem.erl#L738-L756) before [the old process unsubscribes](https://github.com/emqx/emqx/blob/6.1.1/apps/emqx/src/emqx_channel.erl#L1541-L1544). A message that reaches both after that check can escape the comparison that removes copies.

### If a repeated message would do harm

The client cannot recognize the copies in either case. If your application must never process a message twice, have the publisher put its own identifier in each message, for example in a User Property. Store the identifier and the result of the work in one transaction, so that a crash cannot separate them. Do not use `messageId` or `dup` for this, because a broker reuses Packet Identifiers for other messages.

## Resumed sessions

A `sessionState`, or a reconnecting client with `resume: true`, keeps both directions across connections. [Resuming the session](reconnect.md#resuming-the-session)

| Stored when the connection ended | After a CONNACK with Session Present true |
| --- | --- |
| A QoS 2 publication without PUBREC | The client sends the PUBLISH again with DUP and its Packet Identifier. A `pubrec` event and then a `pubcomp` event report the broker's answers. |
| A QoS 2 publication with a PUBREC below 0x80 | The client sends only PUBREL. A `pubcomp` event reports the answer. The state dropped the payload when the PUBREC arrived. |
| The identifier of an inbound QoS 2 publication whose handler fulfilled, and that got no PUBREL | A duplicate PUBLISH gets PUBREC without a handler call, and the PUBREL gets PUBCOMP with reason 0. |
| The identifier of an inbound QoS 2 publication whose handler still runs | A duplicate PUBLISH waits for the handler. PUBREC follows when it fulfills, and a second handler call when it fails. [Handler failures](#handler-failures) |

The client sends each PUBREL in the order the PUBRECs arrived, and then each PUBLISH in the order of the first writes (MQTT-4.6.0-1 and MQTT-4.6.0-4). The Receive Maximum holds back only PUBLISH packets, so every stored PUBREL goes out, however many there are (MQTT-3.3.4-8 and [section 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). Every continued exchange still holds a quota slot until it ends, so a stored or new PUBLISH waits while the open exchanges fill the Receive Maximum. A CONNACK with Session Present false drops the stored publications and the inbound identifiers, and the `connected` event lists the publications in `dropped`. A stored QoS 2 PUBLISH conflicts with a broker whose Maximum QoS is now below 2, and the connection ends with `ERR_MQTT_SESSION_CONFLICT`. A stored PUBREL has no such conflict.

### A PUBLISH without DUP for a stored identifier

A broker can lose its session while the client keeps the stored identifiers. The broker says so with Session Present false, and the client then drops them. That CONNACK can be lost with its connection. The next CONNACK then says Session Present true for the broker's new, empty session, and the client cannot tell it from the session it remembers. The new session numbers its Packet Identifiers from scratch, so a new message can arrive under an identifier that the client still holds from an earlier connection.

The client reads the DUP flag to tell the two apart, which works when the first copy of the new message arrives. MQTT 5 section 3.3.1.1 says that DUP 0 "indicates that this is the first occasion that the Client or Server has attempted to send this PUBLISH packet", and MQTT-3.3.1-1 that "The DUP flag MUST be set to 1 by the Client or Server when it attempts to re-deliver a PUBLISH packet". A sender also gives a new PUBLISH an identifier that no open exchange has (MQTT-2.2.1-4) and sends a PUBLISH again only after a reconnect (MQTT-4.4.0-1). Within one session a PUBLISH without DUP therefore never carries an identifier that the receiver recorded on an earlier connection.

| QoS 2 PUBLISH whose identifier an earlier connection recorded | What the client does |
| --- | --- |
| With DUP | Takes it for the PUBLISH sent again, as the tables above say |
| Without DUP | Takes it for a new message. It drops the old record, calls the handler and sends PUBREC after it. A handler of the earlier connection that still runs changes nothing afterwards. |

A session cannot change within one connection. A QoS 2 PUBLISH with the identifier of an open exchange of the connection is a duplicate with or without DUP, until the PUBREL.

MQTT-4.3.3-10 asks the receiver to answer "any subsequent PUBLISH packet with the same Packet Identifier" with PUBREC until the PUBREL, and does not name the DUP flag. The only remark of the specification on how a receiver reads the flag is about DUP 1 and is not normative: "The receiver of an MQTT Control Packet that contains the DUP flag set to 1 cannot assume that it has seen an earlier copy of this packet." The client follows MQTT-4.3.3-10 for every PUBLISH that a conforming broker can send within one session. A broker that sends a QoS 2 PUBLISH again without DUP on a resumed session breaks MQTT-3.3.1-1, and the handler then gets that message a second time.

#### Known limit: a new message that first arrives with DUP

The DUP flag closes only a part of this loss. The client still acknowledges a message that no handler received when three things coincide.

1. The broker replaces the session.
2. The CONNACK that says so is lost, so the client keeps its stored identifiers.
3. The first copy of a new message under a stored identifier is lost with its connection too.

The broker then sends that message again with DUP, as MQTT-3.3.1-1 requires, and nothing on the wire tells it from the stored publication. The client treats it as the tables above say. It answers with PUBREC when the stored handler fulfilled, or it waits for the stored handler and answers when that one fulfills. The handler never gets the new message. A review reproduced the case with a scripted transport and with Mosquitto 2.0.18. `test/qos2-inbound-fuzz.test.ts` keeps it as the one broker model whose walks break the invariant, and the `QosTwoInboundTransit` configuration of the model shows the same.

To keep the session across a process restart on Node, use a [session file](session-file.md).

## Cost

These numbers come from Node 26.13.0 and an in-memory transport that answers each packet from inside the write call, so they show the client's own work. The heap bytes are the growth of `total_allocated_bytes` from `v8.getHeapStatistics()` over 200,000 publishes of a 16-byte text payload, as the median of four rounds in one process. The counter does not depend on machine load, and repeated runs differ by a few bytes.

| Publish | Heap bytes per publish on `main` at d4c0573, before QoS 2 | With QoS 2 |
| --- | ---: | ---: |
| QoS 0 | 3,012 | 3,012 |
| QoS 1 | 9,923 | 9,921 |
| QoS 1 with a session state | 10,380 | 10,377 |
| QoS 2 | | 18,453 |
| QoS 2 with a session state | | 19,181 |

A QoS 2 publish allocates 1.9 times the bytes of a QoS 1 publish, because it runs two acknowledged steps with a deadline each. On an otherwise idle machine it measured about 119,000 publishes per second, against about 196,000 at QoS 1. `test/bench/packed-qos1-qos2.ts` repeats the timing against an installed tarball. `MQTT_TEST_QOS` selects 1 or 2, and `MQTT_TEST_SESSION_STATE=1` adds a session state.

`publish(topic, payload, { qos: 2 })` is a runtime option, so a bundler cannot drop the exchange code and every client carries it. The packed check in CI bundles the portable browser import. That bundle measured 91,212 bytes and 22,777 bytes gzipped for this change, against 84,025 and 21,106 on `main` at d4c0573, which is 7,187 bytes and 1,671 gzipped more.

## Verification

`test/qos2-inbound.test.ts`, `test/qos2-publish.test.ts`, `test/qos2-resume.test.ts` and `test/qos2-held-duplicate.test.ts` drive the public clients over a scripted byte transport and assert the wire bytes. `test/qos2-inbound-fuzz.test.ts` runs 200 seeded random walks for each of six models of a conforming broker, with handlers that settle and connections that end at random steps. The broker keeps its session, loses it and says so, or answers Session Present true for the session that replaced the lost one, and in each case the first copy of a PUBLISH either arrives or may be lost with its connection. In five models the test asserts that every PUBREC follows a fulfilled handler call, that no finished exchange lacks one, and that no handler runs again for a message while an earlier call is pending or fulfilled. The sixth model, a replaced session together with lost first copies, is the [known limit](#known-limit-a-new-message-that-first-arrives-with-dup), and the test asserts that its walks break only that invariant. `test/qos2-codec.test.ts` pins the packet bytes against mqtt-packet. The packed `qos2.mjs` check runs both directions between two installed TCP clients and Mosquitto, through a proxy that logs each PUBLISH, PUBREC, PUBREL and PUBCOMP. The proxy then drops each of PUBREC, PUBREL and PUBCOMP once in each direction and closes the connection. For each of the six losses the check asserts the packets that the resumed session and the broker exchange, with the DUP flag and the reason code 0x92. It also asserts the `resent` list, the `pubrec` and `pubcomp` events and one handler call per message. The check then ends a connection while a handler runs. It asserts that the resumed session writes no PUBREC while that handler runs, calls the handler again after it failed, and writes PUBREC after the second call. The QosTwoOutbound and QosTwoInbound models in `verification/` check the quota slot, the resume phase, one delivery per exchange and an acknowledgment only after a fulfilled handler on bounded instances.

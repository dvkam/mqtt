# The session state and its store

The client keeps the state of an MQTT session behind one internal interface. `createSessionState()` keeps it in memory, and the [Node session file](../docs/session-file.md) keeps it in SQLite. This page says what a store has to do and when the client waits for it. An application does not need it.

The interface is `SessionBinding` in `src/sessionState.ts`. Each store provides its members and registers them with `registerSessionBinding`. The same rules hold for both, and `test/session-store-conformance.ts` states them as tests that any store has to pass.

## The lease

A connection claims the state before its transport opens and gets a lease. One lease exists at a time. The lease carries every step that changes the state, and each step is synchronous. A store that writes to a disk applies a step to a copy in memory and writes it later.

| Member | When the client calls it |
| --- | --- |
| `setCleanStartPending` | With true just before the transport takes a CONNECT with Clean Start true, and with false when a valid CONNACK refuses that CONNECT. |
| `resume` | After CONNACK, with the Session Present flag. It returns the stored exchanges or the error that ends the connection. |
| `record` | When a new QoS 1 or QoS 2 publication gets its Packet Identifier, before its first PUBLISH. |
| `settle` | When a PUBACK arrives. |
| `received` | When a PUBREC arrives. |
| `completed` | When a PUBCOMP arrives. |
| `forget` | When the write budget turned a new publication away before any byte of it left. |
| `inbound.begin`, `inbound.failed` | When the handler of an inbound QoS 2 message starts, and when it fails. A store writes nothing for them. |
| `inbound.delivered` | When that handler fulfilled. |
| `inbound.release` | When the PUBREL arrives. |
| `requested` | Before a SUBSCRIBE is written, once for each of its filters. The QoS counts until `answered`, which the client also calls when the session ended before the write. The second argument says whether the subscription has a handler of its own. |
| `answered` | When the SUBACK arrives, or when the client refused the SUBSCRIBE before its write. The client calls it once for each filter. |
| `granted` | When a SUBACK grants a QoS. |
| `commit` | Before each packet of the next table. A store that keeps nothing durable has no `commit`. |
| `release` | When the connection ended. |

If the state held a session and a Clean Start went unanswered, `release` leaves `requiresCleanStart()` true. The next connection must [start a new session](../docs/connack-agreement.md#an-unanswered-clean-start). The session file records that possibility before the CONNECT write, in `beforeConnect`. The state in memory tracks it within one process.

The lease has a session epoch. The epoch counts the broker sessions that the state has held. It goes up when a CONNACK with Session Present false replaces a session that the state held, and when a reconnecting client resets the state. A step through a lease of an earlier epoch changes nothing, and neither does a step through a lease that was released. There is one exception. A handler of an inbound QoS 2 message can settle after its connection ended, so `inbound.delivered` and `inbound.failed` still count, and the token of the delivery keeps them away from a later session. The client calls `answered` for each filter of a SUBSCRIBE that it never wrote before it calls `release`, so the last commit includes that.

Several [parallel deliveries](../docs/qos1-receive.md#parallel-delivery) can still be running when their connection ends. A resumed connection waits for each earlier QoS 2 outcome separately. When its lease ends, `inbound.stopWaiting` detaches those waits. The identifiers and tokens remain so the handlers can still record their outcomes.

## What waits for a commit

`commit()` returns undefined when every change is durable. Otherwise it returns a promise that fulfills once every change made before the call is durable. The client waits for it before it writes a packet that tells the broker something the state must not forget.

| Before the client writes | This is durable | Without the wait, a process that stops in between |
| --- | --- | --- |
| The first PUBLISH of a QoS 1 or QoS 2 publication | The publication with its Packet Identifier | Forgets a Packet Identifier that the broker holds. A new QoS 2 publication with that identifier gets PUBREC and is never delivered (MQTT-4.3.3-10). |
| PUBREL | That the PUBREC arrived | Sends the PUBLISH again after the broker released the message, which delivers it twice (MQTT-4.3.3-6). |
| PUBREC | That the handler fulfilled | Has no record of the delivery. When the PUBREC did not reach the broker, the broker sends the PUBLISH again and the handler runs a second time, so the window depends on the network. With the wait, only a stop between the handler's return and the commit runs the handler twice. |
| PUBCOMP | That the PUBREL arrived | Keeps a Packet Identifier that the broker has freed. The broker may give it to a new message (MQTT-4.3.3-12), which then gets PUBREC without a delivery. |
| Any packet after a CONNACK that started a session | The new session | Continues, after a restart, the session that the broker replaced. |
| SUBSCRIBE at QoS 1 or 2 | The highest QoS the broker may deliver, including this request | Can resume without a handler and [lose a message](../docs/qos1-receive.md#a-message-without-a-handler) that the broker queued for this subscription. |

The client also waits before `publish()` rejects for a refusal by the broker or for a write budget error. The caller may publish the message again once it knows, and a restarted process must not send the stored copy as well (MQTT-4.4.0-2). `disconnect()` resolves once the last changes are durable. It waits for them after the DISCONNECT went out and the transport closed, and `onSessionEnd` has reported `disconnect` by then. When the store fails in that wait, `disconnect()` rejects with the error of the store, because the last changes are not durable and no other channel reports an error after the session ended. When the wait outlasts `timeoutMs`, `disconnect()` rejects with `ERR_MQTT_TIMEOUT`. In both cases the client writes nothing more and closes nothing again.

Nothing waits for the record of a PUBACK or a PUBCOMP. A process that stops before it is durable sends the PUBLISH again with DUP, which QoS 1 allows, or a PUBREL that the broker answers with PUBCOMP.

Five more rules for the wait:

- The PUBLISH packets of new publications leave in the order of their records, which is the order a resumed session sends them again in (MQTT-4.6.0-1). The PUBRELs leave in the order the PUBRECs arrived (MQTT-4.6.0-4), and the PUBRECs in the order of their PUBLISH packets (MQTT-4.6.0-3). A store may fulfill one wait and make the next change durable in the same turn, and `commit()` then returns undefined for the next one. So each wait before a first PUBLISH also waits for the wait of the PUBLISH before it, and each wait before a PUBREL for that of the PUBREL before it. PUBREC and PUBCOMP share one chain, so each wait before either also waits for the wait of the PUBREC or PUBCOMP before it. The receive slot alone does not order the PUBRECs, because a PUBLISH that the broker sends again for a delivery of an earlier connection gets its PUBREC without the slot. The client calls `commit()` in the turn of the change, so a change joins the batch that waits, and it calls `commit()` no more once the session ended.
- While a SUBSCRIBE waits, later SUBSCRIBE, UNSUBSCRIBE and PUBLISH packets wait behind it. The wait ends before SUBACK. A QoS 0 subscription cannot raise the highest QoS the broker may deliver, so it starts no commit.
- The operation timeout covers the wait. A commit that outlasts `timeoutMs` ends the session with `ERR_MQTT_TIMEOUT`, and the packet is not written. The record can still reach the disk. On resume the client sends stored publications and checks for a handler even if the SUBSCRIBE never left.
- A commit that rejects ends the session with the error of the store. The client writes DISCONNECT with reason 0, so the broker keeps its session. When `disconnect()` already made its DISCONNECT due, the client writes no second one and closes the transport. A commit that rejects after the session ended changes nothing on the wire.
- A DISCONNECT that became due during the wait is the last packet (MQTT-3.14.4-1). The change stays stored for the next connection.

The state in memory has no `commit`. The waits sit in wrappers that the client installs only for a store with `commit`, so the message path of every other session is the code it was before the lease.

## What a store must get right

`test/session-store.test.ts` runs the suite against the state in memory and against a test store, `test/experiments/durable-session.ts`, which logs each change and makes it durable when the test says so or one loop turn later. `test/session-durable-order.test.ts` drives the public client with that store and checks each row of the table on the wire. Two mistakes of a store with a group commit are in the suite, each with a store that makes it:

- A batch that starts inside the first `commit()` of a loop turn holds one change, and every other change of that turn waits for a second write. The batch has to start one turn later.
- A `commit()` that starts the batch has to return the promise it took before the start. A store that returns what its variable holds afterwards returns undefined, the client takes that for "everything is durable", and the packet leaves before its record is on the disk.

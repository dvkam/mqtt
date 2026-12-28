# Inbound QoS 1 delivery

Set `onQosOneMessage` when creating a supported TCP, Node WebSocket, browser or portable packet client, or [one handler for every message](#a-message-without-a-handler). Request QoS 1 with `subscribe(topic, { qos: 1 })`. The broker can grant QoS 0. Set `onMessage` too if the application handles those deliveries. Both handlers receive their respective QoS even if they share a topic.

```ts
import { createTcpClient } from 'mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'reader',
  async onQosOneMessage(message) {
    await saveReading(message.topic, message.payload);
  },
}).connect();

await client.subscribe('sensors/+/temperature', { qos: 1 });
```

Node handlers receive a `Buffer`. Browser handlers receive a `Uint8Array`. The QoS 1 callback also receives a numeric `messageId` and boolean `dup`. `QosOneMessage` and `SubscribeOptions` are exported types. The QoS 0 callback keeps its existing payload and QoS types. Both callbacks receive the [flat message fields](public-types.md#received-message-fields).

## Flow control

The client sends a Receive Maximum in CONNECT, 16 by default. The broker sends up to that many publications before it waits for an acknowledgment. Set `receiveMaximum`, an integer from 1 to 65,535, to change it. The client sends PUBACK after the handler returns or fulfills. The operation deadline covers the handler and PUBACK write. Control packets and QoS 0 callbacks can proceed while the handler waits. Incoming IDs are scoped to the broker-to-client direction, so an outgoing exchange may hold the same number. The broker can reuse an ID after PUBACK. The new delivery still reaches the handler when its DUP flag is set. [MQTT 5 sections 2.2.1, 3.1.2.11, 4.3.2, 4.6 and 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

A QoS 1 publication can arrive with successful CONNACK while the local CONNECT write is settling. The session keeps such publications, up to the Receive Maximum, and delivers them at activation. The handler can run before the connection promise resolves.

Handlers run one at a time in arrival order, whatever the Receive Maximum is, and the PUBACKs leave in that order (MQTT-4.6.0-2). The publications behind the running handler wait in memory. A publication counts against the Receive Maximum until the client submits its PUBACK. The peer can receive that PUBACK before the native send callback completes and send another publication, so one more than `receiveMaximum` can be in memory until the write settles. The next handler starts after that. With the default, that is one delivery and up to 16 waiting publications. Native framing and packet size limits apply separately.

### Choosing a Receive Maximum

The broker can send `receiveMaximum` QoS 1 messages per round trip. At 20 ms the default of 16 allows at most 800 messages per second, and a value of 1 at most 50, however fast the handler is. The [receive window measurement](measurements.md#inbound-receive-window) shows how the rate grows with the value.

Without a value in CONNECT, MQTT 5 section 3.1.2.11.3 makes the broker assume 65,535, and MQTT.js 5.18.1 and the HiveMQ MQTT client for Java use that value by default. The broker then sets the limit. Without configuration, Mosquitto 2.0.22 sends 20 messages to such a client, and it follows an explicit value above 20. EMQX takes the smaller of the client's value and its own limit, which is 32 without configuration. This client sends 16, so the memory for waiting messages has a bound that does not depend on the broker.

Change the value for these reasons.

- A larger value costs memory. The waiting publications can hold `receiveMaximum` times `maxPacketBytes`, which is 16 MiB for the default of 16 publications and the default packet limit of 1 MiB. Lower `maxPacketBytes` when the messages are small. The broker then [discards a larger publication](tcp-packet-input.md#maximum-packet-size-in-connect) for this client without a notice.
- A larger value does not run handlers in parallel. A handler that takes longer than the round trip limits the rate at any value.
- After a connection loss, the broker sends each unacknowledged message of the session again. More messages can therefore arrive twice with a larger value. Set 1 to repeat at most one.
- The operation deadline covers one handler and its PUBACK write. It does not include the time a publication waits.

## Failure and close

A handler rejection, inbound deadline, or failed PUBACK write retires the connection and preserves its first failure. An excess publication triggers a bounded attempt to send DISCONNECT with reason 0x93 before forcing transport closure. The public error keeps code 0x93 if that report cannot be written. Graceful disconnect stops new deliveries, discards the waiting publications and prevents late PUBACK submission. An already-running handler can finish its own application work. The client cannot cancel that work.

QoS 1 delivers at least once. The client keeps no record of inbound QoS 1 messages between connections. When a session resumes with `cleanStart: false`, the broker sends again, with DUP set, each message the client has not acknowledged, and the handler receives it again. The application owns durable or idempotent processing and should handle repeat delivery. [Resuming the session](reconnect.md#resuming-the-session) [QoS 2](qos2.md#receive-at-qos-2) describes delivery that happens once.

## A message without a handler

A QoS 1 or QoS 2 message can arrive that no handler takes. It then comes from a subscription that this client did not make, because `subscribe()` rejects a QoS above the handlers. The broker assigned that subscription, or another program made it under the same Client Identifier.

MQTT-4.5.0-2 reads "The Client MUST acknowledge any Publish packet it receives according to the applicable QoS rules regardless of whether it elects to process the Application Message that it contains". The session goes on in both cases, and the client answers as follows.

| Message without a handler | Answer | Event for `onDiagnostic` |
| --- | --- | --- |
| QoS 1 | The client refuses it with PUBACK and reason code 0x83, Implementation specific error. MQTT 5 section 3.4.2.1 describes that code as "The PUBLISH is valid but the receiver is not willing to accept it." | `{ kind: 'refused', qos: 1 }` |
| QoS 2 | The client accepts it with PUBREC, finishes the exchange and drops the message. | `{ kind: 'dropped', qos: 2 }` |

Either message is lost for this client. MQTT-4.4.0-2 forbids the broker to send a refused one again, and an accepted one is finished. No answer in MQTT 5 makes a broker keep one message for later. Set `onUnhandledMessage` to receive these messages. If you do not set it, set [`onDiagnostic`](recipes/using-logs-to-debug.md) to learn that messages were lost.

```ts
import { createTcpClient } from 'mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'reader',
  async onUnhandledMessage(message) {
    await saveReading(message.topic, message.payload);
  },
}).connect();

await client.subscribe('sensors/+/temperature', { qos: 2 });
```

`onUnhandledMessage` receives each message that no other handler takes, at every QoS, and `message.qos` says which one it was. It takes the place of each of `onMessage`, `onQosOneMessage` and `onQosTwoMessage` that you leave out, so it can also be the only handler of a client. The client acknowledges a message after the handler returned or its promise fulfilled, as it does for the other handlers.

The handlers also set the highest QoS that `subscribe()` accepts.

| Handlers in the client options | Highest QoS of `subscribe()` | A message that no subscription handler takes |
| --- | --- | --- |
| None, or only `onMessage` | 0 | QoS 1 is refused, and QoS 2 is accepted and dropped |
| `onQosOneMessage` | 1 | QoS 2 is accepted and dropped |
| `onQosOneMessage` and `onQosTwoMessage` | 2 | Goes to the handler for its QoS |
| `onUnhandledMessage`, alone or with others | 2 | Goes to the handler for its QoS, or else to `onUnhandledMessage` |
| `onQosTwoMessage` without `onQosOneMessage` and without `onUnhandledMessage` | None. `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens, because a QoS 2 subscription also delivers QoS 1 publications. | |
| A QoS 1, QoS 2 or `onUnhandledMessage` option that is neither a function nor undefined, such as `null` | None. `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. | |

A QoS 0 message without a handler is dropped, because QoS 0 has no acknowledgment.

The client reports one event for each message. The event has no topic, as diagnostics carry no packet contents. A message without a handler takes its turn among the handlers, so PUBACK and PUBREC packets still leave in arrival order.

The client does not refuse at QoS 2 because of [a bug in Mosquitto](https://github.com/eclipse-mosquitto/mosquitto/issues/3879) up to and including version 2.1.4. Section 4.9 of MQTT 5 has the broker free the place of a message in the Receive Maximum when a PUBREC with an error code arrives, and Mosquitto does not. After as many refused QoS 2 messages as the Receive Maximum, 16 by default, it would deliver no further QoS 1 or QoS 2 message on that connection. Mosquitto handles a refusal at QoS 1 correctly.

MQTT.js 5.18.1 acknowledges such a message with success, also when the application has no `message` listener. The publisher and the broker then cannot tell it from a message that was processed.

A PUBLISH above the Maximum QoS of the broker's CONNACK ends the session with `ERR_MQTT_PROTOCOL`, and the client sends DISCONNECT with reason 0x9B. MQTT 5 section 3.3.4 names that code: "If a Client receives an unsolicited Application Message (not resulting from a subscription) which has a QoS greater than Maximum QoS, it uses a DISCONNECT packet with Reason Code 0x9B (QoS not supported) as described in section 4.13 Handling errors."

### Before CONNACK

MQTT-3.2.0-1 reads "The Server MUST send a CONNACK with a 0x00 (Success) Reason Code before sending any Packet other than AUTH". A PUBLISH of any QoS, a PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK or PINGRESP that arrives before CONNACK ends the attempt, whatever handlers the client has. `connect()` rejects with `ERR_MQTT_PROTOCOL` and reason 0x82, and the error is a `ProtocolInputError`. The client sends no DISCONNECT and closes the transport, as for every protocol error before CONNACK. MQTT 5 section 4.13.1 recommends a DISCONNECT with the reason code and does not require one. A DISCONNECT before CONNACK ends the attempt with `ERR_MQTT_BROKER_DISCONNECT` and the broker's reason code. AUTH is a protocol error in every phase.

### Resumed sessions

A broker session that resumes still has its subscriptions, so the broker delivers at their granted QoS as soon as it sent CONNACK. The [session state](reconnect.md#resuming-the-session) records the highest QoS at which the broker can deliver to the session. That is the highest QoS that a SUBACK granted or that a SUBSCRIBE without a SUBACK requested. A connection with `cleanStart: false` whose handlers are below that QoS rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. A CONNACK with Session Present false resets the record. A connection with Clean Start true skips the check, because the broker then discards the subscriptions. An unsubscribe does not lower the record.

A client that continues the session of an earlier process with [`adoptBrokerSession`](reconnect.md#a-session-that-the-state-does-not-hold) needs `onUnhandledMessage`, or both `onQosOneMessage` and `onQosTwoMessage`, because no packet tells it which subscriptions that session holds. `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens without them. The record of an adopted session starts at QoS 2, so a later connection with the same state needs them too.

The client asks for the handlers before it connects because a message that it refuses or drops does not come again.

Two kinds of subscription stay unknown to the state. One is made by another program under the same Client Identifier while the state holds the session. The other is assigned by the broker itself. When the client has [no handler](#a-message-without-a-handler) for a message of such a subscription, it refuses the message at QoS 1 and drops it at QoS 2. Give each program its own Client Identifier, and set `onUnhandledMessage` when the broker assigns subscriptions.

## Verification

Fixed wire vectors cover CONNECT Receive Maximum, QoS 1 SUBSCRIBE and DISCONNECT 0x93. Scripted peers cover separate ID directions, opening delivery, held handlers and writes, overflow, failures and the graceful-close fence. `test/receive-maximum.test.ts` covers the option, the order of handlers and acknowledgments, the limit and the waiting publications at a close, for QoS 1, QoS 2 and both together. Packed Mosquitto fixtures verify that ping still succeeds with the first handler held, then confirm the second QoS 1 delivery after release. The DOM-only type fixture checks that the browser callback and subscription types compile without Node declarations. `test/unhandled-message.test.ts` covers `onUnhandledMessage` and refused messages. `test/inbound-acknowledgement.test.ts` covers a message without a handler for each handler set, over a scripted transport and over the TCP, Node WebSocket and browser clients. It also covers each packet before CONNACK and the granted QoS in the session state.

# Error codes

Every error that the client creates is an `MqttError`. [Errors from outside the client](#errors-from-outside-the-client), such as those of a socket or of your handler, pass through unchanged. Compare `error.code` instead of the message text, which can change. `mqtt`, `mqtt/browser` and `mqtt/portable` export the same class, `isMqttError` and the `MqttErrorCode` type.

```ts
import { createTcpClient, isMqttError } from 'mqtt';

const session = await createTcpClient({ host: 'localhost', clientId: 'sensor-7' }).connect();
try {
  await session.publish('sensor/reading', '24.1');
} catch (error) {
  if (isMqttError(error, 'ERR_MQTT_CAPACITY') && !error.fatal) await retryLater();
  else throw error;
}
```

A retry helps when other publications filled the limit. A single publication that is larger than the limit never fits. Raise the limit for it, or make the publication smaller.

`error.fatal` says whether the session ended. When it is `true`, later calls reject with the same error, except that each call after `disconnect()` gets a new `ERR_MQTT_CLOSING` error. Create a new client factory to connect again. If an `onMessage`, `onQosOneMessage` or `onQosTwoMessage` handler rethrows a non-fatal rejection, the session ends with a fatal copy. The copy keeps the code and sets `cause` to the original. An abort passes the signal's reason through unchanged, so an `MqttError` reason keeps the `fatal` value its creator gave it.

After a [reconnecting client](reconnect.md) stops, its `session()` rejects with `ERR_MQTT_CLOSING` after a disconnect. Otherwise it rejects with the error of the `stopped` event. That error is the session error that stopped the client, the abort reason, or one of the `ERR_MQTT_ABORTED` and `ERR_MQTT_TRANSPORT` errors in the table.

A later release can add a code. Check for the codes you handle, as `isMqttError(error, 'ERR_MQTT_CAPACITY')` does, and treat any other code as unhandled. A `switch` on `error.code` needs a `default` branch.

MQTT reason codes are in `error.reasonCode`, not `error.code`. `ProtocolInputError` extends `MqttError`. Before, its numeric `code` held the reason code. Read `reasonCode` instead. `PacketDecoder` from `mqtt/codec` reports `ProtocolInputError` too. `mqtt/codec` does not export the class, so import it from `mqtt/portable` to narrow the error. When the broker sent them, the error also carries `reasonString` and `userProperties`. That holds for a broker DISCONNECT and for a refused CONNACK, SUBACK, UNSUBACK, PUBACK or PUBREC.

A broker DISCONNECT and a refused CONNACK can name one or more other servers. The error has that text unchanged in `serverReference`, with a space between two references, usually with reason 0x9C (Use another server) or 0x9D (Server moved). The client never connects to it, and a [reconnecting client](reconnect.md) stops for both reasons. The value is broker input. Compare it with the servers you trust before you connect to it, because your credentials go to the server you choose.

```ts
import { isMqttError } from 'mqtt';

if (isMqttError(error) && error.serverReference !== undefined && trustedServers.has(error.serverReference)) {
  // Create a new client for that server.
}
```

When the decoder rejects broker input with a `ProtocolInputError`, the session stops reading. After CONNACK and before a local disconnect, it attempts one DISCONNECT with the error's reason code and then closes the transport. A [reconnecting client](reconnect.md) stops with reason `fatal` for these errors.

| Code | Cause | `fatal` | `reasonCode` |
| --- | --- | --- | --- |
| `ERR_MQTT_INVALID_ARGUMENT` | Invalid topic or filter, also a `$share/` filter without a group or without a filter after it, unsupported QoS, a publish QoS above the broker's Maximum QoS, a QoS 1 subscription without `onQosOneMessage`, a QoS 2 subscription without both `onQosTwoMessage` and `onQosOneMessage`, a client with `onQosTwoMessage` and no `onQosOneMessage`, an `onQosOneMessage` or `onQosTwoMessage` that is neither a function nor undefined, a `$share/` filter the transport cannot send, a wildcard or `$share/` filter that CONNACK says the broker does not support, an invalid `noLocal`, `retainAsPublished` or `retainHandling`, `noLocal` with a `$share/` filter, an invalid publish payload, PUBLISH property, publish signal or `wait` flag, `retain` when the broker does not allow it, an invalid Will, a `clientId` or `username` that is not a string of at most 65,535 UTF-8 bytes without U+0000, a password over 65,535 bytes or of another type, a `keepAlive` that is not an integer from 0 to 65,535, a `cleanStart` that is not a boolean, a `sessionExpiryInterval` that is not an integer from 0 to 4,294,967,295, a `sessionState` that `createSessionState()` did not make or that another connection uses, a `sessionState` with an empty `clientId`, a `sessionState` that holds the session of another `clientId`, an `adoptBrokerSession` that is not a boolean, a `signal` that is not an AbortSignal, `cleanStart: false` without a `sessionState`, `cleanStart: false` with a `sessionState` that holds no session and no `sessionExpiryInterval` above 0 unless `adoptBrokerSession` is set, `cleanStart: false` with a `sessionState` whose session can hold a subscription at a QoS that the client has no handler for, `adoptBrokerSession` without `onQosOneMessage` and `onQosTwoMessage` when the connection would adopt a session, an invalid `disconnect()` option, a `timeoutMs`, `maxPacketBytes` or limit out of its range, an invalid value in the reconnect options, or an invalid `checkAfterMs` of `watchPageLifecycle` | `false` | None |
| `ERR_MQTT_CAPACITY` | The publication, waiting or subscription limit is full, a publication does not fit the [native write budget](native-write-reserve.md), a PUBLISH, SUBSCRIBE or UNSUBSCRIBE is larger than the broker's Maximum Packet Size from CONNACK, all 65,535 packet identifiers are in use, or another ping awaits PINGRESP | `false` | None |
| `ERR_MQTT_RECEIVE_LIMIT` | The broker sent a packet over `maxPacketBytes`. When CONNECT announced the limit, which it does for a limit that you set, the client first attempts a DISCONNECT with this reason. It attempts none before it accepted CONNACK or once it is disconnecting. | `true` | 0x95, also when no DISCONNECT was sent |
| `ERR_MQTT_RECEIVE_LIMIT` | A WebSocket message was larger than `maxWebSocketMessageBytes`. On Node, `cause` holds the error of `ws`. | `true` | None |
| `ERR_MQTT_REFUSED` | The broker refused CONNACK | `true` | The CONNACK reason code |
| `ERR_MQTT_REFUSED` | The broker refused SUBACK, UNSUBACK or PUBACK, or answered a QoS 2 PUBLISH with a PUBREC of 0x80 or above | `false` | The acknowledgment's reason code |
| `ERR_MQTT_TIMEOUT` | An operation passed `timeoutMs`, or a Keep Alive deadline passed while the CONNECT write, CONNACK or another acknowledgment was pending | `true` | None |
| `ERR_MQTT_TIMEOUT` | The TCP or TLS connection, or the native WebSocket handshake, did not open within `timeoutMs` | `true` | None |
| `ERR_MQTT_TIMEOUT` | The disconnect drain passed `drainTimeoutMs` before a publication's outcome was available. This includes a broker refusal that still needs to be made durable. The publication outcome is unknown and DISCONNECT proceeds. | `true` | None |
| `ERR_MQTT_BROKER_DISCONNECT` | The broker sent DISCONNECT | `true` | The DISCONNECT reason code, 0 when omitted |
| `ERR_MQTT_PROTOCOL` | The client cannot parse the packet. Examples include invalid fixed-header flags, a malformed Remaining Length, a field cut short inside a complete packet, invalid UTF-8 and a property on the wrong packet. | `true` | 0x81 |
| `ERR_MQTT_PROTOCOL` | The packet contains a disallowed value, such as a zero Packet Identifier, a repeated singleton property, a CONNACK Receive Maximum of 0 or a Maximum QoS of 2. | `true` | 0x82 |
| `ERR_MQTT_PROTOCOL` | A Topic Alias is zero, unbound or above the negotiated limit. | `true` | 0x94 |
| `ERR_MQTT_PROTOCOL` | A packet other than CONNACK arrived before CONNACK: a PUBLISH of any QoS, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK or PINGRESP, whatever handlers the client has (MQTT-3.2.0-1). The error is a `ProtocolInputError`. The client sends no DISCONNECT and closes the transport, as for every protocol error before CONNACK. A DISCONNECT before CONNACK ends the attempt with `ERR_MQTT_BROKER_DISCONNECT` instead. | `true` | 0x82 |
| `ERR_MQTT_PROTOCOL` | A QoS 1 PUBLISH arrived on a client without `onQosOneMessage`, or a QoS 2 PUBLISH on a client without `onQosTwoMessage`. The client never acknowledges a PUBLISH that no handler received, and [MQTT 5 section 3.3.4](qos1-receive.md#a-publish-the-client-cannot-acknowledge) prescribes the DISCONNECT for a QoS that the client does not support. The error is a `ProtocolInputError`, and the client sends DISCONNECT with reason 0x9B, QoS not supported. | `true` | 0x9B |
| `ERR_MQTT_PROTOCOL` | The broker's CONNACK set Maximum Packet Size from 1 to 3, which leaves no room for the client's 4-byte PUBACK. The error is an `MqttError`, not a `ProtocolInputError`. The client sends no DISCONNECT and closes the transport. | `true` | None |
| `ERR_MQTT_PROTOCOL` | The broker sent more inbound QoS 1 and QoS 2 messages than the client's Receive Maximum allows. The error is an `MqttError`, not a `ProtocolInputError`. The client sends DISCONNECT with reason 0x93 and closes the transport. | `true` | 0x93 |
| `ERR_MQTT_PROTOCOL` | The broker sent the PUBREL of an inbound QoS 2 message while its handler was still running, so before the client's PUBREC. That holds for a handler of this connection and for one that an earlier connection of the session started. The error is a `ProtocolInputError`, and the client sends DISCONNECT with reason 0x82. | `true` | 0x82 |
| `ERR_MQTT_CLOSING` | The call came after `disconnect()` | `true` | None |
| `ERR_MQTT_TRANSPORT` | The socket or WebSocket closed, a WebSocket handshake or subprotocol check failed, a text WebSocket message arrived, or no native WebSocket exists. The connection ended partway through a packet, or a control packet did not fit the [native write budget](native-write-reserve.md). A custom transport delivered bytes or its end while the client was still handling earlier bytes. Also used when a custom transport's `open`, or a write of CONNECT, PINGREQ, DISCONNECT, SUBSCRIBE, UNSUBSCRIBE, PUBREL or a QoS 1 or QoS 2 PUBLISH, rejects with a value that is not an Error. A reconnecting client uses it when its `create` function throws a value that is not an Error. `cause` then holds that value. | `true` | None |
| `ERR_MQTT_SESSION_CONFLICT` | The broker resumed the session, and a stored QoS 1 or QoS 2 PUBLISH is larger than its new Maximum Packet Size, is retained while CONNACK sets Retain Available 0, or has a QoS above the broker's new Maximum QoS. The client sends no PUBLISH, writes DISCONNECT with reason 0 and keeps the stored publications. A [reconnecting client](reconnect.md#resuming-the-session) retries. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_SESSION_CONFLICT` | The native write budget refused a stored publication that a resumed session sent again. `cause` holds the budget error. The client writes DISCONNECT with reason 0 and keeps the stored publications, and a reconnecting client retries. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_SESSION_MISSING` | The broker answered CONNECT with Session Present true, and the `sessionState` of the connection holds no session. A state holds a session from the first CONNACK that a connection with it accepts, and none again after `resetSession()`. MQTT-3.2.2-4 makes such a client close the connection, and this CONNACK gives the state no session. The client writes DISCONNECT with reason 0. The broker then keeps its session for the Session Expiry Interval in effect, whatever interval the session had before. Set [`adoptBrokerSession`](reconnect.md#a-session-that-the-state-does-not-hold) to continue that session, or connect with `cleanStart: true` to replace it. A reconnecting client stops with reason `fatal`. With `resume`, `cleanStart: false` and no `adoptBrokerSession`, it also stops when the CONNACK of its first CONNECT was lost, so the two options belong together unless that stop is wanted. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_ABORTED` | The connection signal, or the signal of a reconnecting client, aborted with a reason that is not an Error. The error's `name` is `AbortError`, and `cause` holds the reason. A publish signal passes its reason through unchanged at either QoS. | `true` | None |

## Errors from outside the client

These errors are not made by the client. They reach you unchanged, so `isMqttError` is false for most of them.

- An Error that your `onMessage`, `onQosOneMessage` or `onQosTwoMessage` handler throws ends the session with that error. A non-fatal `MqttError` becomes a fatal copy, as described above. A value that is not an Error is wrapped in a plain `Error`, and `cause` holds the value.
- An abort passes on the reason of the signal when that reason is an Error.
- Errors of the Node socket, of TLS and of `ws` keep their own `code`, such as `ECONNREFUSED` or `ERR_TLS_CERT_ALTNAME_INVALID`. The one exception is a WebSocket message over the limit, which has `ERR_MQTT_RECEIVE_LIMIT` and the `ws` error as its cause. Node checks its own options too, and throws a `RangeError` for a port above 65,535.
- Errors of a custom transport pass through unchanged. A QoS 0 publish write and the transport `close` during `disconnect()` reject with the transport's own value, even when it is not an Error.
- A session state that makes its changes durable, which no entry point exports yet, ends the session with the error of its store when a commit rejects. That error passes through unchanged and need not be an `MqttError`. A non-fatal `MqttError` becomes a fatal copy, as a rethrown handler error does. A store that rejects with a value that is not an Error ends the session with a plain `Error` whose `cause` holds the value. The client writes DISCONNECT with reason 0, unless `disconnect()` already made its DISCONNECT due. When the store fails after `disconnect()` wrote its DISCONNECT, `onSessionEnd` has reported `disconnect`, and `disconnect()` rejects with the error of the store. When the last commit outlasts `timeoutMs` there, `disconnect()` rejects with `ERR_MQTT_TIMEOUT`. [Session journal](journal.md#what-waits-for-a-commit) describes the waits.
- After a reconnecting client stops, `session()` rejects with the error that stopped it, which can be any error of this list.

`encodePacket` and `PacketDecoder` of `mqtt/codec` are a separate contract. Except for `ProtocolInputError`, they throw plain errors for a packet that they cannot encode or decode.

## A PUBLISH above the QoS of the handlers

Such a PUBLISH gets no PUBACK or PUBREC, so MQTT-4.5.0-2 is not met by its letter. The client sends DISCONNECT with reason 0x9B instead. MQTT 5 section 3.3.4 prescribes that packet for a message that does not result from a subscription and has a QoS above the Maximum QoS. For a message of a subscription that the client does not know, the specification has no such rule, and the client uses the same answer. The session then ends with `ERR_MQTT_PROTOCOL` also when the broker delivers the PUBLISH correctly, to a subscription that the session state does not know. Such a subscription comes from another program under the same Client Identifier or from the broker itself. For every other subscription `connect()` rejects before the transport opens when a handler is missing. That includes the subscriptions of an earlier process whose session the client continues with `adoptBrokerSession`, and a SUBSCRIBE whose SUBACK never arrived. The broker keeps the message until its session ends or the message expires, because the client did not acknowledge it. [Inbound QoS 1](qos1-receive.md#a-publish-the-client-cannot-acknowledge) describes the case.

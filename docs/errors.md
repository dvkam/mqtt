# Error codes

Every error that the client creates is an `MqttError`. [Errors from outside the client](#errors-from-outside-the-client), such as those of a socket or of your handler, pass through unchanged. Compare `error.code` instead of the message text, which can change. `durable-mqtt`, `durable-mqtt/browser` and `durable-mqtt/portable` export the same class, `isMqttError` and the `MqttErrorCode` type.

```ts
import { createTcpClient, isMqttError } from 'durable-mqtt';

const session = await createTcpClient({ host: 'localhost', clientId: 'error-example' }).connect();
try {
  await session.publish('sensor/reading', '24.1');
} catch (error) {
  if (isMqttError(error, 'ERR_MQTT_CAPACITY') && !error.fatal) await retryLater();
  else throw error;
}
```

A retry helps when other publications filled the limit. A single publication that is larger than the limit never fits. Raise the limit for it, or make the publication smaller.

`error.fatal` says whether the session ended. When it is `true`, later calls reject with the same error, except that each call after `disconnect()` gets a new `ERR_MQTT_CLOSING` error. Create a new client factory to connect again. If a message handler rethrows a non-fatal rejection, the session ends with a fatal copy. The copy keeps the code and sets `cause` to the original. A connection or publish abort passes an Error from the signal through unchanged, so an `MqttError` reason keeps the `fatal` value its creator gave it.

A [reconnecting client](reconnect.md#retries) retries when a message handler ends the session, even for a `RangeError` or `ERR_MQTT_CAPACITY`. The `retrying` event and `onSessionEnd` report the same error. The first failure wins. For example, if the broker sent an invalid packet and the handler rethrows the resulting `ERR_MQTT_PROTOCOL`, the client stops for that protocol error.

After a [reconnecting client](reconnect.md) stops, its `session()` rejects with `ERR_MQTT_CLOSING` after a disconnect. Otherwise it rejects with the error of the `stopped` event. That error is the session error that stopped the client, the abort reason, or one of the `ERR_MQTT_ABORTED` and `ERR_MQTT_TRANSPORT` errors in the table.

Pass the code as the second argument of `isMqttError` to narrow `error.code`. If you omit the argument or its type includes `undefined`, TypeScript keeps the full `MqttErrorCode` union. An `undefined` argument accepts every `MqttError`.

Node by default ends a process that ignores a rejected `publish()`, also for an error with `fatal: false` such as `ERR_MQTT_CAPACITY`. The publishing guide shows how to [handle every rejection](publishing.md#handle-every-rejection).

A later release can add a code. Check for the codes you handle, as `isMqttError(error, 'ERR_MQTT_CAPACITY')` does, and treat any other code as unhandled. A `switch` on `error.code` needs a `default` branch.

MQTT reason codes are in `error.reasonCode`, not `error.code`. `ProtocolInputError` extends `MqttError`. Before, its numeric `code` held the reason code. Read `reasonCode` instead. `PacketDecoder` from `durable-mqtt/codec` reports `ProtocolInputError` too. `durable-mqtt/codec` does not export the class, so import it from `durable-mqtt/portable` to narrow the error. When the broker sent them, the error also carries `reasonString` and `userProperties`. That holds for a broker DISCONNECT and for a refused CONNACK, SUBACK, UNSUBACK, PUBACK or PUBREC.

A refused login includes the numeric reason in the message, for example `MQTT connection refused with reason code 135` for Not authorized (0x87). Use `reasonCode` in your code. The broker's own text stays in `reasonString`. A reconnecting client stops for a refused login unless you [select that reason for retry](reconnect.md#fresh-credentials-for-each-attempt).

A broker DISCONNECT and a refused CONNACK can name one or more other servers. The error has that text unchanged in `serverReference`, with a space between two references, usually with reason 0x9C (Use another server) or 0x9D (Server moved). The client never connects to it, and a [reconnecting client](reconnect.md) stops for both reasons. The value is broker input. Compare it with the servers you trust before you connect to it, because your credentials go to the server you choose.

```ts
import { isMqttError } from 'durable-mqtt';

if (isMqttError(error) && error.serverReference !== undefined && trustedServers.has(error.serverReference)) {
  // Create a new client for that server.
}
```

When the decoder rejects broker input with a `ProtocolInputError`, the session stops reading. From CONNECT until the client writes DISCONNECT, it attempts one DISCONNECT with the error's reason code if the three bytes fit the broker's Maximum Packet Size. Before CONNACK it closes the transport without waiting for that write. After acceptance it waits up to `timeoutMs`. During the drain the error replaces the requested reason and `disconnect()` rejects with that error. A [reconnecting client](reconnect.md) stops with reason `fatal` for these errors.

| Code | Cause | `fatal` | `reasonCode` |
| --- | --- | --- | --- |
| `ERR_MQTT_AUTHENTICATION` | The [authentication provider](authentication.md) failed, supplied invalid data or rejected the final proof. Provider errors can contain credentials and are omitted. With [`scram`](authentication.md#log-in-with-scram) the message says what was wrong with the broker's answer, or `MQTT authentication failed` for any other failure, for example in Web Crypto. | `false` while preparing the first AUTH of a renewal, otherwise `true` | None |
| `ERR_MQTT_SESSION_IN_USE` | Another renewal is in progress on the same connection. | `false` | None |
| `ERR_MQTT_CAPACITY` | Pending verification exceeded its input limit, or AUTH exceeded the broker or transport limit. | `false` for an initial renewal packet larger than the broker limit, otherwise `true` | None |
| `ERR_MQTT_TIMEOUT`, `ERR_MQTT_ABORTED` | The renewal timed out or its signal aborted. | `true` after the first AUTH, otherwise `false` | None |
| `ERR_MQTT_INVALID_ARGUMENT` | An option with [an unknown name](options.md), or options that are not an object in a call that also works without them. `subscribe()`, `subscribeMany()`, `disconnect()`, `reauthenticate()`, `openSessionFile()` and `watchPageLifecycle()` take `null` as no options. `publish()` checks neither. | `false` | None |
| `ERR_MQTT_INVALID_ARGUMENT` | Invalid authentication configuration, `scram` without `crypto.subtle`, renewal without a negotiated method or invalid renewal options | `false` | None |
| `ERR_MQTT_INVALID_ARGUMENT` | Invalid topic or filter, also a `$share/` filter without a group or without a filter after it, unsupported QoS, a publish QoS above the broker's Maximum QoS, a subscription at QoS 1 or QoS 2 [without a handler](qos1-receive.md#a-message-without-a-handler) of its own or in the client options, an `onMessage` that is neither a function nor undefined, a `$share/` filter the transport cannot send, a wildcard or `$share/` filter that CONNACK says the broker does not support, an invalid `noLocal`, `retainAsPublished` or `retainHandling`, `noLocal` with a `$share/` filter, an invalid publish payload, PUBLISH property, publish signal or `wait` flag, `retain` when the broker does not allow it, an invalid Will, a `clientId` or `username` that is not a string of at most 65,535 UTF-8 bytes without U+0000, a password over 65,535 bytes or of another type, a `keepAlive` that is not an integer from 0 to 65,535, a `cleanStart` that is not a boolean, a `sessionExpiryInterval` that is not an integer from 0 to 4,294,967,295, closing a session file while a client uses it, a closed session file, a `sessionState` that the client did not create or that another connection uses, a `sessionState` with an empty `clientId`, a `sessionState` that holds the session of another `clientId`, a `signal` that is not an AbortSignal, `cleanStart: false` without a `sessionState`, `cleanStart: false` with a `sessionState` that holds no session and no `sessionExpiryInterval` above 0, `cleanStart: false` with a `sessionState` whose session can hold a QoS 1 or QoS 2 subscription without a handler of its own, when the client has no `onMessage`, an invalid `disconnect()` option, a `timeoutMs`, `maxPacketBytes` or limit out of its range, an invalid value in the reconnect options, an invalid `checkAfterMs` of `watchPageLifecycle`, or `createRequester` without `crypto.getRandomValues` | `false` | None |
| `ERR_MQTT_CAPACITY` | The publication, waiting or subscription limit is full, a publication does not fit the [native write budget](native-write-reserve.md), a PUBLISH, SUBSCRIBE or UNSUBSCRIBE is larger than the broker's Maximum Packet Size from CONNACK, all 65,535 packet identifiers are in use, or another ping awaits PINGRESP | `false` | None |
| `ERR_MQTT_RECEIVE_LIMIT` | The broker sent a packet over `maxPacketBytes`. When CONNECT announced the limit, which it does for a limit that you set, the client first attempts a DISCONNECT with this reason. It submits the notice without waiting before CONNACK and can still send it during the drain until it writes DISCONNECT. | `true` | 0x95, also when no DISCONNECT was sent |
| `ERR_MQTT_RECEIVE_LIMIT` | More messages than `maxWaitingItems` waited for a [batch handler](qos1-receive.md#batches). | `true` | None |
| `ERR_MQTT_RECEIVE_LIMIT` | A WebSocket message was larger than `maxWebSocketMessageBytes`. On Node, `cause` holds the error of `ws`. | `true` | None |
| `ERR_MQTT_REFUSED` | The broker refused CONNACK | `true` | The CONNACK reason code |
| `ERR_MQTT_REFUSED` | The broker refused SUBACK, UNSUBACK or PUBACK, or answered a QoS 2 PUBLISH with a PUBREC of 0x80 or above | `false` | The acknowledgment's reason code |
| `ERR_MQTT_TIMEOUT` | An operation passed `timeoutMs`, or a Keep Alive deadline passed while the CONNECT write, CONNACK or another acknowledgment was pending | `true` | None |
| `ERR_MQTT_TIMEOUT` | The transport did not open, or CONNACK did not arrive, within `connectTimeoutMs` | `true` | None |
| `ERR_MQTT_TIMEOUT` | A handler for a QoS 1 or QoS 2 message took longer than `handlerTimeoutMs` | `true` | None |
| `ERR_MQTT_TIMEOUT` | The disconnect drain passed `drainTimeoutMs` before a publication's outcome was available. This includes a broker refusal that still needs to be made durable. The publication outcome is unknown and DISCONNECT proceeds. | `true` | None |
| `ERR_MQTT_BROKER_DISCONNECT` | The broker sent DISCONNECT | `true` | The DISCONNECT reason code, 0 when omitted |
| `ERR_MQTT_PROTOCOL` | The client cannot parse the packet. Examples include invalid fixed-header flags, a malformed Remaining Length, a field cut short inside a complete packet, invalid UTF-8 and a property on the wrong packet. | `true` | 0x81 |
| `ERR_MQTT_PROTOCOL` | The packet contains a disallowed value, such as a zero Packet Identifier, a repeated singleton property, a CONNACK Receive Maximum of 0 or a Maximum QoS of 2. An empty Topic Name with an unbound in-range Topic Alias and a Session Expiry Interval in a broker DISCONNECT also cause this error. | `true` | 0x82 |
| `ERR_MQTT_PROTOCOL` | A Topic Alias is zero or above the negotiated limit. | `true` | 0x94 |
| `ERR_MQTT_PROTOCOL` | An unexpected packet arrived before CONNACK: a PUBLISH of any QoS, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK or PINGRESP, whatever handlers the client has (MQTT-3.2.0-1). The error is a `ProtocolInputError`. After CONNECT the client tries to send DISCONNECT 0x82 and closes the transport without waiting for the write. A DISCONNECT before CONNACK ends the attempt with `ERR_MQTT_BROKER_DISCONNECT` instead. | `true` | 0x82 |
| `ERR_MQTT_PROTOCOL` | A PUBLISH exceeds both the Maximum QoS in CONNACK and the [highest granted or pending subscription QoS](qos1-receive.md#a-message-without-a-handler) of the session. The error is a `ProtocolInputError`, and the client sends DISCONNECT with reason 0x9B, QoS not supported, as MQTT 5 section 3.3.4 prescribes. | `true` | 0x9B |
| `ERR_MQTT_PROTOCOL` | The broker's CONNACK set Maximum Packet Size from 1 to 3, which leaves no room for the client's 4-byte PUBACK. A client that can [refuse a message](qos1-receive.md#a-message-without-a-handler) needs 5 bytes for that. It therefore declines 4 too when it has no handler for QoS 1, unless the broker's Maximum QoS is 0. The error is an `MqttError`, not a `ProtocolInputError`. The client sends no DISCONNECT and closes the transport. | `true` | None |
| `ERR_MQTT_PROTOCOL` | The broker sent more inbound QoS 1 and QoS 2 messages than the client's Receive Maximum allows. The error is an `MqttError`, not a `ProtocolInputError`. The client sends DISCONNECT with reason 0x93 and closes the transport. | `true` | 0x93 |
| `ERR_MQTT_PROTOCOL` | The broker sent the PUBREL of an inbound QoS 2 message while its handler was still running, so before the client's PUBREC. That holds for a handler of this connection and for one that an earlier connection of the session started. The error is a `ProtocolInputError`, and the client sends DISCONNECT with reason 0x82. | `true` | 0x82 |
| `ERR_MQTT_CLOSING` | The call came after `disconnect()` | `true` | None |
| `ERR_MQTT_TRANSPORT` | The socket or WebSocket closed, a WebSocket handshake or subprotocol check failed, a text WebSocket message arrived, no native WebSocket exists, or the WebSocket of the platform does not count [its unsent bytes](support.md#react-native). The connection ended partway through a packet, or a control packet did not fit the [native write budget](native-write-reserve.md). A custom transport delivered bytes or its end while the client was still handling earlier bytes. A write started after [a joined writer](byte-transport.md#join-writes) began to close. Also used when a custom transport's `open`, or a write of CONNECT, PINGREQ, DISCONNECT, SUBSCRIBE, UNSUBSCRIBE, PUBREL or a QoS 1 or QoS 2 PUBLISH, rejects with a value that is not an Error. A reconnecting client uses it when its `create` function throws a value that is not an Error. `cause` then holds that value. | `true` | None |
| `ERR_MQTT_NO_RESPONSE` | A [request](request-response.md) got no answer before its deadline, or the broker reported that nobody subscribes to its topic. In the first case the receiver can have handled the request. | `false` | None, or 0x10 from the broker |
| `ERR_MQTT_SESSION_IN_USE` | Another opener holds the [session file](session-file.md). Wait for that owner to close or exit before trying again. | `true` | None |
| `ERR_MQTT_SESSION_STORE` | Opening or committing a [session file](session-file.md) failed. Read the path and cause, close the file, correct the storage problem and reopen. A reconnecting client stops. | `true` | None |
| `ERR_MQTT_SESSION_CONFLICT` | The broker resumed the session, and a stored QoS 1 or QoS 2 PUBLISH is larger than its new Maximum Packet Size, is retained while CONNACK sets Retain Available 0, or has a QoS above the broker's new Maximum QoS. The client sends no PUBLISH, writes DISCONNECT with reason 0 and keeps the stored publications. A [reconnecting client](reconnect.md#resuming-the-session) retries. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_SESSION_CONFLICT` | The native write budget refused a stored publication that a resumed session sent again. `cause` holds the budget error. The client writes DISCONNECT with reason 0 and keeps the stored publications, and a reconnecting client retries. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_SESSION_MISSING` | The broker answered CONNECT with Session Present true, and the `sessionState` of the connection holds no session. A state holds a session from the first CONNACK that a connection with it accepts, and none again after `resetSession()`. MQTT-3.2.2-4 makes such a client close the connection, and this CONNACK gives the state no session. The client writes DISCONNECT with reason 0. The broker then keeps its session for the Session Expiry Interval in effect, whatever interval the session had before. Connect [with the state that holds that session](reconnect.md#a-session-that-the-state-does-not-hold) to continue it, or with `cleanStart: true` to replace it. A reconnecting client stops with reason `fatal`. With `resume` and `cleanStart: false`, it also stops when the CONNACK of its first CONNECT was lost. | `true` | 0, the DISCONNECT the client sent |
| `ERR_MQTT_ABORTED` | The connection signal, or the signal of a reconnecting client, aborted with a reason that is not an Error. The error's `name` is `AbortError`, and `cause` holds the reason. A publish signal passes its reason through unchanged at either QoS. | `true` | None |

## Errors from outside the client

These errors are not made by the client. They reach you unchanged, so `isMqttError` is false for most of them.

- A message handler that throws an Error or rejects with one ends the session with that error. This includes the client option `onMessage` at QoS 0. A non-fatal `MqttError` becomes a fatal copy, as described above. A value that is not an Error is wrapped in a plain `Error`, and `cause` holds the value.
- A connection or publish abort passes on the reason of the signal when that reason is an Error. A renewal abort always gives `ERR_MQTT_ABORTED` and omits the reason.
- Errors of the Node socket, of TLS and of `ws` keep their own `code`, such as `ECONNREFUSED` or `ERR_TLS_CERT_ALTNAME_INVALID`. The one exception is a WebSocket message over the limit, which has `ERR_MQTT_RECEIVE_LIMIT` and the `ws` error as its cause. Node checks its own options too, and throws a `RangeError` for a port above 65,535.
- Errors of a custom transport pass through unchanged. A QoS 0 publish write and the transport `close` during `disconnect()` reject with the transport's own value, even when it is not an Error.
- A [session file](session-file.md) ends the session with the error of its store when a commit rejects. That error passes through unchanged and need not be an `MqttError`. A non-fatal `MqttError` becomes a fatal copy, as a rethrown handler error does. A store that rejects with a value that is not an Error ends the session with a plain `Error` whose `cause` holds the value. The client writes DISCONNECT with reason 0, unless `disconnect()` already made its DISCONNECT due. When the store fails after `disconnect()` wrote its DISCONNECT, `onSessionEnd` has reported `disconnect`, and `disconnect()` rejects with the error of the store. When the last commit outlasts `timeoutMs` there, `disconnect()` rejects with `ERR_MQTT_TIMEOUT`.
- After a reconnecting client stops, `session()` rejects with the error that stopped it, which can be any error of this list.

`encodePacket` and `PacketDecoder` of `durable-mqtt/codec` are a separate contract. Except for `ProtocolInputError`, they throw plain errors for a packet that they cannot encode or decode.

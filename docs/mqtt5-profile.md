# Implemented MQTT 5 profile and requirements ledger

This document defines the MQTT 5 client profile implemented on `main` and maps applicable MQTT 5.0 specification clauses to their implementation, wire outcome, test suite and TLA+ model owners. It describes only implemented behavior. Unimplemented features and planned work are marked as out of profile or partial with their tracking issue.

All wire rules reference the [MQTT Version 5.0 OASIS Standard](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

## Supported profile

### Transports and entry points

| Entry point | Factory | Transport | Payload type | Shared subscriptions (`$share/`) |
| --- | --- | --- | --- | --- |
| `mqtt` | `createTcpClient` | Node TCP and TLS (`net`, `tls`) | `Buffer` | Supported |
| `mqtt/ws` | `createWebSocketClient` | Node WebSocket (`ws` optional peer, `mqtt` subprotocol) | `Buffer` | Supported |
| `mqtt/browser` | `createBrowserClient` | Browser `WebSocket` (`mqtt` subprotocol, `arraybuffer`) | `Uint8Array` | Rejected with `ERR_MQTT_INVALID_ARGUMENT` |
| `mqtt` | `createTransportClient` | Caller-supplied `ByteTransport` | `Buffer` | Controlled by transport capability |
| `mqtt/portable` | `createTransportClient` | Caller-supplied `ByteTransport` | `Uint8Array` | Controlled by transport capability |
| `mqtt/codec` | `encodePacket`, `PacketDecoder` | Framing-free portable codec | `Uint8Array` | Opt-in via `{ sharedSubscriptions: true }` |

Transport details live in the [TCP packet input guide](tcp-packet-input.md), [TCP TLS guide](tcp-tls.md), [WebSocket packet input guide](websocket-packet-input.md), [browser client profile](browser-client.md) and [byte transport core](byte-transport.md).

### Session, delivery and negotiated capabilities

| Area | Implemented behavior | Guide |
| --- | --- | --- |
| Protocol version | MQTT 5.0 only (`MQTT`, level 5). MQTT 3.1.1 is not supported. | [Codec profile](codec.md) |
| Session lifecycle | Clean Start is true by default, and false with a session file. `cleanStart: false` with a `sessionState` and optional `sessionExpiryInterval` (default 0; required to be above 0 when the state holds no session) resumes a broker session, continues unfinished QoS 1 and QoS 2 exchanges in stored order. A PUBLISH sent again has DUP set. | [Reconnecting](reconnect.md) |
| Keep Alive | CONNECT sends `keepAlive` (integer 0 to 65,535 seconds, 60 by default). A Server Keep Alive in CONNACK replaces it, and `0` turns automatic pings off. The client sends PINGREQ before three quarters of the interval passed without a write, and it ends an attempt whose CONNECT takes longer than the interval. `session.connection.keepAlive` is the value in effect and `serverKeepAlive` is what the broker sent. Manual `ping()` and automatic pings share one PINGRESP exchange. | [Deadlines](deadlines.md#keep-alive) |
| Credentials and Will | CONNECT supports `username`, UTF-8 string or `Uint8Array` `password` (up to 65,535 bytes), `sessionExpiryInterval`, `inboundTopicAliasMaximum`, and a QoS 0, 1 or 2 `will` with all MQTT 5 Will properties. | [Will messages](will-message.md) |
| Outbound publishing | QoS 0, 1 and 2 with `retain`, `payloadFormatIndicator`, `messageExpiryInterval`, `contentType`, `responseTopic`, `correlationData` and ordered `userProperties`. Honors broker CONNACK `maximumQos`, `retainAvailable`, `receiveMaximum`, `maximumPacketSize` and `topicAliasMaximum`. | [Publishing](publishing.md), [QoS 1 publishing](qos1-publish.md), [QoS 2](qos2.md), [Outbound Topic Aliases](outbound-topic-aliases.md) |
| Inbound delivery | A handler for each subscription, and `onMessage` in the client options for every message that no subscription handler takes, at QoS 0, 1 and 2. CONNECT sends `receiveMaximum`, 16 by default. Inbound Topic Aliases are opt-in via `inboundTopicAliasMaximum`. | [QoS 1 receive](qos1-receive.md), [QoS 2](qos2.md), [Inbound publication validation](inbound-publication-validation.md) |
| Subscriptions | Single-filter `subscribe(topic, { qos, noLocal, retainAsPublished, retainHandling, onMessage })` and `unsubscribe(topic)` with concurrent packet-ID correlation and bounded admission. The client rejects a wildcard or shared filter that the broker said it does not support. A subscription with a handler sends a Subscription Identifier when the broker supports them. | [Concurrent subscriptions](concurrent-subscriptions.md), [Handlers for one subscription](subscription-handlers.md) |
| Packet framing and limits | Local incoming packet limit `maxPacketBytes` defaults to 1 MiB (configurable from 2 to 268,435,460 bytes). CONNECT sends an explicitly set limit as Maximum Packet Size (`0x27`) and never sends the default. WebSocket clients also enforce `maxWebSocketMessageBytes` (default `2 * maxPacketBytes`). | [TCP packet input](tcp-packet-input.md), [WebSocket packet input](websocket-packet-input.md) |
| Graceful disconnect | `disconnect()` sends compact two-byte DISCONNECT (`0xE0 0x00`) or reason 4 (`0xE0 0x01 0x04`) to request Will publication, draining active QoS 1 and QoS 2 exchanges and the commits that hold back replies up to `drainTimeoutMs`. | [Will messages](will-message.md), [QoS 1 publishing](qos1-publish.md) |
| Session files | On Node, a [session file](session-file.md) keeps the state for the next process. |
| Reconnect and page lifecycle | `createReconnectingClient` retries after retryable failures, restores subscriptions or resumes a `sessionState`, and stops on fatal protocol, refusal or session-missing outcomes. Browser apps can pair it with `watchPageLifecycle`. | [Reconnecting](reconnect.md), [Page lifecycle](page-lifecycle.md) |

### Out-of-profile features

The following MQTT 5 features are not implemented in this preview:

- MQTT 3.1.1 protocol support.
- The client exchange for Enhanced Authentication. The [codec](codec.md#supported-profile) supports AUTH and the authentication properties on CONNECT and CONNACK. The exchange is tracked under [#17](https://github.com/dvkam/mqtt/issues/17).
- Automatic redirect following, tracked under [#16](https://github.com/dvkam/mqtt/issues/16).
- Multi-filter `subscribe()` or `unsubscribe()` calls, and Subscription Identifiers that the application chooses.
- CONNECT Request Problem Information, Request Response Information and User Properties on the high-level client factories (`mqtt/codec` supports CONNECT User Properties directly).

## Response to unsupported options and broker capabilities

Use `isMqttError` to check for a session error with a stable `code` and a `fatal` flag. Errors that come from outside the client, such as those of a socket or of your handler, pass through unchanged. The [error code guide](errors.md) lists the codes and [those errors](errors.md#errors-from-outside-the-client).

| Trigger | Implemented response | Session state after failure |
| --- | --- | --- |
| Invalid topic name, invalid filter, unsupported QoS, invalid publish property or invalid Will | Rejects before sending with `ERR_MQTT_INVALID_ARGUMENT` (`fatal: false`). | Active session stays usable (for `connect()`, attempt never opens). |
| `publish()` with `qos` above broker CONNACK `maximumQos` | Rejects before sending with `ERR_MQTT_INVALID_ARGUMENT` (`fatal: false`). | Active session stays usable. |
| `publish()` with `retain: true` when broker CONNACK sets `retainAvailable: false` | Rejects before sending with `ERR_MQTT_INVALID_ARGUMENT` (`fatal: false`). | Active session stays usable. |
| `publish()`, `subscribe()` or `unsubscribe()` encoded size above broker CONNACK `maximumPacketSize` | Rejects before sending with `ERR_MQTT_CAPACITY` (`fatal: false`). | Active session stays usable. |
| `subscribe()` requesting a QoS [above the handlers](qos1-receive.md#a-message-without-a-handler) | Rejects before sending with `ERR_MQTT_INVALID_ARGUMENT` (`fatal: false`). | Active session stays usable. |
| `subscribe()` or `unsubscribe()` with `$share/` on `createBrowserClient` | Rejects before sending with `ERR_MQTT_INVALID_ARGUMENT` (`fatal: false`). | Active session stays usable. |
| Broker CONNACK sets `wildcardSubscriptionAvailable: false` or `sharedSubscriptionAvailable: false` | Exposed on `session.connection`. `subscribe()` with a filter of that kind rejects with `ERR_MQTT_INVALID_ARGUMENT` before SUBSCRIBE is sent. | Active session stays usable. |
| Broker CONNACK sets `maximumPacketSize` from 1 to 3, or to 4 for a client without `onMessage` unless Maximum QoS is 0 | Rejects `connect()` with `ERR_MQTT_PROTOCOL` (`fatal: true`, no DISCONNECT) because the client's PUBACK cannot fit. One that refuses a message takes 5 bytes. | Transport closed. |
| Broker sends a QoS 1 message that no handler takes | Refuses it with `0x83` in PUBACK and reports a `refused` diagnostic event. `onMessage` in the client options receives such messages instead. | Active session stays usable. |
| Broker sends a QoS 2 message that no handler takes | Accepts it, drops it and reports a `dropped` diagnostic event. `onMessage` in the client options receives such messages instead. | Active session stays usable. |
| Broker sends a PUBLISH above both its Maximum QoS and the highest granted or pending subscription QoS of this session | Rejects with `ProtocolInputError` (`ERR_MQTT_PROTOCOL`, `reasonCode: 0x9B`, `fatal: true`) and sends DISCONNECT `0x9B`. | Session ends and transport closes. |
| Broker sends more inbound QoS 1 and QoS 2 PUBLISH packets than `receiveMaximum` allows | Rejects with `ERR_MQTT_PROTOCOL` (`reasonCode: 0x93`, `fatal: true`) and sends DISCONNECT `0x93`. | Session ends and transport closes. |
| Broker sends a packet exceeding local `maxPacketBytes` | Ends the session with `ERR_MQTT_RECEIVE_LIMIT`, closing the transport. Sends DISCONNECT `0x95` first when CONNECT announced the limit and the client has yet to write DISCONNECT. | Transport closed. |
| Broker sends CONNACK refusal or DISCONNECT with `0x9C` (Use another server) or `0x9D` (Server moved) | Ends the session with `ERR_MQTT_REFUSED` or `ERR_MQTT_BROKER_DISCONNECT` (`fatal: true`, `reasonCode` set). Does not follow redirects automatically; `reconnect.ts` stops instead of retrying. The error carries `serverReference` when the broker sent one. | Session ends and transport closes. |
| Broker sends unsolicited `AUTH`, or CONNACK carries Authentication Method or Authentication Data | Rejects with `ProtocolInputError` (`ERR_MQTT_PROTOCOL`, `reasonCode: 0x82`, `fatal: true`). Attempts DISCONNECT `0x82` even while waiting for CONNACK. | Session ends and transport closes. |

## Pre-CONNACK packet matrix

Before the first CONNACK is accepted, `PortableClient` (`src/portable.ts`) handles incoming packets according to MQTT-3.2.0-1 and MQTT 5 section 4.12. After sending CONNECT, the client can send other packets before CONNACK (section 3.1.4). For a protocol error it submits one DISCONNECT with the reason code and closes immediately. It skips the notice if the broker's Maximum Packet Size leaves fewer than three bytes. A stalled write cannot delay rejection of `connect()`.

| Server packet before CONNACK | Outcome | Error and wire action | Implementation and tests |
| --- | --- | --- | --- |
| Valid `CONNACK` (`reasonCode: 0`, valid flags, properties and identity agreement) | Accepted | Session activates and `connect()` resolves with `ConnectionInfo`. Coalesced QoS 0 PUBLISH packets following it may reach `onMessage` before `connect()` resolves. | [`src/portable.ts`](../src/portable.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) |
| Refused `CONNACK` (`reasonCode >= 0x80`, `sessionPresent: false`, no auth properties) | Terminal | `connect()` rejects with `ERR_MQTT_REFUSED` (`fatal: true`, `reasonCode`, `reasonString`, `userProperties`). Transport closes; no DISCONNECT sent. | [`src/portable.ts`](../src/portable.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) |
| `CONNACK` with `sessionPresent: true` and `cleanStart: true`, or refused `CONNACK` with `sessionPresent: true` | Terminal | The client attempts DISCONNECT `0x82` and closes the transport. | [`src/portable.ts`](../src/portable.ts), [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/session-present.test.ts`](../test/session-present.test.ts), [`test/codec.test.ts`](../test/codec.test.ts) |
| `CONNACK` with `sessionPresent: true`, `cleanStart: false`, and a `sessionState` holding no session | Terminal | `connect()` rejects with `ERR_MQTT_SESSION_MISSING` (`fatal: true`). Client writes DISCONNECT reason `0x00` and closes transport (MQTT-3.2.2-4). | [`src/portable.ts`](../src/portable.ts), [`test/session-resume.test.ts`](../test/session-resume.test.ts) |
| `CONNACK` carrying Authentication Method (`0x15`) or Authentication Data (`0x16`) | Terminal | Rejected synchronously before refusal or acceptance with `ProtocolInputError` (`ERR_MQTT_PROTOCOL`, `reasonCode: 0x82`). The client attempts DISCONNECT `0x82` and closes the transport. | [`src/portable.ts`](../src/portable.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) |
| `DISCONNECT` before `CONNACK` | Terminal | `connect()` rejects with `ERR_MQTT_BROKER_DISCONNECT` (`fatal: true`, broker `reasonCode`, `0` when omitted). No DISCONNECT sent. | [`src/portable.ts`](../src/portable.ts), [`test/inbound-acknowledgement.test.ts`](../test/inbound-acknowledgement.test.ts) |
| `AUTH` before `CONNACK` | Terminal | Rejected in [`src/inboundPackets.ts`](../src/inboundPackets.ts) with `ProtocolInputError('Unexpected MQTT AUTH', 0x82)`. The client attempts DISCONNECT `0x82` and closes the transport. | [`src/inboundPackets.ts`](../src/inboundPackets.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) |
| `PUBLISH` (QoS 0, 1 or 2), `PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP`, `SUBACK`, `UNSUBACK`, `PINGRESP` before `CONNACK` | Terminal | Rejected by `rejectBeforeConnack` with `ProtocolInputError` (`ERR_MQTT_PROTOCOL`, `reasonCode: 0x82`, `fatal: true`), regardless of configured handlers. The client attempts DISCONNECT `0x82` and closes the transport. | [`src/portable.ts`](../src/portable.ts), [`test/inbound-acknowledgement.test.ts`](../test/inbound-acknowledgement.test.ts) |
| Second `CONNACK` on the same connection (before or after `connect()` resolves) | Terminal | Protocol error (`ERR_MQTT_PROTOCOL`, `reasonCode: 0x82`, `fatal: true`) checked before reading flags or properties. The client attempts DISCONNECT `0x82` after CONNECT. | [`src/portable.ts`](../src/portable.ts), [`test/duplicate-connack.test.ts`](../test/duplicate-connack.test.ts) |
| Client-to-server packets (`CONNECT`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PINGREQ`) | Terminal | Rejected at framing and [`src/inboundPackets.ts`](../src/inboundPackets.ts) with `ProtocolInputError` (`reasonCode: 0x82`). The client attempts DISCONNECT `0x82` and closes the transport. | [`src/packetFramer.ts`](../src/packetFramer.ts), [`src/inboundPackets.ts`](../src/inboundPackets.ts), [`test/broker-packet-direction.test.ts`](../test/broker-packet-direction.test.ts) |
| Malformed header, Remaining Length, UTF-8 or property bytes | Terminal | The decoder reports `ProtocolInputError` with reason `0x81` for malformed bytes or `0x82` for a disallowed value. The client attempts DISCONNECT with that code and closes the transport. | [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/codec.test.ts`](../test/codec.test.ts), [`test/property-decode-parity.test.ts`](../test/property-decode-parity.test.ts) |

The [codec](codec.md#supported-profile) handles AUTH packets. The client exchange and credential lifecycle belong to [#17](https://github.com/dvkam/mqtt/issues/17).

## Legacy MQTT 3.1.1 refusal matrix

This client speaks MQTT 5.0 only and never encodes protocol level 4 (`MQTT` 3.1.1) or `MQIsdp` (3.1).

| Legacy wire input | Outcome | Error and wire action | Implementation and tests |
| --- | --- | --- | --- |
| MQTT 3.1.1 `CONNECT` (`protocolVersion: 4`) passed to `PacketDecoder` | Rejected | Throws `Error('Unsupported MQTT version')`. | [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/codec.test.ts`](../test/codec.test.ts) |
| MQTT 3.1.1 `CONNACK` refusal (`0x20 0x02 0x00 0x01`, Unacceptable Protocol Version, or any 3.1.1 code `0x01` through `0x05`) | Terminal | `connackCodes` accepts only `0x00` and the defined MQTT 5 CONNACK refusal codes within `0x80` through `0x9F`, so `decodeBody` reports `Invalid CONNACK` with reason `0x82`. The client attempts DISCONNECT with that code and closes the transport. | [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/codec.test.ts`](../test/codec.test.ts) |
| MQTT 3.1.1 `CONNACK` success (`0x20 0x02 0x00 0x00`, 2-byte body with no MQTT 5 Property Length) | Terminal | `decodeBody` attempts to read the mandatory MQTT 5 Property Length and reports `Truncated MQTT CONNACK property` with reason `0x81`. The client attempts DISCONNECT with that code and closes the transport. | [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/codec.test.ts`](../test/codec.test.ts) |
| Broker closes the TCP socket or WebSocket without sending `CONNACK` after receiving MQTT 5 `CONNECT` | Terminal | Session rejects `connect()` with `ERR_MQTT_TRANSPORT` (`fatal: true`). | [`src/transportCore.ts`](../src/transportCore.ts), [`test/tcp-client.test.ts`](../test/tcp-client.test.ts), [`test/browser-eof.test.ts`](../test/browser-eof.test.ts) |

## Requested versus assigned Client Identifier rules

The [authentication and assigned identity agreement guide](connack-agreement.md#assigned-identity) defines the full identity contract. `PortableClient` captures `clientId` in its constructor before listener registration so caller mutation cannot change agreement checks.

| Requested `clientId` | CONNACK outcome | `assignedClientIdentifier` in CONNACK | Result |
| --- | --- | --- | --- |
| Empty string `""` | Accepted (`0x00`) | Nonempty valid MQTT UTF-8 string (no NUL, no unpaired surrogates, at most 65,535 UTF-8 bytes) | Accepted; exposed as `session.connection.clientId`. |
| Empty string `""` | Accepted (`0x00`) | Omitted, empty, or invalid MQTT UTF-8 | Terminal failure; `connect()` rejects and transport closes. |
| Nonempty name | Accepted (`0x00`) | Omitted | Accepted; `session.connection.clientId` is the requested ID. |
| Nonempty name | Accepted (`0x00`) | Identical to requested name | Accepted (redundant identity consistency policy). |
| Nonempty name | Accepted (`0x00`) | Different string or empty string | Terminal failure; `connect()` rejects and transport closes. |
| Empty or nonempty | Refused (`>= 0x80`) | Omitted or present | Refusal keeps ownership (`ERR_MQTT_REFUSED` with broker `reasonCode`); assignment is not required on refusal. |

Implementation and evidence: [`src/portable.ts`](../src/portable.ts), [`docs/connack-agreement.md`](connack-agreement.md), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) and [`verification/ConnackAgreement.tla`](../verification/ConnackAgreement.tla).

## MQTT 5 requirements evidence ledger

Of the 133 numbered statements for clients in Appendix B, **124 are implemented and 9 are out of profile**.

The delivery and ordering guarantees assume a broker that follows MQTT-4.4.0-1 and MQTT-3.3.1-1. A broker that repeats a PUBLISH on the same connection can get a combined or early reply, and a resend without DUP on a resumed session can cause another delivery.

The count includes rules that apply to both peers. A conditional rule is out of profile when the client cannot start the exchange or send the packet that triggers it. In those rows the tests check that boundary. The standard calls the transport rule `MQTT-4.2-1` in section 4.2 and `MQTT-4.2.0-1` in Appendix B. It counts once.

### Encoding and packet headers

[`wireCodec.ts`](../src/wireCodec.ts), [`packetFramer.ts`](../src/packetFramer.ts), [`NodeCanonicalLength.tla`](../verification/NodeCanonicalLength.tla), [`SubscriptionOwnership.tla`](../verification/SubscriptionOwnership.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-1.5.4-1` | Implemented | Strings must contain well-formed UTF-8. The decoder rejects overlong sequences, truncation and surrogate encodings. | [publish-property-strings](../test/publish-property-strings.test.ts), [connack-property-strings](../test/connack-property-strings.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-1.5.4-2` | Implemented | Strings must exclude U+0000. The client rejects it in topics, filters, identifiers and properties. | [topic-filter](../test/topic-filter.test.ts), [publish-property-strings](../test/publish-property-strings.test.ts), [connack-property-strings](../test/connack-property-strings.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-1.5.4-3` | Implemented | The decoder must preserve U+FEFF even at the start of a string. | [codec](../test/codec.test.ts), [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-1.5.5-1` | Implemented | Variable Byte Integers must use the shortest encoding. The framer checks Remaining Length and the codec checks property lengths and values. | [packet-framer](../test/packet-framer.test.ts), [publish-property-strings](../test/publish-property-strings.test.ts), [outbound-topic-aliases](../test/outbound-topic-aliases.test.ts) |
| `MQTT-1.5.7-1` | Implemented | Both strings of a User Property must meet the UTF-8 rules. The decoder checks the name and value separately. | [publish-property-strings](../test/publish-property-strings.test.ts), [disconnect-property-strings](../test/disconnect-property-strings.test.ts) |
| `MQTT-2.1.3-1` | Implemented | The fixed header must carry the reserved flags for its packet type. The framer rejects wrong flags on the first byte. | [malformed-packet](../test/malformed-packet.test.ts), [packet-framer](../test/packet-framer.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-2.2.1-2` | Implemented | A QoS 0 PUBLISH must omit the Packet Identifier. The property length follows the topic. | [codec](../test/codec.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-2.2.1-3` | Implemented | Each new SUBSCRIBE, UNSUBSCRIBE or QoS 1 or 2 PUBLISH needs an unused nonzero Packet Identifier. They share one pool. | [concurrent-subscriptions](../test/concurrent-subscriptions.test.ts), [unsubscribe](../test/unsubscribe.test.ts), [qos2-publish](../test/qos2-publish.test.ts) |
| `MQTT-2.2.1-5` | Implemented | PUBACK, PUBREC, PUBREL and PUBCOMP must repeat the original Packet Identifier. The client keeps the identifier even if a handler changes its copy. | [qos1-inbound](../test/qos1-inbound.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts), [qos2-publish](../test/qos2-publish.test.ts) |
| `MQTT-2.2.2-1` | Implemented | An empty property section needs a zero length. The codec omits the section only where the packet format permits a short form. | [codec](../test/codec.test.ts), [qos1-codec](../test/qos1-codec.test.ts), [qos2-codec](../test/qos2-codec.test.ts), [unsubscribe](../test/unsubscribe.test.ts) |

### CONNECT

[`wireCodec.ts`](../src/wireCodec.ts), [`transportCore.ts`](../src/transportCore.ts), [`SessionHeld.tla`](../verification/SessionHeld.tla), [`PingFence.tla`](../verification/PingFence.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.1.0-1` | Implemented | CONNECT must be the first packet on a new connection. The broker reads it before any session traffic. | [session-resume](../test/session-resume.test.ts), [packed/server-keep-alive.mjs](../test/packed/server-keep-alive.mjs) |
| `MQTT-3.1.2-1` | Implemented | CONNECT must name the protocol MQTT. The client sends level 5. | [codec](../test/codec.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.2-4` | Implemented | Clean Start must replace the old session. An unanswered Clean Start for a held session prevents a resume until a clean start succeeds. | [session-resume](../test/session-resume.test.ts), [session-store](../test/session-store.test.ts) |
| `MQTT-3.1.2-9` | Implemented | With the Will Flag set, CONNECT must include Will Properties, Will Topic and Will Payload in that order. | [codec](../test/codec.test.ts) |
| `MQTT-3.1.2-11` | Implemented | Without a Will the Will QoS bits must be zero. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-3.1.2-12` | Implemented | With a Will the client can request QoS 0, 1 or 2. It rejects 3. | [codec](../test/codec.test.ts) |
| `MQTT-3.1.2-13` | Implemented | Without a Will the Will Retain bit must be zero. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-3.1.2-16` | Implemented | CONNECT must omit the User Name when its flag is clear, even with a Password. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.2-17` | Implemented | CONNECT must include the User Name when its flag is set, even for an empty name. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.2-18` | Implemented | CONNECT must omit the Password when its flag is clear, even with a User Name. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.2-19` | Implemented | CONNECT must include the Password when its flag is set, even for zero bytes. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.2-20` | Implemented | With a nonzero Keep Alive an idle client must send PINGREQ within the interval. Zero disables the timer. | [server-keep-alive](../test/server-keep-alive.test.ts), [packed/server-keep-alive.mjs](../test/packed/server-keep-alive.mjs) |
| `MQTT-3.1.2-21` | Implemented | The client must use Server Keep Alive in place of its own interval, including zero. | [server-keep-alive](../test/server-keep-alive.test.ts), [packed/server-keep-alive.mjs](../test/packed/server-keep-alive.mjs) |
| `MQTT-3.1.2-23` | Implemented | Both peers must retain session state after close when the effective Session Expiry Interval is positive. The client keeps the supplied state or creates one in memory for the accepted Client Identifier, even when only CONNACK sets the interval. | [session-resume](../test/session-resume.test.ts), [qos2-resume](../test/qos2-resume.test.ts), [packed session resume](../test/packed/session-resume.mjs) |
| `MQTT-3.1.2-30` | Out of profile | With an Authentication Method the client must send only AUTH or DISCONNECT until CONNACK. This client rejects the method before it opens a transport. | [authentication](../test/authentication.test.ts) |
| `MQTT-3.1.3-1` | Implemented | CONNECT must order its payload fields by the flags. The Client Identifier precedes any Will, User Name and Password. | [codec](../test/codec.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.1.3-2` | Implemented | The Client Identifier must identify the stored session. A held state rejects a different identifier before opening a transport. | [session-resume](../test/session-resume.test.ts), [session-store](../test/session-store.test.ts) |
| `MQTT-3.1.3-3` | Implemented | The Client Identifier must come first in the payload. Even an empty identifier has a length field. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [connack-agreement](../test/connack-agreement.test.ts) |
| `MQTT-3.1.3-4` | Implemented | The Client Identifier must be an MQTT UTF-8 string. | [codec](../test/codec.test.ts), [connack-agreement](../test/connack-agreement.test.ts) |
| `MQTT-3.1.3-11` | Implemented | The Will Topic must be an MQTT UTF-8 string. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-3.1.3-12` | Implemented | A User Name must follow the Client Identifier and any Will fields and must be an MQTT UTF-8 string. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [codec](../test/codec.test.ts) |

### CONNACK

[`portable.ts`](../src/portable.ts), [`sessionState.ts`](../src/sessionState.ts), [`SessionPresentAgreement.tla`](../verification/SessionPresentAgreement.tla), [`ConnackAgreement.tla`](../verification/ConnackAgreement.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.2.2-4` | Implemented | When Clean Start is 0 and the client has no local session state, it sends DISCONNECT 0 on Session Present 1 and closes. | [session-resume](../test/session-resume.test.ts), [session-present](../test/session-present.test.ts) |
| `MQTT-3.2.2-5` | Implemented | On Session Present 0 a client that continues must discard the previous session state. The client clears stored publications and inbound QoS 2 identifiers. | [session-resume](../test/session-resume.test.ts), [qos2-resume](../test/qos2-resume.test.ts), [session-store](../test/session-store.test.ts) ([inbound delivery](../test/session-store-conformance.ts)) |
| `MQTT-3.2.2-11` | Implemented | The client must keep PUBLISH at or below Maximum QoS. It also checks stored publications before a resume. | [qos1-publish](../test/qos1-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts), [session-resume](../test/session-resume.test.ts) |
| `MQTT-3.2.2-14` | Implemented | With Retain Available 0 the client must send no retained PUBLISH, including on a resume. | [publish-options](../test/publish-options.test.ts), [session-resume](../test/session-resume.test.ts) |
| `MQTT-3.2.2-15` | Implemented | Outgoing packets must fit Maximum Packet Size. A limit below four bytes prevents a connection, as does a limit of four bytes for a client that can refuse a message. The limit covers replies to packets that share a read with CONNACK. The client checks new and stored packets and shortens replies where possible. | [maximum-packet-size](../test/maximum-packet-size.test.ts), [session-resume](../test/session-resume.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-3.2.2-17` | Implemented | An outgoing Topic Alias must stay within the maximum in CONNACK. The client uses the smaller of the two limits. | [outbound-topic-aliases](../test/outbound-topic-aliases.test.ts) |
| `MQTT-3.2.2-18` | Implemented | Without Topic Alias Maximum in CONNACK the client must send no Topic Alias. | [outbound-topic-aliases](../test/outbound-topic-aliases.test.ts) |
| `MQTT-3.2.2-21` | Implemented | Server Keep Alive in CONNACK must replace the interval in CONNECT. Otherwise both peers use the interval in CONNECT (`MQTT-3.2.2-22`). | [server-keep-alive](../test/server-keep-alive.test.ts), [packed/server-keep-alive.mjs](../test/packed/server-keep-alive.mjs) |

### PUBLISH

[`portable.ts`](../src/portable.ts), [`wireCodec.ts`](../src/wireCodec.ts), [`InboundTopicAliases.tla`](../verification/InboundTopicAliases.tla), [`OutboundTopicAliases.tla`](../verification/OutboundTopicAliases.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.3.1-1` | Implemented | A retransmitted PUBLISH must set DUP. On a resume the client sets it at both QoS levels. | [session-resume](../test/session-resume.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-3.3.1-2` | Implemented | A QoS 0 PUBLISH must clear DUP. The client also rejects a received QoS 0 packet with DUP set. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [browser-core-changes](../test/browser-core-changes.test.ts) |
| `MQTT-3.3.1-4` | Implemented | A PUBLISH must never set both QoS bits. The decoder rejects the first byte as malformed. | [qos1-codec](../test/qos1-codec.test.ts), [malformed-packet](../test/malformed-packet.test.ts) |
| `MQTT-3.3.2-1` | Implemented | The Topic Name must be the first UTF-8 field of the variable header. An empty name needs a bound alias. | [codec](../test/codec.test.ts), [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-3.3.2-2` | Implemented | A PUBLISH Topic Name must have no wildcard. The client checks both directions. | [portable](../test/portable.test.ts), [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-3.3.2-7` | Implemented | The receiver must forget Topic Alias bindings between connections, even on a session resume. | [inbound-publish-topic](../test/inbound-publish-topic.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.3.2-8` | Implemented | A sender must never use Topic Alias 0. Bindings start at 1. | [outbound-topic-aliases](../test/outbound-topic-aliases.test.ts) |
| `MQTT-3.3.2-9` | Implemented | The client must keep each Topic Alias within the maximum in CONNACK. | [outbound-topic-aliases](../test/outbound-topic-aliases.test.ts) |
| `MQTT-3.3.2-10` | Implemented | The client must accept every alias from 1 through its advertised maximum. A new binding may replace an old one. | [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-3.3.2-13` | Implemented | A Response Topic must be an MQTT UTF-8 string. | [publish-property-strings](../test/publish-property-strings.test.ts), [publish-options](../test/publish-options.test.ts) |
| `MQTT-3.3.2-14` | Implemented | A Response Topic must contain no wildcard. | [portable-properties](../test/portable-properties.test.ts), [publish-options](../test/publish-options.test.ts) |
| `MQTT-3.3.2-19` | Implemented | Content Type must be an MQTT UTF-8 string. | [publish-property-strings](../test/publish-property-strings.test.ts), [publish-options](../test/publish-options.test.ts) |
| `MQTT-3.3.4-1` | Implemented | The receiver must answer according to QoS. The client sends PUBACK for QoS 1 and PUBREC for QoS 2. A handler that fulfills during the drain still gets its reply until DISCONNECT. Queued and new deliveries stay unfinished as described under MQTT-4.5.0-2. | [qos1-inbound](../test/qos1-inbound.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts), [unhandled-message](../test/unhandled-message.test.ts), [session-durable-order](../test/session-durable-order.test.ts) |
| `MQTT-3.3.4-6` | Implemented | A client PUBLISH must omit Subscription Identifiers. Even extra fields passed by a JavaScript caller stay off the wire. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.3.4-7` | Implemented | The client must count both QoS levels against Receive Maximum until PUBACK, PUBCOMP or a negative PUBREC. | [qos2-publish](../test/qos2-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.3.4-8` | Implemented | An exhausted PUBLISH quota must not delay other packets. The client can still ping, subscribe and acknowledge messages. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |

### Publication acknowledgments

[`portable.ts`](../src/portable.ts), [`wireCodec.ts`](../src/wireCodec.ts), [`inboundQosTwo.ts`](../src/inboundQosTwo.ts)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.4.2-1` | Implemented | PUBACK must use a permitted reason code. The receiver sends the short success form, or `0x83` for a message that no handler takes. | [qos1-inbound](../test/qos1-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.4.2-2` | Implemented | A Reason String must not make PUBACK exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.4.2-3` | Implemented | A User Property must not make PUBACK exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.5.2-1` | Implemented | PUBREC must use a permitted reason code. The receiver sends the short success form. | [qos2-inbound](../test/qos2-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.5.2-2` | Implemented | A Reason String must not make PUBREC exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.5.2-3` | Implemented | A User Property must not make PUBREC exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.6.1-1` | Implemented | PUBREL must set the low four header bits to 0010. | [qos2-codec](../test/qos2-codec.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-3.6.2-1` | Implemented | PUBREL must use a permitted reason code. The client uses success or Packet Identifier not found. | [qos2-publish](../test/qos2-publish.test.ts), [qos2-codec](../test/qos2-codec.test.ts) |
| `MQTT-3.6.2-2` | Implemented | A Reason String must not make PUBREL exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-3.6.2-3` | Implemented | A User Property must not make PUBREL exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-3.7.2-1` | Implemented | PUBCOMP must use a permitted reason code. The client uses success or Packet Identifier not found. | [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-3.7.2-2` | Implemented | A Reason String must not make PUBCOMP exceed the packet limit. The client omits it. | [qos2-inbound](../test/qos2-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.7.2-3` | Implemented | A User Property must not make PUBCOMP exceed the packet limit. The client omits it. | [qos2-inbound](../test/qos2-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |

### Subscriptions

[`wireCodec.ts`](../src/wireCodec.ts), [`SubscriptionOwnership.tla`](../verification/SubscriptionOwnership.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.8.1-1` | Implemented | SUBSCRIBE must set the low four header bits to 0010. | [codec](../test/codec.test.ts), [subscribe-options](../test/subscribe-options.test.ts) |
| `MQTT-3.8.3-1` | Implemented | Each SUBSCRIBE filter must be an MQTT UTF-8 string. | [topic-filter](../test/topic-filter.test.ts), [subscription-adapters](../test/subscription-adapters.test.ts) |
| `MQTT-3.8.3-2` | Implemented | SUBSCRIBE must carry at least one filter with its options. The client sends one pair per call. | [codec](../test/codec.test.ts), [subscribe-options](../test/subscribe-options.test.ts) |
| `MQTT-3.8.3-4` | Implemented | A shared subscription must keep No Local clear. The client rejects the invalid combination before it writes. | [subscribe-options](../test/subscribe-options.test.ts) |
| `MQTT-3.10.1-1` | Implemented | UNSUBSCRIBE must set the low four header bits to 0010. | [unsubscribe](../test/unsubscribe.test.ts) |
| `MQTT-3.10.3-1` | Implemented | Each UNSUBSCRIBE filter must be an MQTT UTF-8 string. | [unsubscribe](../test/unsubscribe.test.ts), [topic-filter](../test/topic-filter.test.ts) |
| `MQTT-3.10.3-2` | Implemented | UNSUBSCRIBE must carry at least one filter. The client sends one per call. | [unsubscribe](../test/unsubscribe.test.ts) |

### DISCONNECT and AUTH

[`packetFramer.ts`](../src/packetFramer.ts), [`protocolInputError.ts`](../src/protocolInputError.ts), [`ParserAckNotice.tla`](../verification/ParserAckNotice.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-3.14.1-1` | Implemented | The receiver must check the reserved DISCONNECT bits. An active session answers an invalid header with DISCONNECT 0x81. | [malformed-packet](../test/malformed-packet.test.ts), [broker-packet-direction](../test/broker-packet-direction.test.ts) |
| `MQTT-3.14.2-1` | Implemented | DISCONNECT must use a defined reason code. The client sends a normal disconnect, a request to publish the Will or a protocol notice. | [qos1-publish](../test/qos1-publish.test.ts), [malformed-packet](../test/malformed-packet.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-3.14.2-3` | Implemented | A Reason String must not make DISCONNECT exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [malformed-packet](../test/malformed-packet.test.ts) |
| `MQTT-3.14.2-4` | Implemented | A User Property must not make DISCONNECT exceed the packet limit. The client omits it. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [malformed-packet](../test/malformed-packet.test.ts) |
| `MQTT-3.14.4-1` | Implemented | No packet may follow a local DISCONNECT on the same connection. The client stops further writes. | [malformed-packet](../test/malformed-packet.test.ts), [concurrent-subscriptions](../test/concurrent-subscriptions.test.ts) |
| `MQTT-3.14.4-2` | Implemented | The sender must close the connection after DISCONNECT. The client closes even if the peer ignores the handshake. | [malformed-packet](../test/malformed-packet.test.ts), [websocket-core-changes](../test/websocket-core-changes.test.ts) |
| `MQTT-3.15.1-1` | Implemented | AUTH must have zero reserved bits. The client must close on a malformed header even though it never authenticates this way. | [malformed-packet](../test/malformed-packet.test.ts) |
| `MQTT-3.15.2-1` | Out of profile | The standalone codec enforces the three defined reason codes. The client sends no AUTH. | [AUTH codec](../test/auth-codec.test.ts) |
| `MQTT-3.15.2-2` | Out of profile | A Reason String must not make AUTH exceed the packet limit. This client sends no AUTH. | [authentication](../test/authentication.test.ts) |
| `MQTT-3.15.2-3` | Out of profile | A User Property must not make AUTH exceed the packet limit. This client sends no AUTH. | [authentication](../test/authentication.test.ts) |

### Session state and delivery

[`sessionState.ts`](../src/sessionState.ts), [`outboundQosOne.ts`](../src/outboundQosOne.ts), [`inboundQosTwo.ts`](../src/inboundQosTwo.ts), [`QosOneOutbound.tla`](../verification/QosOneOutbound.tla), [`QosTwoOutbound.tla`](../verification/QosTwoOutbound.tla), [`QosTwoInbound.tla`](../verification/QosTwoInbound.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-4.1.0-1` | Implemented | The client must keep its session state while connected. It retains unfinished exchanges until the peer acknowledges them or the connection ends. | [session-resume](../test/session-resume.test.ts), [session-store](../test/session-store.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-4.2.0-1` | Implemented | The client must support an ordered, lossless byte stream in both directions. The Node client supports TCP and TLS. | [tcp-client](../test/tcp-client.test.ts), [tcp-tls](../test/tcp-tls.test.ts), [tcp-packet-admission](../test/tcp-packet-admission.test.ts) |
| `MQTT-4.3.1-1` | Implemented | A QoS 0 sender must send PUBLISH with QoS and DUP both zero. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-4.3.2-1` | Implemented | Each new QoS 1 publication must use an available Packet Identifier. The client reserves it before the write. | [qos1-publish](../test/qos1-publish.test.ts), [concurrent-subscriptions](../test/concurrent-subscriptions.test.ts) |
| `MQTT-4.3.2-2` | Implemented | The first PUBLISH must carry that identifier with QoS 1 and DUP clear. | [qos1-codec](../test/qos1-codec.test.ts), [qos1-publish](../test/qos1-publish.test.ts) |
| `MQTT-4.3.2-3` | Implemented | A QoS 1 publication must stay outstanding until the matching PUBACK, even if the caller cancels. | [qos1-publish](../test/qos1-publish.test.ts), [session-resume](../test/session-resume.test.ts) |
| `MQTT-4.3.2-4` | Implemented | After taking ownership the receiver must send PUBACK with the original identifier. The client waits for the handler to succeed. | [qos1-inbound](../test/qos1-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-4.3.2-5` | Implemented | After PUBACK the same identifier must name a new message, even with DUP set. | [qos1-inbound](../test/qos1-inbound.test.ts) |
| `MQTT-4.3.3-1` | Implemented | A new QoS 2 publication must use an available Packet Identifier. It shares the pool with QoS 1. | [qos2-publish](../test/qos2-publish.test.ts), [concurrent-subscriptions](../test/concurrent-subscriptions.test.ts) |
| `MQTT-4.3.3-2` | Implemented | The first PUBLISH must carry that identifier with QoS 2 and DUP clear. | [qos2-codec](../test/qos2-codec.test.ts), [qos2-publish](../test/qos2-publish.test.ts) |
| `MQTT-4.3.3-3` | Implemented | A QoS 2 PUBLISH must stay outstanding until its matching PUBREC. An early PUBCOMP cannot finish it. | [qos2-publish](../test/qos2-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.3.3-4` | Implemented | A PUBREC below 0x80 requires PUBREL with the original Packet Identifier. From activation through the drain, an unknown identifier gets `0x92` if it fits. The client ignores a second PUBREC after sending PUBREL. | [qos2-publish](../test/qos2-publish.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-4.3.3-5` | Implemented | PUBREL must stay outstanding until the matching PUBCOMP. A disconnect can leave it for the next connection. | [qos2-publish](../test/qos2-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.3.3-6` | Implemented | After PUBREL the sender must never repeat that PUBLISH. On resume the client sends PUBREL again. | [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.3.3-7` | Implemented | Message expiry must not end the exchange after PUBLISH. The client repeats even a publication with a zero interval on resume. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-4.3.3-8` | Implemented | After taking ownership the receiver must send PUBREC with the original identifier. The handler cannot change that identifier. | [qos2-inbound](../test/qos2-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-4.3.3-9` | Out of profile | After a negative PUBREC the receiver must treat the next PUBLISH with that identifier as a new message. The client never sends a negative PUBREC. | [qos2-inbound](../test/qos2-inbound.test.ts), [unhandled-message](../test/unhandled-message.test.ts) |
| `MQTT-4.3.3-10` | Implemented | Until PUBREL a repeated PUBLISH needs another PUBREC without another delivery. The client recognizes a resend with DUP across a resume and can still answer during the drain. | [qos2-inbound](../test/qos2-inbound.test.ts), [qos2-held-duplicate](../test/qos2-held-duplicate.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.3.3-11` | Implemented | PUBREL must get a PUBCOMP with the same identifier, even for an unknown exchange. The client answers through the drain until it writes DISCONNECT. A premature PUBREL before PUBREC is a protocol error. | [qos2-inbound](../test/qos2-inbound.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [session-durable-order](../test/session-durable-order.test.ts) |
| `MQTT-4.3.3-12` | Implemented | After PUBCOMP the receiver must treat a PUBLISH with the same identifier as new. | [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-4.3.3-13` | Implemented | Message expiry must not interrupt the receiver's acknowledgments. The client completes the exchange even for a zero interval. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-4.4.0-1` | Implemented | On resume and only then, the client must repeat unacknowledged PUBLISH and PUBREL packets with their original identifiers. It replays the exchanges in the supplied state when Clean Start is 0 and Session Present is 1. | [session-resume](../test/session-resume.test.ts), [qos2-resume](../test/qos2-resume.test.ts), [session-durable-order](../test/session-durable-order.test.ts) |
| `MQTT-4.4.0-2` | Implemented | A negative PUBACK or PUBREC must end the publication. The client removes it from the stored exchanges before reporting the refusal. | [session-durable-order](../test/session-durable-order.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |

### Ordering and topics

[`portable.ts`](../src/portable.ts), [`NodeInputLifecycle.tla`](../verification/NodeInputLifecycle.tla)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-4.5.0-2` | Implemented | The client must acknowledge each PUBLISH according to QoS regardless of processing. Without a handler it refuses QoS 1 with `0x83` and accepts and drops QoS 2. MQTT sets no deadline. Calling `disconnect()` starts no more handlers and does not wait for them. The client leaves queued and new deliveries unanswered so the broker can send them again on resume. Acknowledging them would lose them. See the [drain limit](qos2.md#known-limit). | [unhandled-message](../test/unhandled-message.test.ts), [inbound-acknowledgement](../test/inbound-acknowledgement.test.ts), [qos2-inbound](../test/qos2-inbound.test.ts) |
| `MQTT-4.6.0-1` | Implemented | The client must repeat PUBLISH packets in send order across both QoS levels. | [qos2-resume](../test/qos2-resume.test.ts), [session-durable-order](../test/session-durable-order.test.ts) |
| `MQTT-4.6.0-2` | Implemented | PUBACK packets must follow the order of the QoS 1 publications. | [receive-maximum](../test/receive-maximum.test.ts), [receive-window-fuzz](../test/receive-window-fuzz.test.ts) |
| `MQTT-4.6.0-3` | Implemented | PUBREC packets must follow PUBLISH order. The client queues resends on a resumed session in that order. A broker that repeats a PUBLISH on the same connection can get an early or combined PUBREC. | [receive-maximum](../test/receive-maximum.test.ts), [receive-window-fuzz](../test/receive-window-fuzz.test.ts), [session-durable-order](../test/session-durable-order.test.ts) |
| `MQTT-4.6.0-4` | Implemented | PUBREL packets must follow PUBREC order, even when it differs from PUBLISH order. | [qos2-publish](../test/qos2-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.7.0-1` | Implemented | A Topic Name must contain neither `+` nor `#`. These wildcards belong in filters. | [inbound-publish-topic](../test/inbound-publish-topic.test.ts), [portable](../test/portable.test.ts) |
| `MQTT-4.7.1-1` | Implemented | A multi-level wildcard must occupy the last level by itself. | [topic-filter](../test/topic-filter.test.ts), [unsubscribe](../test/unsubscribe.test.ts) |
| `MQTT-4.7.1-2` | Implemented | A single-level wildcard must occupy a whole level. | [topic-filter](../test/topic-filter.test.ts), [unsubscribe](../test/unsubscribe.test.ts) |
| `MQTT-4.7.3-1` | Implemented | Topic Names and filters must be nonempty. An empty PUBLISH field can refer to an earlier name through a Topic Alias. | [topic-filter](../test/topic-filter.test.ts), [portable](../test/portable.test.ts), [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-4.7.3-2` | Implemented | Topic Names and filters must exclude U+0000. | [topic-filter](../test/topic-filter.test.ts), [codec](../test/codec.test.ts) |
| `MQTT-4.7.3-3` | Implemented | Topic Names and filters must use at most 65,535 UTF-8 bytes. | [topic-filter](../test/topic-filter.test.ts), [portable](../test/portable.test.ts) |
| `MQTT-4.8.2-1` | Implemented | A shared filter must start with `$share/` and a nonempty group name. | [codec](../test/codec.test.ts), [unsubscribe](../test/unsubscribe.test.ts), [subscribe-options](../test/subscribe-options.test.ts) |
| `MQTT-4.8.2-2` | Implemented | The group name cannot contain `/`, `+` or `#`. A slash and a valid filter must follow it. | [codec](../test/codec.test.ts), [unsubscribe](../test/unsubscribe.test.ts), [subscribe-options](../test/subscribe-options.test.ts) |

### Flow control and authentication

[`outboundQosOne.ts`](../src/outboundQosOne.ts), [`portable.ts`](../src/portable.ts)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-4.9.0-1` | Implemented | The initial send quota must be positive and no greater than the broker's Receive Maximum. | [qos1-publish](../test/qos1-publish.test.ts), [qos2-publish](../test/qos2-publish.test.ts) |
| `MQTT-4.9.0-2` | Implemented | Each QoS 1 or 2 PUBLISH must take a slot. At zero quota the client queues further such publications. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts), [qos2-publish](../test/qos2-publish.test.ts), [qos2-resume](../test/qos2-resume.test.ts) |
| `MQTT-4.9.0-3` | Implemented | Other control packets must still make progress at zero quota. PINGREQ, SUBSCRIBE, PUBACK and PUBREL can all pass a waiting publication. | [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| `MQTT-4.12.0-3` | Out of profile | An AUTH reply must use 0x18. The client rejects enhanced authentication. | [authentication](../test/authentication.test.ts) |
| `MQTT-4.12.0-5` | Out of profile | After CONNECT with an Authentication Method, AUTH and a successful CONNACK must repeat the method. The client cannot start this exchange. | [authentication](../test/authentication.test.ts) |
| `MQTT-4.12.0-7` | Implemented | Without an Authentication Method in CONNECT the client must send no AUTH. It rejects unsolicited authentication. | [authentication](../test/authentication.test.ts), [connack-agreement](../test/connack-agreement.test.ts) |
| `MQTT-4.12.1-1` | Out of profile | Re-authentication must keep the original method. No re-authentication is available. | [authentication](../test/authentication.test.ts) |
| `MQTT-4.12.1-2` | Out of profile | Failed re-authentication must close the connection. No re-authentication is available. | [authentication](../test/authentication.test.ts) |
| `MQTT-4.13.2-1` | Implemented | An error reason at or above 0x80 on CONNACK or DISCONNECT requires closure even if the packet cannot be sent. | [malformed-packet](../test/malformed-packet.test.ts), [broker-reasons](../test/broker-reasons.test.ts), [qos1-inbound](../test/qos1-inbound.test.ts) |

### WebSocket

[`websocket.ts`](../src/websocket.ts), [`websocketClient.ts`](../src/websocketClient.ts), [`browserClient.ts`](../src/browserClient.ts)

| Statement | Status | Requirement and client behavior | Tests |
| --- | --- | --- | --- |
| `MQTT-6.0.0-1` | Implemented | Only binary WebSocket frames can carry MQTT. The adapters close on text. | [websocket](../test/websocket.test.ts), [browser-core-changes](../test/browser-core-changes.test.ts), [websocket-core-changes](../test/websocket-core-changes.test.ts) |
| `MQTT-6.0.0-2` | Implemented | The receiver must handle packets that span or share frames. The adapters pass bytes to a framer on each connection. The client relies on the same rule when it sends the packets of one turn in one message. | [websocket-writes](../test/websocket-writes.test.ts), [websocket-packet-admission](../test/websocket-packet-admission.test.ts), [browser-receive-limit](../test/browser-receive-limit.test.ts), [browser-eof](../test/browser-eof.test.ts) |
| `MQTT-6.0.0-3` | Implemented | The client must offer the `mqtt` subprotocol on the WebSocket handshake. | [websocket](../test/websocket.test.ts), [websocket-core-changes](../test/websocket-core-changes.test.ts) |

### Other profile checks

These rows describe server requirements, unnumbered sections, recommendations and optional features. They do not add to the count of client statements.

| Clause / Section | Requirement summary | Role | Applicability | Disposition | Implemented behavior | Owners (code, tests, models) |
| --- | --- | --- | --- | --- | --- | --- |
| Section 2.2.2.2 and the property definitions for each packet | Each property must be valid for its packet type. A singleton property can appear only once. | Mandatory | Applicable | Implemented | The codec checks packet type, cardinality and constrained values. These checks do not cover every direction or session rule. For example, the client accepts broker DISCONNECT reason `0x04`, unsolicited Response Information and Subscription Identifiers it did not request. | [`src/wireProperties.ts`](../src/wireProperties.ts), [`test/property-assignment.test.ts`](../test/property-assignment.test.ts), [`test/property-cardinality-values.test.ts`](../test/property-cardinality-values.test.ts), [`verification/PropertyCardinalityValues.tla`](../verification/PropertyCardinalityValues.tla) |
| `MQTT-3.1.2-5` / `MQTT-3.1.2-6` | With Clean Start 0 the server resumes the session if it exists and starts a new one otherwise. | Mandatory | Applicable | Implemented | The client defaults to `cleanStart: true`. With `cleanStart: false` it requires a `sessionState` and uses Session Present to decide whether to resume. | [`src/portable.ts`](../src/portable.ts), [`test/session-resume.test.ts`](../test/session-resume.test.ts), [`verification/SessionHeld.tla`](../verification/SessionHeld.tla) |
| `MQTT-3.1.2-24` / Section 3.1.2.11.4 | The server must not send packets larger than the Maximum Packet Size the client advertises in CONNECT. | Mandatory once advertised | Applicable | Implemented | CONNECT sends an explicitly set `maxPacketBytes` as Maximum Packet Size (`0x27`). A larger packet from the broker then causes DISCONNECT `0x95`. The client enforces its default of 1 MiB without announcing it, because the broker would discard larger publications without a notice. | [`test/maximum-packet-size.test.ts`](../test/maximum-packet-size.test.ts), [`src/packetFramer.ts`](../src/packetFramer.ts), [`test/node-receive-limit.test.ts`](../test/node-receive-limit.test.ts), [`test/browser-receive-limit.test.ts`](../test/browser-receive-limit.test.ts) |
| `MQTT-3.3.4-9` / Sections 3.1.2.11.3 and 3.3.4 | The broker must respect the Receive Maximum in CONNECT for QoS 1 and 2. | Mandatory | Applicable | Implemented | The client sends `receiveMaximum`, 16 by default. It counts messages until PUBACK or PUBCOMP and sends DISCONNECT `0x93` on excess. | [`src/portable.ts`](../src/portable.ts), [`test/receive-maximum.test.ts`](../test/receive-maximum.test.ts), [`test/qos1-inbound.test.ts`](../test/qos1-inbound.test.ts), [`test/qos2-inbound.test.ts`](../test/qos2-inbound.test.ts), [`verification/QosOneInbound.tla`](../verification/QosOneInbound.tla), [`verification/QosTwoInbound.tla`](../verification/QosTwoInbound.tla) |
| Section 3.3.4 (unnumbered) | A client that receives an unsolicited message above the Maximum QoS sends DISCONNECT `0x9B`. | Mandatory | Applicable | Implemented | The client sends DISCONNECT `0x9B` only above both the Maximum QoS in CONNACK and the highest granted or pending subscription QoS of the session. This upper bound persists after an unsubscribe. It cannot identify every unsolicited message. | [`src/portable.ts`](../src/portable.ts), [`test/unhandled-message.test.ts`](../test/unhandled-message.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| Section 3.3.4, items 1 to 3 | The receiver resolves Topic Aliases on this connection. | Mandatory | Applicable | Implemented | A zero or above-maximum alias causes DISCONNECT `0x94`. An empty Topic Name with an unbound in-range alias causes `0x82`. A full name binds or replaces the alias. | [inbound-publish-topic](../test/inbound-publish-topic.test.ts) |
| `MQTT-3.2.0-1` / `MQTT-3.2.0-2` | The server may send only AUTH before CONNACK. It must send a successful CONNACK before other traffic and cannot send a second CONNACK. | Mandatory | Applicable | Implemented | The client does not support AUTH. Before CONNACK it reports a DISCONNECT as `ERR_MQTT_BROKER_DISCONNECT` and rejects other packet types with `0x82`. It rejects a second CONNACK with `0x82`. | [`src/portable.ts`](../src/portable.ts), [`test/inbound-acknowledgement.test.ts`](../test/inbound-acknowledgement.test.ts), [`test/duplicate-connack.test.ts`](../test/duplicate-connack.test.ts), [`verification/DuplicateConnack.tla`](../verification/DuplicateConnack.tla) |
| `MQTT-3.2.2-1` to `MQTT-3.2.2-3` / `MQTT-3.2.2-6` | The server must clear the reserved flags and report Session Present according to Clean Start, its session state and the reason code. | Mandatory | Applicable | Implemented | The client rejects reserved flags and Session Present 1 on refusal or Clean Start 1. | [`src/portable.ts`](../src/portable.ts), [`src/wireCodec.ts`](../src/wireCodec.ts), [`test/session-present.test.ts`](../test/session-present.test.ts), [`test/session-resume.test.ts`](../test/session-resume.test.ts), [`verification/SessionPresentAgreement.tla`](../verification/SessionPresentAgreement.tla), [`src/sessionState.ts`](../src/sessionState.ts) |
| `MQTT-3.2.2-16` / Section 3.2.2.3.7 | If the client connects with an empty Client Identifier, the server must assign a new, unused identifier in CONNACK. | Mandatory | Applicable | Implemented | On success the client requires a nonempty assignment for an empty request. If the client requested a name, any assignment must match it. The client cannot check uniqueness across server sessions. | [`src/portable.ts`](../src/portable.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts), [`verification/ConnackAgreement.tla`](../verification/ConnackAgreement.tla) |
| Section 3.2.2.3.11 / 3.2.2.3.13 (unnumbered) | Wildcard Subscription Available (`0x28`) and Shared Subscription Available (`0x2A`) | Optional | Applicable | Implemented | Decoded and exposed on `ConnectionInfo`. When the value is 0, `subscribe()` rejects a wildcard or shared filter with `ERR_MQTT_INVALID_ARGUMENT` before it sends anything. | [`src/portable.ts`](../src/portable.ts), [`src/session.ts`](../src/session.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts), [`test/subscribe-options.test.ts`](../test/subscribe-options.test.ts) |
| Section 3.2.2.3.12 | Subscription Identifiers Available (`0x29`) controls use of Subscription Identifiers. | Optional | Applicable | Implemented | When the broker sets the value to zero, the client omits the identifier from SUBSCRIBE and matches handlers by filter. The default is one. | [subscription-handlers](../test/subscription-handlers.test.ts) |
| `MQTT-3.12.4-1` / Section 3.13 | The server must answer PINGREQ with PINGRESP. | Mandatory | Applicable | Implemented | The client allows one outstanding ping. A failed or timed-out ping ends the session. | [`src/portable.ts`](../src/portable.ts), [`test/portable.test.ts`](../test/portable.test.ts), [`test/server-keep-alive.test.ts`](../test/server-keep-alive.test.ts), [`verification/PingFence.tla`](../verification/PingFence.tla) |
| `MQTT-3.14.2-2` / Section 3.14.2.2.2 | The server must omit Session Expiry Interval. | Mandatory | Applicable | Implemented | The client rejects Session Expiry Interval (`0x11`) on a broker DISCONNECT with Protocol Error `0x82`. A valid broker DISCONNECT ends the session with `ERR_MQTT_BROKER_DISCONNECT`. | [`src/wireProperties.ts`](../src/wireProperties.ts), [`src/wireCodec.ts`](../src/wireCodec.ts), [`src/portable.ts`](../src/portable.ts), [`test/disconnect-property-strings.test.ts`](../test/disconnect-property-strings.test.ts), [`test/property-assignment.test.ts`](../test/property-assignment.test.ts), [mqtt5-requirements](../test/mqtt5-requirements.test.ts) |
| Section 3.14.2.2.2 | A client may change Session Expiry Interval in DISCONNECT unless it would raise zero in CONNECT to a positive interval. | Optional | Out of profile | Unsupported | The client omits Session Expiry Interval in DISCONNECT. Set the interval when connecting. | [session.ts](../src/session.ts), [qos1-publish](../test/qos1-publish.test.ts) |
| Section 4.12 | Enhanced Authentication (`AUTH` packet, Authentication Method and Data) | Optional | Out of profile | Out of profile | The client rejects a defined `authenticationMethod` or `authenticationData` before opening the transport. It rejects unsolicited `AUTH` and CONNACK authentication properties with reason 0x82. [Authentication](connack-agreement.md) | [`test/authentication.test.ts`](../test/authentication.test.ts), [`test/connack-agreement.test.ts`](../test/connack-agreement.test.ts) |
| Section 4.13.1 | For a malformed packet or protocol error with a defined reason code, the client should close the connection. It should first send DISCONNECT with that code. For AUTH errors it may do so. | Recommended | Applicable | Implemented | The client stops reading on the first error and closes the transport. From CONNECT until it writes DISCONNECT, including during the drain, it first attempts one DISCONNECT with that reason if the three bytes fit the broker's Maximum Packet Size. Before CONNACK it submits the notice without waiting. After acceptance it waits up to `timeoutMs`. | [`test/malformed-packet.test.ts`](../test/malformed-packet.test.ts), [`src/protocolInputError.ts`](../src/protocolInputError.ts), [`src/portable.ts`](../src/portable.ts), [`test/broker-packet-direction.test.ts`](../test/broker-packet-direction.test.ts), [`test/inbound-publish-topic.test.ts`](../test/inbound-publish-topic.test.ts), [`verification/ParserAckNotice.tla`](../verification/ParserAckNotice.tla), [`src/packetFramer.ts`](../src/packetFramer.ts) |
| Section 4.11 | Server Redirection (`0x9C`, `0x9D`, Server Reference `0x1C`) | Optional | Applicable | Implemented | MQTT recommends switching temporarily for `0x9C` and permanently for `0x9D`. The client may ignore the reference. It exposes `MqttError.serverReference` to the application. The reconnecting client stops after either reason. | [`src/mqttError.ts`](../src/mqttError.ts), [`src/portable.ts`](../src/portable.ts), [`src/reconnect.ts`](../src/reconnect.ts), [`test/broker-reasons.test.ts`](../test/broker-reasons.test.ts) |

## Verification

Run the link and prose checks together with the core protocol profile tests:

```sh
pnpm exec vitest run test/markdown-links.test.ts test/mqtt5-requirements.test.ts test/malformed-packet.test.ts test/codec.test.ts test/connack-agreement.test.ts test/inbound-acknowledgement.test.ts test/broker-packet-direction.test.ts
```

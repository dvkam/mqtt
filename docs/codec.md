# Portable MQTT 5 codec preview

Import `encodePacket` and `PacketDecoder` from `durable-mqtt/codec`. They use Uint8Array, TextEncoder and TextDecoder and have no runtime dependencies.

```ts
import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';

const decoder = new PacketDecoder({ maxPacketBytes: 1024 * 1024 });
const connectBytes = encodePacket({ cmd: 'connect', clientId: 'example' });
const packets = decoder.push(Uint8Array.of(0x20, 3, 0, 0, 0));
```

Open a native WebSocket with the `mqtt` subprotocol and set `binaryType` to `arraybuffer`. Send encoded bytes and feed received messages to the decoder. The packed integration test follows this path against Mosquitto in Node and Chromium. The public `createBrowserClient` frames with the shared transport core instead of this decoder. A session owns acknowledgment ordering, legal packet phases, negotiated limits and reconnect behavior.

## Supported profile

| Packet               | Supported fields                                                                                                                                |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| CONNECT              | MQTT 5, client identifier, Clean Start, Keep Alive, Receive Maximum, Maximum Packet Size, Topic Alias Maximum, Session Expiry Interval, Authentication Method and Authentication Data, username, binary password, User Properties, and a QoS 0, 1, or 2 Will with its own property section |
| CONNACK              | Session Present, reason code and every CONNACK property in MQTT 5 section 3.2.2.3                                                              |
| AUTH | Reason code, Authentication Method, binary Authentication Data, Reason String and ordered User Properties |
| PUBLISH              | QoS 0, 1 or 2, nonempty topic name, binary payload, retain, Payload Format Indicator, Message Expiry Interval, Content Type, Response Topic, Correlation Data, Subscription Identifiers, User Properties. QoS 1 and QoS 2 also carry a nonzero packet identifier and DUP. |
| PUBACK and PUBREC    | Nonzero packet identifier, reason code, Reason String and ordered User Properties                                                               |
| PUBREL and PUBCOMP   | Nonzero packet identifier, reason code 0 or 0x92, Reason String and ordered User Properties                                                     |
| SUBSCRIBE | Packet identifier, ordinary topic filters, one requested QoS of 0, 1 or 2 and one No Local, Retain As Published and Retain Handling for all of them, one Subscription Identifier, User Properties |
| SUBACK               | Packet identifier, reason codes, Reason String, User Properties                                                                                 |
| UNSUBSCRIBE          | Packet identifier, ordinary topic filters, User Properties                                                                                      |
| UNSUBACK             | Packet identifier, reason codes, Reason String, User Properties                                                                                 |
| PINGREQ and PINGRESP | Empty bodies                                                                                                                                    |
| DISCONNECT           | Every reason code in MQTT 5 section 3.14.2.1, Reason String, Server Reference, User Properties. Zero- and one-byte bodies when no property is present. |

To advertise a Maximum QoS in CONNACK, set `maximumQoS` to 0 or 1. Omit the property for QoS 2. In that case the session reports `session.connection.maximumQos` as 2.

User Properties are ordered key/value tuples. Duplicate keys and empty keys or values are preserved.

`ClientPacket` names the packets a client may encode, and `BrokerPacket` the packets a broker may send in this profile. A zero packet identifier in a broker packet is a `ProtocolInputError` with reason code 0x82 (MQTT-2.2.1-3). Before, PUBLISH and PUBACK threw a `RangeError`. The browser client answers it with DISCONNECT 0x82 once the session is active, as the Node clients do.

A malformed property section reports the same error from `PacketDecoder` and from the Node clients. The messages name the packet, for example `Invalid MQTT PUBLISH property UTF-8` and `Duplicate MQTT CONNACK property`. An ill-formed string no longer surfaces as a `TypeError` from `TextDecoder`, and a zero Receive Maximum, Maximum Packet Size or Subscription Identifier is `Invalid zero MQTT property value`, not a `RangeError`. [Property decoding](property-decoding.md) lists every message.

The encoder checks packet fields against this profile. Pass `{ sharedSubscriptions: true }` to the encoder to allow shared filters. Will properties have their own length, identifier and cardinality checks. The decoder accepts each property only in the packet type or Will section that MQTT 5 assigns it to. It rejects a repeated property other than User Property and Subscription Identifier. A client without an [authentication provider](authentication.md) rejects a CONNACK that carries Authentication Method or Authentication Data. Received messages carry every PUBLISH property. The session reads Receive Maximum, Maximum QoS, Assigned Client Identifier and the authentication properties from CONNACK. [Public client types](public-types.md#received-message-fields) · [Will messages](will-message.md)

The [AUTH packet](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) has no payload. An example of a challenge reply follows.

```ts
import { encodePacket, type ClientPacket } from 'durable-mqtt/codec';

const reply: ClientPacket = {
  cmd: 'auth',
  reasonCode: 0x18,
  authenticationMethod: 'example',
  authenticationData: Uint8Array.of(0, 255),
};
const bytes = encodePacket(reply);
```

`AuthPacket` covers both directions. The client can initiate re-authentication with 0x19, either side can continue with 0x18 and only the broker can return success with 0. Check the direction, the exchange phase, the peer's packet limit and the agreed method when using the standalone codec. The [client](connack-agreement.md) still rejects unsolicited authentication.

CONNECT requires `authenticationMethod` when `authenticationData` is present. Every AUTH requires the method. MQTT 5 section 3.15.2.1 gives `f0 00` an implicit success code, but this form omits the method required by sections 3.15.2.2.2 and 4.12. The decoder rejects it with reason 0x82. Empty binary data and absent data remain distinct. The decoder gives the caller a writable view into its own copy of the frame.

Pass `qos: 1` or `qos: 2` and a `messageId` on a QoS 1 or QoS 2 PUBLISH. QoS 0 packets may omit `qos` and decode to their existing shape. PUBACK decodes the omitted reason as success and accepts explicit reasons with or without the zero Property Length field. Its encoder emits the shortest form for the supplied reason and properties. PUBREC, PUBREL and PUBCOMP follow the same rules, and PUBREL has the fixed-header flags 0010.

`ClientPacket` and `BrokerPacket` both include PUBREC, PUBREL and PUBCOMP, because either side of a QoS 2 exchange sends them. Before, `encodePacket` rejected a QoS 2 PUBLISH with `MQTT integer out of range` and these three packets with `Unsupported MQTT encoder field or packet`, and `PacketDecoder` rejected their fixed headers. The codec does not track exchanges. A caller that sends them owns the order of the four packets.

The browser adapter forwards Receive Maximum, Maximum QoS and PUBACK identifiers and reason codes to the session. The [outbound QoS 1 guide](qos1-publish.md) describes quota and acknowledgment ownership. The [inbound QoS 1 guide](qos1-receive.md) describes the opt-in callback and receive window. The [QoS 2 guide](qos2.md) describes both directions of the four-packet exchange.

The encoder uses the compact two-byte normal DISCONNECT. mqtt-packet 9.0.2 regenerates the same operation with an explicit reason and empty properties. Both forms are valid under MQTT 5 section 3.14.

The Node TCP and WS/WSS adapters encode with this codec too. They pass `{ sharedSubscriptions: true }` to `encodePacket`, which then accepts a `$share/{name}/{filter}` filter with a nonempty share name that has no wildcard. The browser client does not set the flag.

The [inbound publication checks](inbound-publication-validation.md) describe invalid Topic Names and the zero inbound Topic Alias profile.
[Outbound Topic Aliases](outbound-topic-aliases.md) belong to a connection. They do not change the public codec's packet profile.

## Framing and memory

`push` accepts fragmented or coalesced frames and returns complete packets. It copies incoming bytes into an owned frame. Returned binary fields keep that frame alive and do not alias the caller's input.

On failure, `push` throws. Use `pushBatch` when a transport needs the complete packets before a malformed frame in the same chunk. It returns the packet array on success, or `{ packets, error }` with the valid prefix and the stored error. The decoder stops at the first failure. Later batches return the same error with an empty prefix. The browser client dispatches the complete prefix while the session owns input. An earlier refusal or direction error keeps its outcome. If the listener still owns input when the prefix ends, a classified decoder error can send a DISCONNECT notice. An unclassified error retires the byte transport directly.

The decoder validates Remaining Length and the per-packet limit before allocating a frame. Its default limit is 1 MiB, including the fixed header. Any decoding error permanently fails that decoder. Start a new decoder for a new connection.

The limit covers the frame byte allocation. It excludes decoded strings, property tuples, retained output, the returned packet array and transport buffers. A single call can return many packets. On connection closure, the session must reject any unfinished exchange.

Call `finish()` when byte input has ended, not after each chunk or WebSocket message. It succeeds only at a packet boundary and closes the decoder. Repeated successful calls are harmless. Later `push()` calls reject, including empty input. A partial fixed header, Remaining Length or body causes a truncation error and releases the buffered frame and header. That failure is permanent, and later `finish()` or `push()` calls throw the same error. A previous decode error keeps its original identity.

Packets already returned by `push()` remain valid if trailing input is truncated. `finish()` performs no I/O and does not wait for missing bytes. A caller that owns a socket decides when input ends and calls it then.

The bounded CodecFrames model checks allocation admission, completion before emission and no output after failure. It abstracts complete header validation, byte content and copying. UTF-8, property rules and concrete fragmented parsing are covered by wire-vector tests.

The bounded CodecEndOfInput model checks truncation rejection, no output after successful completion and failure reporting on repeated completion. It uses five abstract states for an open boundary, partial header, partial body, successful end and failure. Sequential method calls and ordinary byte-view reads are assumptions. It does not prove packet conformance, garbage collection behavior or transport shutdown.

The [fixed-wire comparison](codec-comparison.md) records how the pinned decoders handle length encodings, AUTH and repeated User Properties.

## Initial measurements

Run `node test/bench/codec.ts` after building. The corpus is a QoS 0 PUBLISH with a 256-byte payload. Each operation has 1,000 warmup calls and 10,000 measured calls under Node 26.13.0. V8 allocation sampling runs during measurement, including objects collected by GC.

These are medians of three runs. Allocation samples include measurement overhead and are estimates rather than exact allocation counts or peak memory.

| Operation | Prototype operations/s | mqtt-packet 9.0.2 operations/s | Prototype sampled bytes | mqtt-packet sampled bytes |
| --------- | ---------------------- | ------------------------------ | ----------------------- | ------------------------- |
| Encode    | 84,770                 | 152,553                        | 33,897,800              | 23,673,872                |
| Decode    | 113,552                | 64,152                         | 25,561,384              | 51,438,720                |

Encoding is slower and allocates more in this workload. Decoding is faster with fewer sampled bytes. This corpus does not establish a general performance advantage. Keep raw measurements with the local research or CI artifacts when rerunning the benchmark.

The upstream mqtt-packet release checked for this work is v9.0.2. The v10 roadmap remains relevant to a later comparison with a published or pinned implementation. Profile expansion is tracked in #15, broader differential cases in #9, and package extraction in #111. No issue tracks randomized wire inputs. `test/node-decoder-differential.test.ts` covers fixed one-byte substitutions, deletions, insertions and truncations of valid broker packets. The packed client-and-codec test harness reports its browser bundle size in CI.

The wire rules come from MQTT 5 sections 1.5, 2.1, 2.2 and 3.1 through 3.14. [MQTT 5 specification](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) · [Upstream codec roadmap](https://github.com/mqttjs/mqtt-packet/issues/159)

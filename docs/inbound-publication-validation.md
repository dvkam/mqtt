# Inbound publication validation

The supported TCP, Node WebSocket and browser clients reject an empty PUBLISH Topic Name without an alias and names containing either MQTT wildcard. The pending operation and later operations receive the same protocol error with code 0x82. Packets before the rejection keep their wire order. The client ignores later bytes and attempts one DISCONNECT with the reason code, even while waiting for CONNACK or draining pending operations. [MQTT 5 sections 3.3.2.1, 4.7 and 4.13](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

The clients advertise a Topic Alias Maximum of 32 in CONNECT by default. Set `inboundTopicAliasMaximum` on a TCP, Node WebSocket, browser or custom byte client to change the limit or pass `0` to omit Topic Alias Maximum from CONNECT and disable inbound aliases. It accepts integers from 0 to 65,535. The broker can bind or replace an alias by sending a full Topic Name and can then refer to it with an empty Topic Name. The client resolves the full topic before packet diagnostics or delivery. Application messages do not expose the alias. Each connection starts with no bindings, including when it resumes an MQTT session.

A zero or above-maximum Topic Alias causes protocol error 0x94. An empty Topic Name with an in-range alias that has no binding on this connection causes protocol error 0x82 (section 3.3.4, item 3a). A value advertised by the broker in CONNACK applies to publications [sent to that broker](outbound-topic-aliases.md). It does not increase the client's inbound limit. The public codec still rejects aliased PUBLISH packets. Duplicate or truncated properties can take another rejection path. [MQTT 5 sections 3.1.2.11.5 and 3.3.2.3.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

Each connection can retain one topic string per advertised alias. Each name is limited to 65,535 UTF-8 bytes and must fit inside `maxPacketBytes` along with the rest of its PUBLISH. These limits bound the encoded names, not exact JavaScript heap use. Set the advertised maximum to the number of aliases you are willing to retain from the broker.

The Node framer still checks the raw Topic Name bytes for malformed UTF-8 and NUL before the retained parser can replace invalid bytes. The portable codec uses a fatal UTF-8 decoder. Valid Unicode and binary payloads preserve their existing representation.

## Verification

Run the fixed-wire cases with:

```sh
pnpm exec vitest run test/inbound-publish-topic.test.ts
```

The tests use independent bytes through each public client. They check the coded error, a valid publication before the invalid name, suffix fencing, failure identity and the reason observed by the peer. The original run failed all nine new Topic Name cases. All twelve alias cases also failed before the alias guard was added. A fault that rejected only alias zero failed the nonzero-alias tests. The focused source run passed 144 tests.

The ParserAckNotice, NodeInputLifecycle and BrowserAckOrder models cover downstream ownership and retirement. InboundTopicAliases covers connection-local bindings and alias rejection before delivery. Byte-level name validation and the exact reason codes are checked by the wire tests.

[Property decoding](property-decoding.md) covers the checks on property strings. Other packet-property validation remains under #9.

# Outbound Topic Aliases

Set `outboundTopicAliasMaximum` on a TCP, Node WebSocket, browser or custom byte transport client to reduce the bytes sent on repeated MQTT 5 PUBLISH topics. The default is 0, which disables aliases. Pass an integer from 0 to 65,535. The client never uses more aliases than the broker advertises in CONNACK.

## How the client assigns aliases

Free aliases from 1 up to the negotiated limit fill first. A topic of at least 7 UTF-8 bytes takes an alias on its first publish, and a topic of 4 to 6 bytes on a later publish while the client still remembers it. A topic of 3 bytes or fewer never takes one, because the Topic Alias property itself takes 3 bytes.

When every alias is taken, a topic without an alias takes the least recently used alias when the client publishes it again while it still remembers it. For this the client remembers up to `Math.min(maximum * 4, 256)` topics that it saw without an alias, and a new one replaces the oldest. A topic that appears only once therefore never evicts a topic in use. A new working set takes over the aliases after two rounds when its topics without an alias fit into the remembered topics. A rotation through more topics can forget each one before it comes back and then never takes an alias.

A QoS 0 `publish(topic, payload)` without options encodes the binding and the frames after it straight into the transport's buffer when the payload is a byte view or an ASCII text of up to 64 characters, as it does without aliases. Other publishes build a packet first and follow the same rules. The binding frame carries the full topic and the alias. The PUBLISH packets after it carry only the alias as soon as the transport took the binding frame, without waiting for its write to settle. A byte writer writes in call order ([byte transport contract](byte-transport.md#contract)), so the broker reads the binding first (MQTT 5 section 3.3.2.3.4).

## When the client sends the full topic

The client checks the full topic for publication admission, so a packet cannot depend on a binding to fit. If adding a binding would exceed the broker's Maximum Packet Size or the largest Remaining Length of MQTT (268,435,455 bytes), or if the native write budget refuses a binding before the transport accepts any bytes, the client sends the ordinary PUBLISH and keeps the alias table as it was.

The budget check reads `bufferedBytes` and can call the transport's flush. If code there publishes and moves an alias to another topic, a frame that was about to use that alias goes out with its full topic instead. The broker uses the latest binding of an alias, so the old alias would name the wrong topic. If that code binds the topic itself, the frame that was about to bind it also goes out with its full topic, so the table and the broker keep the same bindings.

If the write of a binding frame throws or rejects later, the connection ends with that error. Frames after the binding may already carry only the alias, and a broker without the binding would answer them with a Protocol Error or route them to the topic that the alias named before. The built-in transports end the connection after any failed write. A [reconnecting client](reconnect.md) opens a new connection, and each new network connection starts with no bindings, also when an MQTT session resumes. The session state and journal keep full topics, never aliases.

## When aliases help

The saving depends on how long the topic is compared with the payload and how often the same topics repeat. The client sent these bytes in QoS 1 bursts to Mosquitto 2.0.22, compared with aliases switched off:

| Workload                                | Bytes sent |
| --------------------------------------- | ---------: |
| One 60-byte topic, 8-byte payloads      |       -72% |
| One 20-byte topic, 200-byte payloads    |        -7% |
| 9 topics of 27 bytes, 200-byte payloads |       -10% |
| 40 topics in rotation                   |        -2% |
| 1,000 different topics                  |         0% |

Aliases pay off for a few long topics with small payloads, for example telemetry on a metered or slow link. For JSON payloads of a few hundred bytes, or for many topics, they save little, and the client still keeps the alias table and the remembered topics in memory. Aliases can also cost bytes. For example, with one alias, rotating four topics of 4 or 5 bytes at QoS 1 with 8-byte payloads sends about 1 byte more for each publish on average. That is why the option is off by default.

MQTT.js 5.18.1 also assigns aliases only when `autoAssignTopicAlias` is set. When its aliases are all taken, it overwrites the least recently used one on the first sight of a new topic.

The option changes only client-to-broker PUBLISH packets. Publish calls still take full topics. The public codec does not accept aliases, and [inbound Topic Aliases](inbound-publication-validation.md) are a separate opt-in. See [MQTT 5 sections 3.3.2.3.4 and 3.2.2.3.8](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

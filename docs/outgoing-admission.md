# Outgoing publication admission

The supported TCP, Node WebSocket, browser and custom byte transport clients limit outstanding QoS 0 sends and queued or active QoS 1 publications in one pool. They reject excess work before calling the packet transport, encoding the payload or creating an operation timer. A QoS 1 request that fits the pool can wait for broker quota.

| Option | Default | Meaning |
| --- | ---: | --- |
| maxPendingPublishes | 32 | Maximum pending publications |
| maxPendingPublishBytes | 1048576 | Sum of their complete MQTT 5 PUBLISH wire sizes |

Both options must be positive safe integers. Each factory validates and captures them when connect starts, before acquiring a socket. The custom client validates before registering its transport listener. Later changes to the caller's options do not change admission.

For example, pass `maxPendingPublishes: 8` and `maxPendingPublishBytes: 262144` alongside the existing factory options to permit up to eight unsettled sends within 256 KiB. Each publication must fit both limits. A capacity rejection is an `MqttError` with code `ERR_MQTT_CAPACITY` and `fatal: false`. It leaves the session active. An established terminal failure or an already-started disconnect keeps its existing precedence.

The byte count includes the first header byte, Remaining Length encoding, two-byte Topic Name length, UTF-8 Topic Name, the property section with its length and the payload. QoS 1 adds two identifier bytes. The client encodes a string payload once, before admission, and counts the encoded bytes. A string with more code units than the byte limit is rejected with `ERR_MQTT_CAPACITY` without encoding it. A string with an unpaired surrogate is rejected with `ERR_MQTT_INVALID_ARGUMENT`. Ordinary topic validation still occurs first.

## Maximum Packet Size

A broker can set Maximum Packet Size in CONNACK, and MQTT 5 section 3.2.2.3.6 forbids the client to send a larger packet. Admission compares the PUBLISH size it counts above with that limit. A PUBLISH one byte larger rejects with `ERR_MQTT_CAPACITY`, `fatal: false` and the message `MQTT packet exceeds the Maximum Packet Size`. The rejection comes before anything is written, so the session stays usable. Admission checks the limit before it checks for a free slot and free bytes, so a PUBLISH larger than the limit gets this message even when the slots or the bytes are also exhausted. This message means that the packet can never be sent on this connection. `MQTT publication capacity exceeded` means that the publication does not fit the pending limits. A retry can succeed once earlier publications settle, unless the publication alone is larger than `maxPendingPublishBytes`, which no retry changes. A string payload with more code units than `maxPendingPublishBytes` is not encoded. The client compares the encoded size of its PUBLISH with the packet limit, counting the UTF-8 bytes only when one byte or three bytes per code unit would give different answers, and rejects with the matching message. A SUBSCRIBE or UNSUBSCRIBE whose topic filter makes it larger than the limit rejects with the same message, also before the subscription slot and byte checks. Without the property, the limit is 268,435,460 bytes, the largest packet MQTT can frame. `session.connection.maximumPacketSize` holds the broker's value.

The client sends CONNECT before CONNACK arrives, so the limit does not apply to CONNECT or its Will. PINGREQ, DISCONNECT and the client's PUBACK are at most four bytes. A CONNACK Maximum Packet Size from 1 to 3 leaves no room for the PUBACK, so the connection fails with `ERR_MQTT_PROTOCOL` and the message `Unsupported broker Maximum Packet Size`.

[Outbound Topic Aliases](outbound-topic-aliases.md) do not change publication admission. The client still counts a PUBLISH with its full topic and no alias. The native write budget counts the actual encoded frame.

A reservation starts synchronously before transport work, including reentrant callbacks. For QoS 0 it ends when that actual send promise settles or the send throws. QoS 1 retains its reservation through queueing, actual send and matching acknowledgment. The [QoS 1 guide](qos1-publish.md) covers cancellation and teardown. A timeout retires the session while a still-pending send keeps its reservation. A late completion releases only its original reservation. Applications can retry after capacity returns and create a new factory after terminal failure.

Publication reservations do not consume the client's subscription registry, unnumbered ping slot or disconnect path. A full publication pool therefore permits core control work. Native TCP and WebSocket writes retain their existing ordering; this change adds no scheduler and lets no control packet overtake a partial native write.

Browser sends settle after native admission, so browser-owned queued bytes can outlive their publication reservations. The separate [native write budget and control reserve](native-write-reserve.md) uses each supported adapter's observed queue. TCP callbacks, custom transport promises, native buffers, application-held strings and total process memory are distinct quantities. Custom adapters must report send settlement at their documented boundary.

Native admission now preserves control headroom for the supported clients. Broader QoS ordering and the sustained mixed-packet soak remain under [#11](https://github.com/dvkam/mqtt/issues/11). Existing 8 MiB packed EOF validation opts into 16 MiB publication and native budgets to preserve that workload. It still asserts truncation and teardown rather than exercising the default admission limits. No performance claim or new benchmark measurement accompanies this change.

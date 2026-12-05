# Outbound Topic Aliases

Set `outboundTopicAliasMaximum` on a TCP, Node WebSocket, browser or custom byte transport client to reduce the bytes sent on repeated MQTT 5 PUBLISH topics. The default is 0, which disables aliases. Pass an integer from 0 to 65,535. The client never uses more aliases than the broker advertises in CONNACK.

The first eligible write sends the full topic and its Topic Alias. After that write succeeds, later PUBLISH packets on the same connection can send an empty Topic Name and the same alias. The client assigns aliases to topics of at least eight UTF-8 bytes, in write order, and does not evict bindings. Use a small cap for workloads with a few recurring topics. A binding costs at least three extra bytes the first time, so an alias may not help when topics rarely repeat.

The client checks the full topic for publication admission, so a packet cannot depend on a binding to fit. If adding a binding would exceed the broker's Maximum Packet Size, or if the native write budget refuses a binding before the transport accepts any bytes, the client tries the ordinary PUBLISH. Each new network connection starts with no bindings, including when an MQTT session resumes. The session state and journal keep full topics, never aliases.

The option changes only client-to-broker PUBLISH packets. Publish calls still take full topics. The public codec does not accept aliases, and the client still rejects [inbound Topic Aliases](inbound-publication-validation.md). See [MQTT 5 sections 3.3.2.3.4 and 3.2.2.3.8](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

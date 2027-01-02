# WebSocket comparison

The packed tests run CONNECT, SUBSCRIBE, a QoS 0 echo, PING and DISCONNECT against Mosquitto. The public Node createWebSocketClient uses ws and the library packet parser. The native Node and Chromium probes use a test-only native WebSocket opener and the installed codec. The browser bundle check covers the probe and the supported browser client.

| Check | Node ws client | Native Node 26 | Chromium |
|---|---|---|---|
| MQTT 5 over WS | Direct Mosquitto | Direct Mosquitto | Direct Mosquitto |
| MQTT 5 over WSS | Direct Mosquitto | HTTP/1.1-only TLS gateway to Mosquitto | HTTP/1.1-only TLS gateway to Mosquitto |
| Unknown CA and wrong hostname | Rejected | Rejected at gateway | Rejected at gateway with isolated profile |
| Client certificate | Direct mTLS passed, missing certificate rejected | Dispatcher certificate settings untested | Browser client certificate selection untested |
| HTTP CONNECT proxy | Per-client Node HTTPS agent | Process proxy configuration | Browser proxy configuration |
| Paused receiver | Reached admission limit and settled on peer close | Reached admission limit and settled on peer close | Reached admission limit and settled on peer close |

Node's direct native WSS attempt against the local Mosquitto 2.0.18 listener ended during the exchange and emitted the experimental HTTP/2 warning. The HTTP/1.1 gateway is a separate case. The result supports retaining ws for the public Node adapter. The proxy fixture verifies loopback routing. Proxy authentication and policy outside the fixture remain open.

The pressure probe sends 64 KiB messages with a 128 KiB local admission budget and pauses the receiver. In one local run, ws admitted 39 sends and reported a 65,550 byte peak. Native Node and Chromium each admitted two sends and reported a 131,072 byte peak. The peer closed all three after about 500 ms. These values describe each API's bufferedAmount and kernel progress. They do not measure broker receipt or total memory. The public client also tests local termination when a paused peer does not finish the close handshake.

Use the same MQTT bytes and failure schedules for callback, AsyncIterable and Web Streams measurements under #18. The browser session is now `createBrowserClient`, and the reusable byte interface is the [byte transport](../docs/byte-transport.md), which #174 added and #182 made public. #171 tracked that work. Browser APIs have no Node stream drain or per-client TLS/proxy options.

## WebSocketStream

[WebSocketStream](https://developer.mozilla.org/en-US/docs/Web/API/WebSocketStream) gives a browser page a WebSocket as Web Streams. The browser client stays on `WebSocket`. A [transport over WebSocketStream](../test/experiments/websocket-stream.ts) ran the same work through `createTransportClient` in Chromium 159 on 28 December 2026.

| Check | `WebSocket` | `WebSocketStream` |
| --- | --- | --- |
| Ten scripted sessions, such as a missing subprotocol, a silent handshake and a server that never answers the close | The expected outcome each time | The same outcome each time |
| Echoes per second at QoS 0, 32 at a time | 6,494 (5,767 to 7,935) | 6,427 (6,186 to 8,171) |
| Echoes per second at QoS 1, 32 at a time | 3,975 (3,200 to 4,112) | 3,623 (3,437 to 3,726) |
| Median echo at QoS 0, one at a time | 0.21 ms | 0.25 ms |
| Median echo at QoS 1, one at a time | 0.46 ms | 0.42 ms |
| Sent in 1.5 s to a page that is idle and takes no message | 81 to 116 MiB | 4 MiB |
| Sent in 1.5 s to a page whose thread is busy | 4 MiB | 4 MiB |

Each number for echoes is the median of five runs, with the lowest and highest rate in parentheses. The payload has 64 bytes, and the broker is Mosquitto 2.0.22 on the same laptop with an i7-7500U. The last two rows count the bytes of 64 KiB messages that the scripted server handed to its operating system within 1.5 seconds of the connection. They do not measure the memory of the browser.

- The ranges of the echo rates overlap, so the runs show no clear difference in speed.
- A page that is too busy to read slows the server down over both. Chromium took 4 MiB and then made the server wait.
- An idle page can hold a stream back by not reading. A `WebSocket` without a listener keeps accepting data. The client could not use that difference today. It hands each QoS 0 message to `onMessage` and does not wait, the Receive Maximum limits QoS 1 and QoS 2 already, and a transport has no call that tells it to stop reading.
- Firefox and Safari do not have the interface, according to the [compatibility data of MDN](https://github.com/mdn/browser-compat-data/blob/main/api/WebSocketStream.json), which lists it as experimental and outside the standards track.
- The interface has no counterpart of `bufferedAmount`. The transport counts the writes that have not settled, and the write budget uses that number.

Look at it again when a second browser engine ships it, or when the client gets a way to pause QoS 0 messages. Until then, an application for Chromium can pass such a transport to `createTransportClient` from `durable-mqtt/portable`.

The [runner](../test/bench/websocket-stream.ts) takes a directory with the package installed:

```sh
MQTT_TEST_WS_URL=ws://127.0.0.1:18884/mqtt node test/bench/websocket-stream.ts /path/to/consumer
```

## Receive limits

The [receive-limit validation record](baseline/receive-validation-measurements.md) preserves the broker echo timings from this verification. The small WS/WSS samples are smoke output, not transport performance estimates.

Both public WebSocket clients accept `maxWebSocketMessageBytes`. It defaults to twice the MQTT packet limit and must be an integer from 1 through 2,147,483,647. An exact-limit message is accepted. The Node adapter now overrides ws's larger default, so applications sending larger coalesced batches must configure this option explicitly.

Node passes the value to ws as `maxPayload`, which checks the complete WebSocket message during assembly. WebSocket protocol fragments share one limit. A rejected message never reaches the MQTT parser. The adapter reports `ERR_MQTT_RECEIVE_LIMIT` with the ws error (`WS_ERR_UNSUPPORTED_MESSAGE_LENGTH`) as its cause, rejects pending operations and terminates locally even when the peer stalls its close handshake. Later operations retain the established failure. The browser checks after native assembly and reports the same code without a cause. It cannot provide Node's earlier allocation guard or force termination.

This is independent of MQTT packet boundaries. Several MQTT packets in one WebSocket message share the message budget. A packet split across messages can exceed that budget in total, but each client now also enforces `maxPacketBytes` across messages. The Node adapter uses compact bounded assembly ahead of mqtt-packet; the browser uses the portable codec. Their accepted packet profiles still differ. Update, 16 November 2026: the Node adapters have decoded with the in-repository codec since #165, and mqtt-packet has been a development dependency since #170. The [Node packet-input guide](websocket-packet-input.md) defines the two limits and terminal behavior. Neither adapter claims a total-memory or network-backpressure bound.

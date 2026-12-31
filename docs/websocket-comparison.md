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

Use the same MQTT bytes and failure schedules for callback, AsyncIterable and Web Streams measurements under #18. The browser session is now `createBrowserClient`, and the reusable byte interface is the [byte transport](byte-transport.md), which #174 added and #182 made public. #171 tracked that work. Browser APIs have no Node stream drain or per-client TLS/proxy options.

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

## permessage-deflate compression

`createWebSocketClient` in `durable-mqtt/ws` accepts `perMessageDeflate` to opt in to RFC 7692 WebSocket compression. It defaults to `false`, so connections pay no zlib CPU or memory cost unless configured. Browser WebSockets negotiate extensions inside the browser engine and do not expose RFC 7692 parameters to JavaScript, so `createBrowserClient` and the [playground](../playground/README.md) do not take this option, and browser bundle sizes stay unchanged.

Pass `perMessageDeflate: true` for bounded-memory defaults, or pass a `WebSocketCompressionOptions` object:

- `threshold` sets the minimum WebSocket message size in bytes to compress (non-negative safe integer, defaults to `64`). Messages below `threshold` are sent uncompressed even when context takeover is active, so tiny control packets such as 2-byte PINGREQ and 4-byte PUBACK do not expand on the wire or invoke zlib.
- `clientMaxWindowBits` and `serverMaxWindowBits` cap the LZ77 sliding window in each direction (integer from `8` to `15`, defaults to `12`). Window bits `12` keeps each direction's sliding window at 4 KiB (around 32 KiB of zlib state per stream) rather than 32 KiB (around 256 KiB at window bits `15`).
- `clientNoContextTakeover` and `serverNoContextTakeover` disable sliding-window reuse across messages (booleans, defaults to `false`). Keeping context takeover enabled allows repeated MQTT topic names and JSON keys to compress across sequential messages. When `clientNoContextTakeover` is `false` or omitted, the client still accepts a server response that mandates `client_no_context_takeover` per RFC 7692.
- `concurrencyLimit` bounds the shared `ws` zlib concurrency limiter (positive safe integer, defaults to `10` in `ws`).

If the server does not enable `permessage-deflate`, the handshake succeeds and the connection runs uncompressed. On inbound compressed messages, `ws` enforces `maxWebSocketMessageBytes` (`maxPayload`) incrementally during inflation, stopping zip-bomb expansion before the bytes reach the MQTT parser and reporting `ERR_MQTT_RECEIVE_LIMIT`. While a message waits in the local burst queue or in `ws` during deflation, `bufferedBytes` continues to account for its uncompressed bytes and frame header.

### Security over TLS (CRIME and BREACH)

Do not enable `perMessageDeflate` on a `wss:` connection that mixes secret data (such as credentials, session tokens or private identifiers) with attacker-controlled input on the same connection. Compressed frame lengths leak whether attacker-controlled bytes match substrings of nearby secrets, which enables CRIME and BREACH side-channel attacks even when the transport is encrypted with TLS. Sliding-window context takeover amplifies this risk across consecutive messages. Leave `perMessageDeflate` disabled (the default) whenever a connection carries both secrets and untrusted input, or isolate secret traffic onto a separate uncompressed connection.

### Empirical wire-byte measurements

On 30 December 2026 under Node 24.24.0 (V8 13.6.233.17-node.66), a loopback TCP byte-counting proxy sat in front of a `ws` `WebSocketServer` (`perMessageDeflate: { threshold: 64 }`) running an MQTT 5 echo and request-response peer. Each workload ran three alternating pairs of `perMessageDeflate: false` and `perMessageDeflate: true` (defaults: `threshold: 64`, `clientMaxWindowBits: 12`, `serverMaxWindowBits: 12`). Table values are medians of the three runs.

| Workload | Plain bytes (sent / recv / total) | Deflate bytes (sent / recv / total) | Total wire reduction | Plain rate (p50 / p99 ms) | Deflate rate (p50 / p99 ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Small telemetry seq (50 B topic, 24 B JSON, 2,000 QoS 0) | 170,000 / 162,000 / 332,000 | 28,205 / 20,200 / 48,405 | 85.4% | 5,105 msg/s (0.164 / 0.683) | 1,142 msg/s (0.625 / 5.873) |
| Small telemetry 32-msg bursts (50 B topic, 24 B JSON, 64x32 QoS 0) | 162,310 / 165,888 / 328,198 | 6,170 / 20,604 / 26,774 | 91.8% | 11,523 msg/s (1.868 / 13.756) | 1,855 msg/s (14.363 / 71.184) |
| Medium JSON seq (45 B topic, 248 B JSON, 2,000 QoS 0) | 617,520 / 609,520 / 1,227,040 | 52,861 / 44,866 / 97,727 | 92.0% | 5,032 msg/s (0.159 / 1.228) | 1,041 msg/s (0.642 / 5.451) |
| Medium JSON 32-msg bursts (45 B topic, 248 B JSON, 64x32 QoS 0) | 616,504 / 624,176 / 1,240,680 | 27,104 / 45,968 / 73,072 | 94.1% | 34,488 msg/s (0.776 / 3.217) | 4,392 msg/s (4.851 / 17.508) |
| Request-response JSON (QoS 1, 1,000 pairs) | 241,892 / 276,890 / 518,782 | 40,196 / 44,235 / 84,442 | 83.7% | 1,643 req/s (0.595 / 1.092) | 537 req/s (1.424 / 9.534) |

Joining 32 messages into one WebSocket frame before deflation cut outbound wire bytes by 96.2% on small telemetry and 95.6% on medium JSON. On loopback, zlib compression lowers raw throughput and adds roughly 0.5 to 0.8 ms to sequential round-trip p50 latency, which is why the option stays off by default and targets metered or bandwidth-limited links.

# MQTT over TCP with TLS

Pass a `tls` object to `createTcpClient` to authenticate the broker with Node's TLS client. An empty object uses the platform's trusted certificate authorities. TLS connections default to port 8883. Plain TCP defaults to 1883.

```ts
import { createTcpClient } from 'mqtt';

const client = await createTcpClient({
  host: 'broker.example',
  clientId: 'secure-preview',
  tls: {},
}).connect();

await client.publish('sensors/temperature', '21.5', { qos: 1 });
await client.disconnect();
```

`TcpTlsOptions` exposes `ca`, `cert`, `key`, `servername`, `ALPNProtocols`, `minVersion` and `maxVersion` with their native Node types. The adapter forwards these fields explicitly and requires certificate verification. It sets `ALPNProtocols`, `minVersion` and `maxVersion` only when the caller supplies them, so Node's defaults apply otherwise. Supply `ca` for a private broker authority. Supply `cert` and `key` for mutual TLS. The default SNI value is the DNS host. IP addresses omit automatic SNI, and an explicit `servername` uses Node's certificate-name verification rules. [Node TLS options](https://nodejs.org/api/tls.html#tlsconnectoptions-callback)

`ALPNProtocols` takes a list of names or the RFC 7301 wire format. When it offers at least one protocol, the handshake must select one of the offered names. Otherwise the client closes the socket before it writes MQTT CONNECT, and the attempt fails with `ERR_MQTT_TRANSPORT` and the message `TLS server negotiated no offered ALPN protocol`. A client that offers no protocol, with no list or an empty one, connects to a server that negotiates none. `minVersion` and `maxVersion` bound the protocol version of the handshake. Node rejects an unknown version name, and a handshake outside the range fails with Node's error.

The client waits for `secureConnect` before creating the MQTT CONNECT exchange. Its connection timeout covers the TLS handshake. Cancellation closes a pending attempt and preserves the caller's Error. A native failure selected before cancellation keeps its outcome through teardown. Factory calls still share one connection promise.

The established session uses the same parser, packet limits, publication and subscription budgets, QoS 1 ownership and native write reserve as plain TCP. The native write counter describes queued plaintext bytes. TLS records, kernel buffers and total process memory are outside that admission bound.

## Verification

A real TCP peer holds the TLS handshake open. The test observes the actual TLS socket after TCP connection and checks that no MQTT CONNECT is submitted. A controlled timer checks timeout cleanup, and another test injects a native failure followed by cancellation. Source faults for early MQTT, replaced failure and retained abort listeners fail their regressions. Real TLS peers check that an agreed ALPN protocol and a version range complete MQTT, that a server without ALPN fails a client that requested it before any MQTT byte, that a client without ALPN still connects, and that a minimum version above the server maximum fails the handshake. A stubbed socket checks a selected protocol that the client did not offer. With ALPN and extra verification-disable settings, an unknown CA and a wrong hostname are still rejected.

The installed tarball completes MQTT 5 exchanges over TLS and mutual TLS against Mosquitto. It rejects an unknown CA, a wrong hostname and a missing client certificate. The fixture supplies extra verification-disable settings to confirm that the adapter discards them. The same broker script retains WS/WSS and proxy checks.

The opening model checks authentication and, when ALPN was offered, an agreed protocol before MQTT, first failure and release of opening resources. It abstracts cryptography, byte contents, event-loop timing, native TLS buffers and MQTT acknowledgment processing.

TCP and TLS sockets disable Nagle buffering before opening completes. The [socket-delay experiment](baseline/native-socket-delay.md) records the local evidence and its limits.

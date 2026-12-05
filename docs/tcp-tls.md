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

`TcpTlsOptions` exposes `ca`, `cert`, `key`, `servername`, `ALPNProtocols`, `minVersion` and `maxVersion` with their native Node types. The adapter forwards these fields explicitly and requires certificate and hostname verification. It discards other native fields, such as `rejectUnauthorized` and `checkServerIdentity`, that a JavaScript caller supplies. Supply `ca` for a private broker authority. Supply `cert` and `key` for mutual TLS. The default SNI value is the DNS host. IP addresses omit automatic SNI, and an explicit `servername` uses Node's certificate-name verification rules. [Node TLS options](https://nodejs.org/api/tls.html#tlsconnectoptions-callback)

`minVersion` and `maxVersion` bound the negotiated TLS version. Node's defaults, TLSv1.2 and TLSv1.3, apply when they are omitted. Node rejects an unknown version name.

`ALPNProtocols` takes a list of protocol names or a buffer of length-prefixed names, as in Node. The client copies them before the handshake. An empty name, a name over 255 bytes, a truncated buffer or a value of another type rejects `connect()` with `ERR_MQTT_INVALID_ARGUMENT` before a socket opens. When the client offers protocols and the handshake completes without selecting one of them, `connect()` rejects with `ERR_MQTT_TRANSPORT` and the socket closes before any MQTT byte is written. A broker that supports none of the offered protocols usually ends the handshake with its own alert, which rejects with Node's error. Without `ALPNProtocols`, or with an empty list, the client offers no protocol and connects to brokers with and without ALPN.

```ts
const client = await createTcpClient({
  host: 'broker.example',
  clientId: 'alpn-preview',
  tls: { ALPNProtocols: ['mqtt'], minVersion: 'TLSv1.3' },
}).connect();
```

The client waits for `secureConnect` before creating the MQTT CONNECT exchange. Its connection timeout covers the TLS handshake. Cancellation closes a pending attempt and preserves the caller's Error. A native failure selected before cancellation keeps its outcome through teardown. Factory calls still share one connection promise.

The established session uses the same parser, packet limits, publication and subscription budgets, QoS 1 ownership and native write reserve as plain TCP. The native write counter describes queued plaintext bytes. TLS records, kernel buffers and total process memory are outside that admission bound.

## Verification

A real TCP peer holds the TLS handshake open. The test observes the actual TLS socket after TCP connection and checks that no MQTT CONNECT is submitted. A controlled timer checks timeout cleanup, and another test injects a native failure followed by cancellation. Source faults for early MQTT, replaced failure and retained abort listeners fail their regressions.

A local TLS peer with a self-signed localhost certificate checks the new settings. It records the ALPN protocols the client offers, the protocol it selects, the negotiated TLS version and the bytes after the handshake. A peer without ALPN receives no MQTT bytes from a client that offered protocols, and a client without `ALPNProtocols` connects to peers with and without ALPN. Peers capped at TLSv1.2 accept or refuse clients according to `minVersion`. A wrong hostname and an unknown authority fail with ALPN settings and verification-disable fields supplied. Removing the ALPN check, the ALPN forwarding or the version forwarding fails these tests.

The installed tarball completes MQTT 5 exchanges over TLS and mutual TLS against Mosquitto. It rejects an unknown CA, a wrong hostname and a missing client certificate. The fixture supplies extra verification-disable settings to confirm that the adapter discards them. The same broker script retains WS/WSS and proxy checks.

The opening model checks authentication before MQTT, first failure and release of opening resources. It abstracts cryptography, byte contents, event-loop timing, native TLS buffers and MQTT acknowledgment processing.

TCP and TLS sockets disable Nagle buffering before opening completes. The [socket-delay experiment](baseline/native-socket-delay.md) records the local evidence and its limits.

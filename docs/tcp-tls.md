# MQTT over TCP with TLS

Pass a `tls` object to `createTcpClient` to authenticate the broker with Node's TLS client. An empty object uses the platform's trusted certificate authorities. TLS connections default to port 8883. Plain TCP defaults to 1883.

```ts
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'broker.example',
  clientId: 'secure-client',
  tls: {},
}).connect();

await client.publish('sensors/temperature', '21.5', { qos: 1 });
await client.disconnect();
```

`TcpTlsOptions` has these options of Node's TLS client with their native types. [Node TLS options](https://nodejs.org/api/tls.html#tlsconnectoptions-callback)

| Option | Use |
| --- | --- |
| `ca` | The certificate authorities to trust instead of the platform's |
| `cert`, `key` | The client certificate and its private key for mutual TLS |
| `pfx` | The client certificate and key as one PKCS#12 bundle |
| `passphrase` | Decrypts `key` or `pfx` |
| `crl` | Certificate revocation lists |
| `servername` | The name for SNI and for the certificate check. The default is the DNS host. An IP address sends no SNI by default. |
| `ALPNProtocols` | The application protocols to offer. See [ALPN](#alpn). |
| `minVersion`, `maxVersion` | The TLS versions to accept |
| `ciphers`, `sigalgs`, `ecdhCurve` | The cipher suites, signature algorithms and key exchange groups to offer |
| `secureContext` | A context from `tls.createSecureContext()`. Node then ignores the options above that build a context: the authorities, certificates, keys, revocation lists, versions and ciphers. |

The client always verifies the broker's certificate. Any other name in `tls`, such as `rejectUnauthorized` or `checkServerIdentity`, makes `connect()` reject with `ERR_MQTT_INVALID_ARGUMENT`. So does a `tls` that is not an object, such as `true`.

For `wss:`, pass the same `tls` object to `createWebSocketClient`. The URL selects TLS even when you omit `tls`. A TLS setting at the top level or a `tls` object on a plain `ws:` URL makes `connect()` reject with `ERR_MQTT_INVALID_ARGUMENT`. The WebSocket handshake uses HTTP/1.1. If you offer ALPN protocols, the server must select `http/1.1` before the client sends the upgrade request.

The WebSocket client verifies the certificate as well, unless you pass an `agent`. Node uses that agent's own options before the client's, so a custom agent must verify the server itself.

## Connect to an address

Write an IPv6 address without brackets in `host`, for example `::1`. A URL for `createWebSocketClient` needs them, as in `wss://[::1]:8084`. The certificate must list the address as an IP address in its subject alternative names. A certificate that only has the DNS name of the broker fails with `ERR_TLS_CERT_ALTNAME_INVALID`. For TCP or Node WebSocket, set `tls.servername` to that DNS name to check the certificate against it.

An address sends no SNI, because [RFC 6066 section 3](https://www.rfc-editor.org/rfc/rfc6066#section-3) allows only DNS names there. A broker that picks its certificate by server name can then use its default one or refuse the connection.

## Trust a private CA

Use a broker with an MQTT TLS listener. The [local echo configuration](running-the-sample.md) only accepts plain TCP and WebSocket. Obtain the public CA certificate in PEM format from the broker operator. Save it as `ca.pem` in your project. You do not need the CA private key.

Save this as `tls.mjs` beside `ca.pem`. Replace `broker.example` with a name on the server certificate. Set `port` if the broker uses a port other than 8883. Run `node tls.mjs` in that directory. A successful handshake and MQTT ping print `Broker answered the ping over TLS`.

```js
import { readFileSync } from 'node:fs';
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'broker.example',
  clientId: 'private-ca',
  tls: { ca: readFileSync('ca.pem') },
}).connect();

try {
  await client.ping();
} finally {
  await client.disconnect();
}
console.log('Broker answered the ping over TLS');
```

If Node cannot verify the issuer, check the CA file and the chain the broker sends. For `ERR_TLS_CERT_ALTNAME_INVALID`, check the host against the certificate's subject alternative names. Fix the trust or name and create a fresh factory. For Node WebSocket use `wss://` and pass `tls: { ca: readFileSync('ca.pem') }` alongside `url`. In a browser, configure trust in the browser or operating system.

## ALPN

A broker that shares port 443 with other protocols can require ALPN. Offer the protocol name the broker documents, for example `mqtt`:

```ts
import { createTcpClient } from 'durable-mqtt';

const factory = createTcpClient({
  host: 'broker.example',
  port: 443,
  clientId: 'alpn-client',
  tls: { ALPNProtocols: ['mqtt'] },
});
```

If the server selects none of the offered protocols, the attempt fails with `ERR_MQTT_TRANSPORT` and the message `TLS server selected none of the ALPN protocols`, and the client sends no CONNECT. A server can also refuse the handshake itself. Then `connect()` rejects with Node's TLS error.

## Connect through an HTTP proxy

`createWebSocketClient` takes a Node agent in `agent`. An HTTPS agent with `proxyEnv` opens a `wss:` connection through a proxy with the HTTP CONNECT method. Pass a private authority in `tls`, as without a proxy. An option that the agent sets itself wins over the one in `tls`.

```ts
import { Agent } from 'node:https';
import { createWebSocketClient } from 'durable-mqtt/ws';

const factory = createWebSocketClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'behind-proxy',
  agent: new Agent({ proxyEnv: { HTTPS_PROXY: 'http://proxy.example:3128' } }),
});
```

In a browser the proxy settings of the browser apply. `createTcpClient` has no proxy option.

## Connect through a SOCKS proxy

Node has no SOCKS client, so use a package for it. For WebSocket, pass an agent from [`socks-proxy-agent`](https://www.npmjs.com/package/socks-proxy-agent):

```js
import { createWebSocketClient } from 'durable-mqtt/ws';
import { SocksProxyAgent } from 'socks-proxy-agent';

const factory = createWebSocketClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'behind-socks',
  agent: new SocksProxyAgent('socks5h://proxy.example:1080'),
});
```

With `socks5h:` the proxy looks up the name of the broker, and with `socks5:` your machine does. The client checks the certificate of the broker in both cases.

For TCP, open the connection with [`socks`](https://www.npmjs.com/package/socks) and pass its socket to [the adapter for a Node stream](recipes/using-custom-transports.md).

On 2 January 2027 we connected both ways through a small SOCKS 5 proxy of our own, with `socks-proxy-agent` 10.1.1 and `socks` 2.8.11. WebSocket ran with and without TLS, and TCP ran without TLS. CI does not repeat this.

## Handshake and session

The client waits for `secureConnect` before creating the MQTT CONNECT exchange. Its connection timeout covers the TLS handshake. Cancellation closes a pending attempt and preserves the caller's Error. A native failure selected before cancellation keeps its outcome through teardown. Factory calls still share one connection promise.

TCP and TLS sockets send small packets without the delay of the Nagle algorithm. The [socket-delay experiment](../engineering/baseline/native-socket-delay.md) has the measurements.

The established session uses the same parser, packet limits, publication and subscription budgets, QoS 1 ownership and native write reserve as plain TCP. The native write counter describes queued plaintext bytes. TLS records, kernel buffers and total process memory are outside that admission bound.

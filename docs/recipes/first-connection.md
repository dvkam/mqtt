# First connection and recovery

Install the preview tarball in an ESM project. Start the local broker and run the TCP or browser echo from the README. The echo uses one client, one topic, and a five-second wait. [Install and echo examples](../../README.md#try-the-preview) · [Local broker](../running-the-sample.md)

## Read the result

After `connect()`, check `session.connection.clientId` for the accepted Client Identifier. After `const grant = await session.subscribe(topic)`, check `grant.grantedQos`. A broker can grant less than you requested. A successful `unsubscribe()` returns `reasonCode` 0 or 17. The latter means there was no subscription. See [broker acknowledgment results](../public-types.md#broker-acknowledgment-results).

The README TCP and browser echoes replace connection errors with a fixed message. To diagnose a refusal, import `isMqttError` from `durable-mqtt` on Node or `durable-mqtt/browser` in the browser. Change `.catch(() => {` to `.catch((error) => {` and add this check before the `throw`. Log only the fields you need. A URL, the broker's reason text and the full error can contain private information.

```js
if (isMqttError(error)) {
  console.error(error.code, error.reasonCode, error.fatal);
} else {
  console.error('Check the endpoint and transport settings.');
}
```

## Recover from a failure

| What happens | What to do |
| --- | --- |
| Importing `durable-mqtt/ws` fails with `ERR_MODULE_NOT_FOUND` for `ws` | Run `npm install ws` in the application directory. Use `durable-mqtt` for TCP and `durable-mqtt/browser` in a browser. |
| A WebSocket URL throws `SyntaxError` or the upgrade fails | Check the scheme, listener, path and port. Use `ws://127.0.0.1:18884/mqtt` with the local sample broker and an HTTP page. Use `wss://` on an HTTPS page. A native error can reach you without an MQTT code. |
| CONNECT fails with `ERR_MQTT_REFUSED` | Read `reasonCode`. Check the Client Identifier for `0x85`, credentials for `0x86` and access for `0x87`. Correct the options and create a fresh factory. |
| The attempt ends with `ERR_MQTT_TIMEOUT` | Check the listener and [deadlines](../deadlines.md) before opening another connection. |
| You cancel the connection | Pass an `AbortSignal` in the factory options. An Error used to abort the signal passes through unchanged. Use a fresh signal and factory to reconnect. |
| A browser option is unsupported | Check [BrowserClientOptions](../public-types.md#public-exports). The client rejects an option that it does not know, such as `ca`, with `ERR_MQTT_INVALID_ARGUMENT`. Configure browser trust and proxies outside the client. A shared filter gives `ERR_MQTT_INVALID_ARGUMENT`. Use an ordinary filter on the same session. |
| A publication fails with `ERR_MQTT_CAPACITY` and `fatal: false` | The client did not send it. [The message names the limit](../outgoing-admission.md#error-messages). If other publications filled the queue, wait for them to settle or use `wait: true` on a new call. A packet larger than the limit will never fit. Reduce its size or review the [limits](../outgoing-admission.md). |
| An admitted publication is interrupted | The broker may already have received it. Check the [uncertain publications](../reconnect.md#lost-publications) for QoS 1 and 2 and your application's record before sending again. QoS 0 has no broker acknowledgment. |

A session is one connection, and a factory opens one session. When the session ends, create a new factory or use the [reconnecting client](../reconnect.md). Repeated calls to the same factory's `connect()` return the original promise, including after rejection. A connection retry also needs a fresh underlying stream for a custom transport. [Browser options](../browser-client.md) · [Custom transport recipe](using-custom-transports.md) · [Publication admission](../outgoing-admission.md)

The packed recovery check confirms that capacity rejection happens before a write and that cancellation can interrupt a write after admission. [Packed recovery check](../../test/packed/first-connection-recovery.mjs) · [Public types](../public-types.md) · [Error codes](../errors.md)

This sample trace illustrates a successful exchange when you are reading without a broker. It is not a live connection.

```text
CONNECT accepted
SUBSCRIBE example/echo accepted
PUBLISH example/echo
DISCONNECT
Received an echo on example/echo
```

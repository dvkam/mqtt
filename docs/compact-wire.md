# Compact wire payloads

Import `durable-mqtt/compact` to pack multiple small publications into one MQTT PUBLISH frame and compress compressible payloads with `deflate-raw`. The module has no runtime dependency and uses no Node built-ins, so it works in Node, browsers, Cloudflare Workers and React Native.

## Why compact payloads save wire bytes

Each standalone MQTT 5 PUBLISH carries a fixed header, a topic name or alias, a property length and, at QoS 1 and QoS 2, two-byte packet identifiers and one or three acknowledgment packets. Packing multiple small messages for the same topic and QoS into one PUBLISH amortizes those MQTT headers and acknowledgments across the batch. Applying `deflate-raw` across the batch then removes repeated JSON keys, topic metadata and timestamps.

Every compact frame begins with a one-byte format tag:

- `0x00` marks a raw uncompressed body.
- `0x01` marks a `deflate-raw` compressed body.

When compression is enabled and a payload is at least `minBytes` (or `minCompressBytes`) bytes, `durable-mqtt/compact` compares the compressed length with the raw length and writes `0x01` only when the compressed body is strictly shorter. Short or incompressible payloads keep the `0x00` tag, so overhead never exceeds one byte.

The batch body encodes the item count as an MQTT variable byte integer, followed by each item's variable byte integer byte length and raw bytes.

## Batch and compress automatically

Use `createCompactPublisher` on the sender and `unpackMessages` on the receiver. Both work with a connected session or a reconnecting client, and preserve QoS 0, QoS 1 and QoS 2 semantics. At QoS 1 and QoS 2, every caller in a batch receives the broker's `PublishResult` or error, and the subscriber acknowledges the MQTT PUBLISH only after `handler` finishes every unpacked message in order.

```ts
import { createTcpClient } from 'durable-mqtt';
import { createCompactPublisher, unpackMessages } from 'durable-mqtt/compact';

const decoder = new TextDecoder();
const session = await createTcpClient({
  host: '127.0.0.1',
  port: 1883,
  clientId: 'compact-node-example',
  onMessage: unpackMessages(
    (message) => {
      console.log(message.topic, decoder.decode(message.payload));
    },
    { maxDecompressedBytes: 1_048_576 },
  ),
}).connect();

await session.subscribe('sites/campus-1/sensors/temp', { qos: 1 });
const publisher = createCompactPublisher(session, {
  maxItems: 32,
  maxBytes: 16_384,
  maxWaitMs: 10,
  compress: true,
});

await Promise.all([
  publisher.publish('sites/campus-1/sensors/temp', JSON.stringify({ temp: 21.4 }), { qos: 1 }),
  publisher.publish('sites/campus-1/sensors/temp', JSON.stringify({ temp: 21.5 }), { qos: 1 }),
]);
await publisher.close();
await session.disconnect();
```

In browsers and Cloudflare Workers, pair the same helpers with `createBrowserClient`:

```ts
import { createBrowserClient } from 'durable-mqtt/browser';
import { createCompactPublisher, unpackMessages } from 'durable-mqtt/compact';

const session = await createBrowserClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'compact-browser-example',
  onMessage: unpackMessages((message) => {
    console.log(message.topic, message.payload.byteLength);
  }),
}).connect();

const publisher = createCompactPublisher(session, { maxItems: 16, maxWaitMs: 20 });
await publisher.publish('telemetry/device-1', '{"ok":true}', { qos: 1 });
await publisher.close();
await session.disconnect();
```

## Sync batching and single-payload compression

Use `packBatch` and `unpackBatch` for synchronous binary batching without `CompressionStream` overhead, including on runtimes such as React Native where `CompressionStream` is absent. Use `compressPayload` and `decompressPayload` directly when you want smart `deflate-raw` compression with raw fallback on individual messages.

```ts
import { compressPayload, decompressPayload, packBatch, unpackBatch } from 'durable-mqtt/compact';

const batchBody = packBatch(['{"temp":21.4}', '{"temp":21.5}']);
const wireFrame = await compressPayload(batchBody, { minBytes: 64 });
const restoredBody = await decompressPayload(wireFrame, { maxDecompressedBytes: 65_536 });
const items = unpackBatch(restoredBody);
console.log(items.length);
```

## Options and limits

`createCompactPublisher` buffers publications per topic, QoS and `wait` flag. A bucket flushes as soon as it reaches `maxItems`, would exceed `maxBytes` or has waited `maxWaitMs`. Setting `maxWaitMs` to `0` flushes messages queued in the same turn on a microtask. Calling `flush()` flushes all buffered buckets and waits for in-flight batches to settle. Calling `close()` stops new publications with `ERR_MQTT_CLOSING`, flushes buffered buckets and waits for in-flight batches.

Cancelling an item's `AbortSignal` while it is still buffered removes only that item from its bucket and rejects only its promise. If every item in a bucket cancels before flushing, no MQTT PUBLISH is sent.

`decompressPayload` and `unpackMessages` enforce `maxDecompressedBytes` (default `1,048,576`) incrementally as chunks arrive from `DecompressionStream`, cancelling inflation and rejecting with `ERR_MQTT_RECEIVE_LIMIT` before a compression bomb can exhaust memory. Truncated, corrupt or unknown-tag frames reject with `ERR_MQTT_PROTOCOL`.

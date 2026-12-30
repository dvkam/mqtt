# Using a custom transport

Use `createTransportClient` when you already have a byte connection, such as a Node `Duplex` returned by a tunnel. The client handles MQTT framing and the session. Import from `durable-mqtt` for Buffer payloads or from `durable-mqtt/portable` for Uint8Array payloads.

This example adapts a connected `Duplex` in byte mode that emits `close` after the socket closes. Start the local broker, save the example as `duplex.ts`, and run `node duplex.ts` with Node 26 in the project where you installed the tarball. For an adapter that opens the socket in `open`, release it when `signal` aborts. [Local broker setup](../running-the-sample.md)

```ts
import type { Duplex } from 'node:stream';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import { createTransportClient, type ByteTransport } from 'durable-mqtt';

function useDuplex(stream: Duplex): ByteTransport {
  return {
    name: 'Duplex',
    async open(inbound, { timeoutMs }) {
      stream.on('data', inbound.bytes).on('end', inbound.end).on('error', inbound.fail);
      const closed = new Promise<void>((resolve) => {
        stream.once('close', () => {
          inbound.end();
          resolve();
        });
      });
      return Promise.resolve({
        get bufferedBytes() {
          return stream.writableLength;
        },
        async write(bytes) {
          return new Promise<void>((resolve, reject) => {
            stream.write(bytes, (error) => {
              if (error) reject(error);
              else resolve();
            });
          });
        },
        async close(force) {
          const timer = setTimeout(() => {
            stream.destroy();
          }, timeoutMs);
          try {
            if (force) stream.destroy();
            else stream.end();
            await closed;
          } finally {
            clearTimeout(timer);
          }
        },
      });
    },
  };
}

const socket = createConnection({
  host: process.env['MQTT_HOST'] ?? '127.0.0.1',
  port: Number(process.env['MQTT_PORT'] ?? 1883),
});
try {
  await once(socket, 'connect', { signal: AbortSignal.timeout(3000) });
  const session = await createTransportClient(useDuplex(socket), { clientId: 'duplex-example' }).connect();
  try {
    await session.publish('sensor/reading', '24.1', { qos: 1 });
  } finally {
    await session.disconnect();
  }
} finally {
  socket.destroy();
}
console.log('Broker acknowledged the sensor/reading publication');
```

A Node stream can already collect writes. For a transport that makes a costly native call on each write, return [`withJoinedWrites(writer)`](../byte-transport.md#join-writes) from `open`, as in the [React Native example](react-native.md#add-the-transport).

Use a new connection and a new factory for a retry. See [Public client types](../public-types.md#custom-transport-contract) for the transport contract and migration table. [`test/types/byte-transport.ts`](../../test/types/byte-transport.ts) compiles the same `useDuplex` adapter against the built declarations. [`test/packed/custom-transport.mjs`](../../test/packed/custom-transport.mjs) runs an equivalent JavaScript adapter against Mosquitto and checks an echoed publication.

## Test without a broker

Save this as `transport.test.mjs` in the project where you installed the tarball and run `node --test transport.test.mjs`. The writer decodes the client's packets and answers CONNECT with a successful CONNACK. A QoS 0 publication needs no reply. To test a handler, answer `subscribe` with `{ cmd: 'suback', messageId: packet.messageId, granted: [1] }` and then deliver `{ cmd: 'publish', topic, payload, qos: 1, messageId: 1 }` the same way. The client writes a `puback` after the handler fulfilled.

```js
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';
import { createTransportClient } from 'durable-mqtt/portable';

test('publish over an in-memory transport', async () => {
  const decoder = new PacketDecoder();
  const packets = [];
  let closed = false;
  const transport = {
    name: 'memory',
    async open(inbound) {
      return {
        bufferedBytes: 0,
        async write(bytes) {
          if (closed) throw new Error('Transport closed');
          for (const packet of decoder.push(bytes)) {
            packets.push(packet);
            if (packet.cmd === 'connect') {
              inbound.bytes(encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0 }));
            }
          }
        },
        async close() {
          closed = true;
        },
      };
    },
  };

  const session = await createTransportClient(transport, { clientId: 'memory-test' }).connect();
  try {
    await session.publish('sensor/reading', '24.1');
  } finally {
    await session.disconnect();
  }
  assert.deepEqual(packets.map((packet) => packet.cmd), ['connect', 'publish', 'disconnect']);
  assert.equal(packets[1].topic, 'sensor/reading');
  assert.equal(new TextDecoder().decode(packets[1].payload), '24.1');
  assert.ok(closed);
});
```

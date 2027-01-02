# Limits for received packets

Each client limits the size of a packet that it receives. The WebSocket clients also limit a WebSocket message. Both limits protect the process from a broker that announces or sends more than you expect.

| Option | Default | Accepted values | Clients |
| --- | --- | --- | --- |
| `maxPacketBytes` | 1,048,576 | Integers from 2 through 268,435,460 | All |
| `maxWebSocketMessageBytes` | Twice `maxPacketBytes` | Integers from 1 through 2,147,483,647 | WebSocket, browser |

```ts
import { createWebSocketClient } from 'durable-mqtt/ws';

const session = await createWebSocketClient({
  url: 'wss://broker.example/mqtt',
  clientId: 'camera-7',
  maxPacketBytes: 4 * 1024 * 1024,
}).connect();
await session.disconnect();
```

`maxPacketBytes` counts the whole MQTT packet with its header. An invalid value rejects `connect()` with `ERR_MQTT_INVALID_ARGUMENT` before the client opens a connection. The limits do not apply to packets that you send, and they do not bound the total memory. [Memory limits](memory-limits.md) lists every queue.

## Maximum Packet Size in CONNECT

When you set `maxPacketBytes`, the client also sends it as the CONNECT Maximum Packet Size. MQTT 5 then forbids the broker to send a larger packet (MQTT-3.1.2-24). The broker discards a larger publication for this client and continues as if it had sent it (MQTT-3.1.2-25). The connection stays open, and neither the client nor the publisher learns of the discarded publication. If the broker sends a larger packet anyway, the client attempts a DISCONNECT with reason code 0x95, Packet too large, and closes the connection.

The client does not send its default of 1 MiB, so the broker does not discard a publication because of it. A larger packet closes the connection without a DISCONNECT, and the error does not say which publication it was. At QoS 0 that publication is lost. At QoS 1 and QoS 2 the broker can send it again when the client resumes the session, and the connection ends again. Set `maxPacketBytes` to end that loop, either high enough for the publication or with the discard as the accepted outcome.

## Packets and WebSocket messages

One WebSocket message can hold several MQTT packets, and one packet can span several messages. The client checks the two limits separately, so the message limit can be smaller than the packet limit. The fragments of one WebSocket message count together. MQTT has no property for `maxWebSocketMessageBytes`, so the broker does not know that limit.

In Node, `ws` applies the limit while it puts the message together. In a browser the limit applies after the browser has put the message together and decompressed it. There it bounds the work of the client and not the memory of the browser.

## When a limit is exceeded

The session ends and pending calls reject with `ERR_MQTT_RECEIVE_LIMIT`. A [reconnecting client](reconnect.md#retries) connects again.

- **A packet that is too large.** The client rejects it as soon as its header announces too many bytes and does not wait for the body. Messages that arrived before it in the same chunk can reach their handler, but the ones that still wait for an earlier handler do not.
- **A WebSocket message that is too large.** The client reads none of it, also when it begins with valid packets. On Node, `cause` holds the error of `ws`.

A call can reject although its answer arrived just before the packet that ended the session. An example is `subscribe()` when SUBACK and the packet over the limit arrive together. A CONNACK that refuses the connection keeps its reason.

## Received payloads

On Node the clients from `durable-mqtt` and `durable-mqtt/ws` deliver a `Buffer`. Those from `durable-mqtt/portable` and `durable-mqtt/browser` deliver a `Uint8Array`, and so does `durable-mqtt` in React Native. Each payload belongs to you. You can change it or transfer its `ArrayBuffer` to a worker without an effect on other packets. The `ArrayBuffer` can also contain other fields of the same packet, so use `byteOffset` and `byteLength` of the payload.

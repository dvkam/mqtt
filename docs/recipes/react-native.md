# Connect from React Native

A React Native application uses the portable client over [react-native-nitro-websockets](https://github.com/margelo/react-native-nitro-fetch). `import ... from 'durable-mqtt'` gives it that client, because Metro selects the `react-native` condition of the package.

- **Packages.** Install the three below. They contain native code, so build the application again afterwards.
- **Broker.** It needs a WebSocket listener. In Mosquitto that is `protocol websockets`.
- **Tested.** We ran the code of this page in a release build on [one phone with Android 11](#what-we-checked). CI does not run React Native, and nobody has tried iOS.

```sh
npm install react-native-nitro-websockets react-native-nitro-modules react-native-nitro-text-decoder
```

The WebSocket that React Native brings cannot carry this client. It does not say how many bytes wait to leave, so `connect()` of `createBrowserClient` [rejects](../support.md#react-native).

## Add the transport

Save this as `webSocketTransport.ts`:

```ts
import { withJoinedWrites, type ByteTransport } from 'durable-mqtt';
import { NitroWebSocket } from 'react-native-nitro-websockets';

export function webSocketTransport(url: string): ByteTransport {
  return {
    name: 'React Native WebSocket',
    async open(inbound, { signal, timeoutMs }) {
      signal.throwIfAborted();
      const socket = new NitroWebSocket(url, 'mqtt');
      const opened = Promise.withResolvers<void>();
      const closed = Promise.withResolvers<void>();
      socket.onopen = opened.resolve;
      socket.onmessage = ({ binaryData }) => {
        if (binaryData) inbound.bytes(new Uint8Array(binaryData));
        else inbound.fail(new Error('MQTT needs binary WebSocket messages'));
      };
      socket.onerror = (message) => {
        const error = new Error(message);
        inbound.fail(error);
        opened.reject(error);
      };
      socket.onclose = ({ code }) => {
        const error = new Error(`The WebSocket closed with code ${code}`);
        inbound.end(error);
        opened.reject(error);
        closed.resolve();
      };
      signal.addEventListener('abort', () => opened.reject(signal.reason), { once: true });
      try {
        await opened.promise;
        signal.throwIfAborted();
        if (socket.protocol !== 'mqtt') throw new Error('The broker did not accept the WebSocket subprotocol mqtt');
      } catch (error) {
        socket.close();
        throw error;
      }
      return withJoinedWrites({
        get bufferedBytes() {
          return socket.bufferedAmount;
        },
        // Let send throw synchronously so withJoinedWrites stops the next group in this turn.
        write(bytes) {
          // A socket that is closing drops the bytes and reports nothing.
          if (socket.readyState !== 'OPEN') throw new Error('The WebSocket is closed');
          // `send` takes a whole buffer and copies it before it returns.
          socket.send(bytes.length === bytes.buffer.byteLength ? bytes.buffer : bytes.slice().buffer);
          return Promise.resolve();
        },
        async close(force) {
          // The module still sends the messages that wait, such as DISCONNECT.
          socket.close();
          if (force) return;
          const timer = setTimeout(closed.resolve, timeoutMs);
          await closed.promise;
          clearTimeout(timer);
        },
      });
    },
  };
}
```

[`withJoinedWrites`](../byte-transport.md#join-writes) sends up to eight chunks per native call so the broker can start work while the client prepares the rest. A repeated burst of 32 small packets takes four calls. Chunks over 8,192 bytes leave immediately. The wrapper hands the last group to the socket before closing, even on a forced close.

Two things differ from a browser:

- **An unknown host name fails late.** The module does not report a failed lookup, so the attempt ends only at `connectTimeoutMs`. A refused port fails at once.
- **`bufferedBytes` can miss one message.** On Android the module subtracts a message when it starts to write it. The [write budget](../native-write-reserve.md) can therefore be exceeded by the size of that message.

## Connect with TLS

Pass a `wss:` URL, such as `wss://broker.example/mqtt`. The module checks who issued the certificate, its dates and its host name. If a check fails, the attempt ends at once and the error contains the reason, such as `X509_V_ERR = 24: CA is not trusted`. The reconnecting client below then tries again, because the broker may get a new certificate.

**On Android a private certificate authority does not work.** The module trusts only [the list of authorities it contains](https://github.com/margelo/react-native-nitro-fetch/blob/main/packages/react-native-nitro-websockets/android/src/main/cpp/cacert.pem), which comes from Mozilla. It ignores the certificates of the system and the network security configuration of your application, and it has no option for another authority. Your broker therefore needs a certificate from a public authority. The list changes only when you update the module and build the application again.

## Connect, and check the connection when the application returns

```ts
import {
  createReconnectingClient,
  createTransportClient,
  type ByteClientOptions,
  type MessageHandler,
  type ReconnectingClient,
} from 'durable-mqtt';
import { AppState } from 'react-native';
import { webSocketTransport } from './webSocketTransport';

export function connect(url: string, clientId: string, onMessage: MessageHandler): ReconnectingClient {
  return createReconnectingClient(
    (options: ByteClientOptions) => createTransportClient(webSocketTransport(url), options),
    {
      clientId,
      // The broker keeps the session and its QoS 1 and QoS 2 messages for one day after the connection ends.
      sessionExpiryInterval: 86_400,
      connectTimeoutMs: 10_000,
      onMessage,
    },
    {
      resume: true,
      subscriptions: [{ topic: `phones/${clientId}/#`, qos: 1 }],
      // The client also retries after a wrong host name or an untrusted certificate, and only this event names the reason.
      onReconnect: (event) => {
        if (event.kind === 'retrying') console.warn('The connection failed', event.error);
      },
    },
  );
}

/** Returns a function that stops the checks. */
export function checkOnReturn(client: ReconnectingClient): () => void {
  const listener = AppState.addEventListener('change', (state) => {
    // While the client waits for its next attempt, `retryNow` starts it at once and returns true.
    if (state !== 'active' || client.retryNow() || client.status().state !== 'connected') return;
    // A ping without an answer ends the session.
    client
      .session()
      .then((session) => session.ping())
      .catch(() => client.retryNow());
  });
  return () => listener.remove();
}
```

A payload is a `Uint8Array`. Hermes has `TextDecoder`, but the types of React Native 0.89.1 do not declare it.

`watchPageLifecycle` checks the connection for a browser page. It needs `document`, so it does nothing in React Native.

## What happens in the background

On our phone React Native ran no timer while the application was in the background. It still ran the handlers of socket events. This has three effects:

- **The client sends no PINGREQ.** A broker closes a connection after one and a half times the Keep Alive without a packet ([MQTT-3.1.2-22](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). With the default `keepAlive` of 60 seconds that is 90 seconds. Incoming QoS 1 and QoS 2 messages keep the connection open, because the client answers them.
- **The client does not reconnect.** The next attempt starts when the application returns.
- **Your own timers stop too.** A message handler that waits for a timer finishes only after the return.

Messages at QoS 1 and QoS 2 wait at the broker if the session lasts longer than the absence. Set `sessionExpiryInterval` accordingly. Brokers also limit how many messages they keep. QoS 0 messages from the time without a connection are lost.

The session state of the client is in memory. If the system ends the application, unfinished publications are gone.

## Plain TCP

We do not recommend `react-native-tcp-socket` 6.4.5 on Android. Two threads stay behind for [each connection that opened](https://github.com/Rapsssito/react-native-tcp-socket/issues/203), and the application can crash when it [ends an attempt early](https://github.com/Rapsssito/react-native-tcp-socket/issues/181). An application that needs plain TCP can write a [byte transport](../byte-transport.md) over it with these limits in mind.

## Which entries work

| Entry | In React Native |
| --- | --- |
| `durable-mqtt`, `durable-mqtt/portable` | Work with a transport like the one above. Both names load the same client. |
| `durable-mqtt/request` | Needs `crypto.getRandomValues`, which React Native does not have. Install `react-native-get-random-values` and import it before you create a requester. Without it `createRequester` throws `ERR_MQTT_INVALID_ARGUMENT`. |
| `durable-mqtt/scram` | Needs `crypto.subtle` and `crypto.getRandomValues`, which React Native does not have. Without `crypto.subtle` `scram` throws `ERR_MQTT_INVALID_ARGUMENT`. If only `crypto.getRandomValues` is missing, every login fails with `ERR_MQTT_AUTHENTICATION` and a reconnecting client keeps trying. We have not tested a polyfill. |
| `durable-mqtt/auth`, `durable-mqtt/delivery`, `durable-mqtt/codec` | Load. We tested nothing else there. |
| `durable-mqtt/browser` | Loads, but `connect()` rejects. |
| `durable-mqtt/ws`, `durable-mqtt/outbox`, `durable-mqtt/session-file` | Not available, because they need Node. Metro names the import when it builds. |

## What we checked

We ran both examples without a change on 30 December 2026. The phone was a OnePlus 2 with Android 11, and the application a release build with React Native 0.89.1, Hermes and `react-native-nitro-websockets` 1.5.0. The broker was Mosquitto 2.0.22 on the same network. The outages used the transport and `checkOnReturn` with a reconnecting client of our own, with a `keepAlive` of 10 seconds. Both sides published one message per second at each QoS.

| Check | Result |
| --- | --- |
| Messages of 0, 5 and 200,000 bytes at each QoS, over `ws:` and over `wss:` | All arrived. |
| 30 QoS 0 messages directly before `disconnect()` | The broker received all of them and then DISCONNECT. |
| Certificate from an unknown authority, expired, or for another host name | Each attempt ended within 0.2 seconds with the reason. |
| Certificate from a private authority that Android trusts for this application | Refused. For the `wss:` row we therefore built the module once with our test authority added to its list. |
| 27 attempts that ended 0 to 64 ms after their start | No crash. |
| 180 connections that the peer closed during writes | No crash. The next write after the close rejected. |
| 100 connections one after another | 25 threads before and 26 afterwards. |
| 20 seconds of airplane mode | The client resumed the session 3 seconds after the end. No QoS 1 or QoS 2 message to the phone was lost. |
| 60 seconds in the background, with incoming messages | The connection stayed open and all messages arrived. |
| 60 seconds in the background, without incoming messages | The broker closed the connection after 16 seconds. The client resumed the session when the application returned. |
| 60 seconds in the idle mode of Android | The connection ended at once. The client resumed the session when the application returned, and every QoS 1 and QoS 2 message arrived. |

With the transport shown here, the broker again received all 30 messages before DISCONNECT. We repeated the 180 connection closures and the 20 seconds of airplane mode without losing a QoS 1 or QoS 2 message to the phone during the outage. We also wrote 150,000 bytes immediately before each kind of close. In both cases the pending writes completed and the writer rejected the next write. [The React Native comparison](../client-comparison.md#in-react-native) covers throughput, latency and memory.

We have not tested iOS, Expo, a debug build, a certificate from a public authority or an absence of more than a minute.

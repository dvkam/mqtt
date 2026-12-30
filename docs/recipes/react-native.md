# Connect from React Native

A React Native application uses the portable client over a native TCP socket. `import ... from 'durable-mqtt'` gives it that client, because Metro selects the `react-native` condition of the package. We ran the code of this page in a release build on [one Android phone](#what-we-checked). CI does not run React Native.

The WebSocket of React Native cannot carry this client. It does not say how many bytes wait to leave, so `connect()` of `createBrowserClient` [rejects](../support.md#react-native).

## Install

```sh
npm install react-native-tcp-socket
```

Build the application again afterwards, because [react-native-tcp-socket](https://github.com/Rapsssito/react-native-tcp-socket) contains native code. Use version 6.4.5 or later. Older versions pass a text instead of an `Error` to the `error` event. The client needs no polyfill for publishing and subscribing.

## Add the transport

Save this as `tcpTransport.ts`:

```ts
import type { ByteTransport } from 'durable-mqtt';
import TcpSocket from 'react-native-tcp-socket';

export function tcpTransport(host: string, port: number): ByteTransport {
  return {
    name: 'React Native TCP',
    async open(inbound, { signal, timeoutMs }) {
      signal.throwIfAborted();
      // On Android the module connects and closes on two threads for all sockets, so an attempt must not hold one for long.
      const socket = TcpSocket.createConnection({ host, port, connectTimeout: 10_000 }, () => {});
      const stopped = Promise.withResolvers<void>();
      const waiting = new Set<(error: Error) => void>();
      let failure: Error | undefined;
      // The module drops the callbacks of unfinished writes when the socket closes, so this rejects them.
      const stop = (error: Error) => {
        failure ??= error;
        for (const reject of waiting) reject(error);
        waiting.clear();
        stopped.resolve();
      };
      socket.on('data', (chunk) => {
        if (typeof chunk !== 'string') inbound.bytes(chunk);
      });
      // The module destroys the socket before this event. A host name that does not resolve brings no `close` event.
      socket.on('error', (error) => {
        inbound.fail(error);
        stop(error);
      });
      socket.on('close', () => {
        inbound.end();
        stop(new Error('The socket closed'));
      });
      try {
        await new Promise<void>((resolve, reject) => {
          waiting.add(reject);
          signal.addEventListener('abort', () => reject(signal.reason), { once: true });
          socket.on('connect', resolve);
        });
        signal.throwIfAborted();
      } catch (error) {
        // `destroy` before the native socket exists can crash the application on Android. This event proves that it exists.
        if (socket.pending) socket.on('connect', () => socket.destroy());
        else socket.destroy();
        throw error;
      }
      waiting.clear();
      socket.setNoDelay(true);

      let bufferedBytes = 0;
      let lastWrite = Promise.resolve();
      let wake = () => {};
      return {
        get bufferedBytes() {
          return bufferedBytes;
        },
        onDrain(listener) {
          wake = listener;
          return () => {
            wake = () => {};
          };
        },
        write(bytes) {
          if (failure) return Promise.reject(failure);
          const written = new Promise<void>((resolve, reject) => {
            bufferedBytes += bytes.length;
            waiting.add(reject);
            // The broker must not get a packet without the packets before it, so a failed write stops the later ones.
            const settle = (error?: Error) => {
              bufferedBytes -= bytes.length;
              if (error) stop(error);
              waiting.delete(reject);
              resolve();
              wake();
            };
            try {
              // The module copies the bytes before `write` returns, and calls back once the system took them.
              socket.write(bytes, undefined, settle);
            } catch (error) {
              settle(error instanceof Error ? error : new Error('The socket refused a write', { cause: error }));
            }
          });
          lastWrite = written.catch(() => {});
          return written;
        },
        async close(force) {
          failure ??= new Error('The transport is closed');
          if (force) {
            stop(failure);
            socket.destroy();
            return;
          }
          const timer = setTimeout(() => {
            stop(new Error('The socket did not close in time'));
            socket.destroy();
          }, timeoutMs);
          // On Android `end` closes the socket at once and can overtake a write, such as the one with DISCONNECT.
          await lastWrite;
          socket.end();
          await stopped.promise;
          clearTimeout(timer);
        },
      };
    },
  };
}
```

The module has two traps on Android that this code avoids. Keep the lines when you change it.

- `destroy()` ends the whole application with `No socket with id` if the native socket does not exist yet. This happened on our phone when we aborted a connection attempt at once.
- All sockets share two threads for connecting and closing. An attempt that hangs keeps one of them, and a second one would block every later connection. `connectTimeout` ends it after 10 seconds, also when your `connectTimeoutMs` is longer.

The connection has no encryption, so everyone on the network path can read the password and the messages. The module also has a `connectTLS` function. We have not tested it with this transport.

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
import { tcpTransport } from './tcpTransport';

export function connect(host: string, clientId: string, onMessage: MessageHandler): ReconnectingClient {
  return createReconnectingClient(
    (options: ByteClientOptions) => createTransportClient(tcpTransport(host, 1883), options),
    {
      clientId,
      // The broker keeps the session and its QoS 1 and QoS 2 messages for one day after the connection ends.
      sessionExpiryInterval: 86_400,
      connectTimeoutMs: 10_000,
      onMessage,
    },
    { resume: true, subscriptions: [{ topic: `phones/${clientId}/#`, qos: 1 }] },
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

## Which entries work

| Entry | In React Native |
| --- | --- |
| `durable-mqtt`, `durable-mqtt/portable` | Work with a transport like the one above. Both names load the same client. |
| `durable-mqtt/request` | Needs `crypto.getRandomValues`, which React Native does not have. Install `react-native-get-random-values` and import it before you create a requester. Without it `createRequester` throws `ERR_MQTT_INVALID_ARGUMENT`. |
| `durable-mqtt/scram` | Needs `crypto.subtle`, which React Native does not have. Without it `scram` throws `ERR_MQTT_INVALID_ARGUMENT`. We have not tested a polyfill. |
| `durable-mqtt/auth`, `durable-mqtt/delivery`, `durable-mqtt/codec` | Load. We tested nothing else there. |
| `durable-mqtt/browser` | Loads, but `connect()` rejects. |
| `durable-mqtt/ws`, `durable-mqtt/outbox`, `durable-mqtt/session-file` | Not available, because they need Node. Metro names the import when it builds. |

## What we checked

On 30 December 2026 we ran both examples in a release build on a OnePlus 2 with Android 11. It used React Native 0.89.1 with Hermes, react-native-tcp-socket 6.4.5 and Mosquitto 2.0.22 over Wi-Fi. Each outage below ran once, with a Keep Alive of 10 seconds.

- **Sessions.** Messages with 0, 5 and 200,000 bytes went both ways at QoS 0, 1 and 2.
- **Closing.** A host name that does not exist, a refused port and a host that does not answer reject the attempt. We aborted 20 attempts at once and more after 1 to 32 milliseconds. A normal close delivered all bytes that waited.
OUTAGES
[A test](../../test/react-native-transport.test.ts) in CI runs the transport against a stand-in for the module with the same behavior on Android.

Nobody has tried iOS, TLS, Expo, a debug build, hours in the background or an application that Android ended.

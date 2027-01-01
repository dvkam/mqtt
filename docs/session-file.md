# Resume a session after a process restart

On Node, open a session file once and pass it as `sessionState`. Use a separate file for each broker, tenant and Client Identifier. The client checks the identifier. It cannot tell which broker or account owns the file.

Start the [local broker](running-the-sample.md). Save this as `session.ts` in the project where you installed the tarball. Run `node session.ts` twice within an hour without restarting the broker. With a fresh file and broker, the first run prints `Session present false` and the second prints `Session present true`.

The worker keeps Node running until you close the file. Disconnect the client first. Here `finally` disconnects the session even if the publish fails, then `await using` closes the file.

```ts
import { createTcpClient } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

await using file = await openSessionFile('./sensor-7.db');
const session = await createTcpClient({
  host: 'localhost',
  clientId: 'sensor-7',
  sessionExpiryInterval: 3600,
  sessionState: file,
  onMessage(message) {
    console.log(message.topic, message.payload.toString());
  },
}).connect();

try {
  console.log('Session present', session.connection.sessionPresent);
  await session.publish('plant/7/temperature', '21', { qos: 2 });
} finally {
  await session.disconnect();
}
```

The example publishes a new reading on every run. When the broker resumes the session, the client continues the old exchanges before it sends that reading. A new call to `publish` always starts another publication, even with the same topic and payload.

Use a nonempty identifier and a positive Session Expiry Interval. Here the broker can keep the session for an hour after disconnect. It can change that interval in CONNACK. An expired session or a CONNACK with Session Present false starts a fresh session and clears the previous exchanges. `file.inFlight` lists the topic, Packet Identifier, QoS and [tag](publishing.md#name-a-message) of those publications, and not their payloads. A file cannot restore a session that the broker has lost, and the client then drops the unfinished publications. A [reconnecting client](reconnect.md#dropped-publications) hands them back in `dropped`, with the payload unless the broker already accepted the message at QoS 2. Keep your own copy of a message until its publish fulfills if you must be able to send it again. The [reliable service recipe](recipes/reliable-service.md) does that with an outbox.

## First connection and reset

The client defaults to `cleanStart: false` with a file, also with a new one. The first connection of a new file therefore fails with `ERR_MQTT_SESSION_MISSING` when the broker already holds a session under that identifier. `file.created` says only that this open created the local database.

Before the first CONNECT, the client records its Client Identifier. If the process dies before it accepts CONNACK, the next open reports that identifier in `file.firstConnectPending`. A different identifier cannot use the file. This record proves an attempt only. Session Present true still fails with `ERR_MQTT_SESSION_MISSING` when the file holds no established session. A successful CONNACK clears the record on disk. Both `firstConnectPending` and `created` describe the instant the file opened. The `clientId` and `inFlight` getters reflect the current state.

If no other session under this Client Identifier needs protection, use `createDurableClient`:

```ts
import { createTcpClient } from 'durable-mqtt';
import { createDurableClient, openSessionFile } from 'durable-mqtt/session-file';

const file = await openSessionFile('./pump-3-session.db');
const client = createDurableClient(
  createTcpClient,
  file,
  { host: 'localhost', clientId: 'pump-3', onMessage: (message) => console.log(message.topic) },
  { subscriptions: [{ topic: 'pump/3/command', qos: 1 }] },
);
```

It calls [`createReconnectingClient`](reconnect.md) with the four options that belong together:

| Option | Value |
| --- | --- |
| `sessionState` | The file |
| `cleanStart` | `file.clientId === undefined`, so the client asks for a clean session until the file holds one, even after a crash before the first CONNACK |
| `sessionExpiryInterval` | 86,400 seconds, which is one day, unless you set another |
| `resume` | true |

This discards any broker session the file does not hold, including its queued messages. All other options work as in `createReconnectingClient`. To start a new session although the file holds one, call `client.resetSession()` right after you create the client.

If you decide to discard the broker's session and its queued messages, make **one** connection with `cleanStart: true` using the same file and identifier. After that connection succeeds, remove the option. Leaving it in startup code would discard the session on every restart. Before writing this CONNECT for an established session the client records the reset. A crash between that commit and the write also leaves this mark, because a restart cannot tell whether the write started. A local refusal before the write clears the new mark when the client releases the file. If no answer comes back after the write, another connection with the default flag fails with `ERR_MQTT_INVALID_ARGUMENT`. Repeat the explicit reset. See [an unanswered Clean Start](connack-agreement.md#an-unanswered-clean-start).

For [automatic reconnects](reconnect.md#resuming-the-session), use `createDurableClient`, or pass the file in the factory options and set `resume: true` in the reconnect options. The client uses that file across attempts, and until it stops no other client can connect with it, also between two attempts. Your `create` function has to pass on the `sessionState` of the options it gets, because the file recognizes the client by it. After the first successful connection, later attempts send Clean Start false, including when you requested an initial reset. Call `await client.disconnect()` before leaving the scope of the file.

Use an [outbox](outbox.md#connect-the-sender) if the file must also hold offline publications and retry them after loss of the broker session. The two file layouts use different openers.

### Mosquitto forgets a session that began with Clean Start

Mosquitto writes a session to its own database only when the last connection of that session sent Clean Start false. If a new file connects with `cleanStart: true` and Mosquitto restarts before the client has reconnected, the session, its subscriptions and the messages it queued are gone, although the Session Expiry Interval has not passed. This is [Mosquitto issue 3759](https://github.com/eclipse-mosquitto/mosquitto/issues/3759). The issue names versions 2.0.14 to 2.1.2 with the built-in persistence, and we saw it in 2.0.22. The `persist-sqlite` plugin of version 2.1 does not have it.

Mosquitto keeps sessions through a restart only with `persistence true` or that plugin in its configuration. The [local test broker](running-the-sample.md) has neither. With the built-in persistence, one short connection before the real one avoids the loss, because the second CONNECT resumes the session with Clean Start false:

```ts
import { createReconnectingClient, createTcpClient, type TcpClientOptions } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

const file = await openSessionFile('./pump-3-session.db');
const options: TcpClientOptions = {
  host: '127.0.0.1',
  clientId: 'pump-3',
  sessionState: file,
  sessionExpiryInterval: 86_400,
  // The broker gets the acknowledgment when this returns, so do the work here.
  onMessage: (message) => console.log(message.topic, message.payload.toString()),
};
if (file.clientId === undefined) {
  const first = await createTcpClient({ ...options, cleanStart: true }).connect();
  await first.disconnect();
}
const client = createReconnectingClient(createTcpClient, options, {
  resume: true,
  subscriptions: [{ topic: 'pump/3/command', qos: 1 }],
});
```

The first `connect()` needs a reachable broker. Repeat it after a failure if the program can start during an outage. An [outbox](outbox.md) file works the same way.

## What survives

The file keeps outstanding QoS 1 and QoS 2 publications, their order, tags, Packet Identifiers and acknowledgment phase. It records the identifiers of incoming QoS 2 deliveries that await PUBREL and the highest QoS the broker may deliver. Supply `onMessage` or the [subscription handlers](subscription-handlers.md#after-a-process-restart) again before connecting. Subscription callbacks, unresolved promises, QoS 0 messages and publications still in the local queue live only in the process.

A file gives every filter the same Subscription Identifier in each process, so a message that the broker kept [finds its handler](subscription-handlers.md#after-a-process-restart) after a restart. The reconnecting client sends every configured subscription on its first connection after a restart, even with Session Present true. Only this process knows which subscriptions succeeded.

Before writing a QoS 1 or 2 SUBSCRIBE, the client commits the requested QoS. The broker can deliver before SUBACK. If the process stops after the commit, even before the write, the next process needs `onMessage` or a [named subscription handler](subscription-handlers.md#after-a-process-restart) to resume the session. Without either, `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before opening the transport. A QoS 0 subscription needs no commit.

A QoS 1 message can arrive again. For QoS 2 the client commits a successful delivery before sending PUBREC. If a process dies after your handler performs an external action and before that commit, the handler can run again. Use an application identifier and record it with the action when that matters.

The worker owns one SQLite connection in exclusive locking mode. Use a private directory on a local disk with hard links. Payloads, tags and properties are stored in plaintext. Keep the database and any `-wal`, `-shm` and `-journal` files together. Close the file before moving or backing it up. A crash during creation can leave a temporary `.mqtt-` directory.

## Errors and close

| Error                       | What to do                                                                                                                                                                                                |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ERR_MQTT_SESSION_IN_USE`   | Another opener holds the database. Wait for it to close or exit before opening again.                                                                                                                     |
| `ERR_MQTT_SESSION_STORE`    | Check the path and cause. Fix the space, permissions or storage problem before reopening. Preserve a damaged or unrecognized file and its recovery files for investigation.                               |
| `ERR_MQTT_SESSION_MISSING`  | Check the broker, tenant, file and identifier. Recover the right file, or explicitly reset the session. |
| `ERR_MQTT_SESSION_CONFLICT` | Restore the [broker limits or write budget](errors.md) needed by the stored exchanges.                                                                                                                    |
| `ERR_MQTT_INVALID_ARGUMENT` | Check the identifier, interval, handler and Clean Start requirements. Disconnect before closing the file.                                                                                                 |

A failed commit ends the connection that waits for it. A reconnecting client stops with reason `fatal` on a store error. A timeout alone does not say whether a commit finished. Close the file and reopen it to read what reached disk.

Without `await using`, call `await file.close()`. Closing while a connection uses the file or a reconnecting client holds it for resumption rejects and leaves the file open. Try again after disconnect. A connection attempt that was canceled by `disconnect()` or an abort can hold the file a moment longer, for example until a DNS lookup ends. `close()` waits for that. Don't await `close()` in the `open` function of a [custom transport](byte-transport.md), because the attempt cannot end before that function does. `disconnect()` does not wait for a running message handler. A QoS 2 handler that finishes after its connection ended is still recorded while the file is open. Wait for your handlers before you close the file. Otherwise the message arrives again after a restart. If such a late record cannot be saved, the next commit fails, and `close()` rejects with `ERR_MQTT_SESSION_STORE` after it released the file. Once closing starts, repeated calls return the same promise. It waits for requested commits and worker exit. A closed file cannot serve another connection.

## Bundling

Keep `durable-mqtt` and all of its entry points external in a Node bundle. Install the package alongside the application so Node can find the worker beside the module that opens it. The entry points must share the same copy of the package, which registers the session state. The browser has no file entry.

## Cost on one machine

On Linux with a SATA SSD, opening an empty file increased resident memory by a median of 18.5 MiB on Node 24.24.0 and 13.0 MiB on Node 26.13.0 over five fresh processes each. The Node 26 [commit benchmark](../test/bench/session-file.ts) measured 417 commits per second for one 150-byte publication per transaction and 299 for 32. For higher throughput, start a bounded group of publishes together and await `Promise.all` for the group. That lets the worker commit several exchanges together. Stay within the broker's Receive Maximum and the [publish limits](publishing.md).

QoS 0 publishes do not touch the file. A successful QoS 1 publish waits for the commit before PUBLISH. A successful QoS 2 publish also waits for a commit before PUBREL. After PUBACK or PUBCOMP, removal can share the next batch or wait for disconnect. A refusal needs its own durable removal before the call rejects. Publish rates include the round trip to the broker.

The [publish benchmark](../test/bench/session-file-publish.ts) used the packed client and a local Mosquitto over TCP on the same laptop with Node 26.13.0. It waited for all publishes in each group before starting the next one. These are median completed publishes per second from three runs of at least two seconds per case, after eight warmup groups, with 150-byte payloads.

| QoS | Publishes per group | In memory | In a file |
| --- | ------------------: | --------: | --------: |
| 1   |                   1 |    16,862 |       304 |
| 1   |                  32 |    40,180 |     6,924 |
| 2   |                   1 |     8,762 |       161 |
| 2   |                  32 |    22,916 |     2,558 |

To repeat the measurement, copy the script into a project with the tarball installed. With a broker on localhost, run `MQTT_PORT=1883 node session-file-publish.ts /var/tmp` on a local disk.

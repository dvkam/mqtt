# Inbound QoS 1 delivery

Set `onMessage` when creating a TCP, Node WebSocket, browser or custom transport client, and request QoS 1 with `subscribe(topic, { qos: 1 })`. The handler receives the messages of every QoS, and `message.qos` says which one it was. The broker can grant QoS 0, and a publisher can send at QoS 0, so expect both.

```ts
import { createTcpClient } from 'durable-mqtt';

const client = await createTcpClient({
  host: 'localhost',
  clientId: 'reader',
  async onMessage(message) {
    await saveReading(message.topic, message.payload);
  },
}).connect();

await client.subscribe('sensors/+/temperature', { qos: 1 });
```

Node handlers receive a `Buffer`. Browser handlers receive a `Uint8Array`. The message has the [flat message fields](public-types.md#received-message-fields). At QoS 1 and QoS 2 `messageId` is a number, and `dup` is true when the broker sent the message again. At QoS 0 `messageId` is absent and `dup` is false. `if (message.qos !== 0)` tells TypeScript that `messageId` is there.

## Flow control

The client sends a Receive Maximum in CONNECT, 16 by default. The broker sends up to that many publications before it waits for an acknowledgment. Set `receiveMaximum`, an integer from 1 to 65,535, to change it. The client sends PUBACK after the handler returns or fulfills. A handler has no time limit unless you set `handlerTimeoutMs`. The PUBACK write has the operation deadline. Control packets and QoS 0 messages can proceed while the handler waits, so `onMessage` can run for a QoS 0 message at that time. Incoming IDs are scoped to the broker-to-client direction, so an outgoing exchange may hold the same number. The broker can reuse an ID after PUBACK. The new delivery still reaches the handler when its DUP flag is set. [MQTT 5 sections 2.2.1, 3.1.2.11, 4.3.2, 4.6 and 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

A QoS 1 publication can arrive with successful CONNACK while the local CONNECT write is settling. The session keeps such publications, up to the Receive Maximum, and delivers them at activation. The handler can run before the connection promise resolves.

By default handlers on one connection run one at a time in arrival order at every Receive Maximum, and the PUBACKs leave in that order (MQTT-4.6.0-2). The publications behind the running handler wait in memory. A publication counts against the Receive Maximum until the client submits its PUBACK. The broker can receive a PUBACK and send another publication before the write settles in the client. At most `receiveMaximum` publications wait for a handler or for their PUBACK, 16 by default. Native framing and packet size limits apply separately.

When a [session resumes](reconnect.md#resuming-the-session), the handler can receive the same message again while its call on the previous connection still runs. Record a unique application identifier in the same transaction as the side effect. Apply the effect only if the transaction inserted the identifier.

In the [sleep tests](system-sleep.md#work-in-progress) the two calls overlapped only in the Electron renderer. In a separate Node test we cut the TCP connection and kept the first call waiting. The second call finished first with session state in memory, a session file and an outbox.

Messages that arrive together are acknowledged together. The next handler starts as soon as the one before it finished, and one write then carries the PUBACK of each finished message. This covers synchronous handlers and async handlers that settle within a few microtasks, for example after one or two `await`s of settled promises. An async handler that takes longer does not hold back the PUBACKs before it, and its own PUBACK leaves in a later write. After 2 ms of synchronous handlers the client writes what it has before it starts the next one. While such a write is pending, later PUBACKs wait for the next write. Set `receiveMaximum: 1` for one acknowledged message at a time. The [measurement](measurements.md#joined-acknowledgments) shows the effect.

### Choosing a Receive Maximum

The broker can send `receiveMaximum` QoS 1 messages per round trip. At 20 ms the default of 16 allows at most 800 messages per second, and a value of 1 at most 50, however fast the handler is. The [receive window measurement](measurements.md#inbound-receive-window) shows how the rate grows with the value.

Without a value in CONNECT, MQTT 5 section 3.1.2.11.3 makes the broker assume 65,535, and MQTT.js 5.18.1 and the HiveMQ MQTT client for Java use that value by default. The broker then sets the limit. Without configuration, Mosquitto 2.0.22 sends 20 messages to such a client, and it follows an explicit value above 20. EMQX takes the smaller of the client's value and its own limit, which is 32 without configuration. This client sends 16, so the memory for waiting messages has a bound that does not depend on the broker.

Change the value for these reasons.

- A larger value costs memory. The waiting publications can hold `receiveMaximum` times `maxPacketBytes`, which is 16 MiB for the default of 16 publications and the default packet limit of 1 MiB. Lower `maxPacketBytes` when the messages are small. The broker then [discards a larger publication](tcp-packet-input.md#maximum-packet-size-in-connect) for this client without a notice.
- Raising the Receive Maximum alone keeps one handler at a time. If each message waits for an independent operation, consider [parallel delivery](#parallel-delivery).
- After a connection loss, the broker sends each unacknowledged message of the session again. More messages can therefore arrive twice with a larger value. Set 1 to repeat at most one.
- `handlerTimeoutMs`, when you set it, covers one handler and does not include the time a publication waits. Without it, a handler that never settles holds back every later PUBACK and PUBREC, and nothing reports it. Set a limit when a handler calls something that can hang.

## Parallel delivery

Use `parallel(n)` when messages can be processed independently. For example, four writes to a database can overlap while the broker has up to eight messages outstanding. The [measurement with a 10 ms wait](measurements.md#parallel-delivery) shows how the handler limit and the receive window interact.

```ts
import { createTcpClient } from 'durable-mqtt';
import { parallel } from 'durable-mqtt/delivery';

const session = await createTcpClient({
  host: 'localhost',
  clientId: 'readings',
  receiveMaximum: 8,
  delivery: parallel(4),
  handlerTimeoutMs: 10_000,
}).connect();

await session.subscribe('readings/+', { qos: 1, onMessage: store });
```

All client factories accept `delivery`. You can reuse the policy across connections. Each connection has its own limit. `parallel(n)` requires an integer from 1 to 65,535 and throws `ERR_MQTT_INVALID_ARGUMENT` otherwise. If the count exceeds `receiveMaximum` (16 by default), `connect()` rejects with that code before opening the transport. Omitting `delivery` and setting `parallel(1)` both use the serial path, which runs one handler at a time.

The client starts work in arrival order. A message takes one place, including [all its matching handlers](subscription-handlers.md#several-handlers-for-one-message). QoS 1 and 2 share the limit. QoS 0 still calls its handlers immediately and has no acknowledgment. A duplicate waiting on a QoS 2 handler from an earlier connection takes a place too.

With a limit above one, a delivery frees its place when its handlers finish. If messages 2, 3 and 4 finish before message 1, later work can start while 1 runs. The client sends no acknowledgment for them until 1 succeeds. It then writes PUBACK and PUBREC in arrival order across both levels. PUBACKs that are ready together share one write. Each PUBREC waits until the write before it settles, and so does the PUBREC for a repeated PUBLISH. This preserves the order required separately for each level by [MQTT-4.6.0-2 and MQTT-4.6.0-3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html). It gives back receive credit on PUBACK or PUBCOMP submission. A slow first delivery can therefore fill the window. Pings and outbound exchanges can still proceed.

`handlerTimeoutMs` covers the work on a message. The wait for a place and the wait for earlier acknowledgments use none of that time. The write has its own `timeoutMs`, starting when its turn arrives. With a session file the client starts committing each QoS 2 success as soon as the handler finishes, even while an earlier handler runs. The commit has its own operation deadline. PUBREC waits for the record to become durable.

**Effects can finish out of order**, even on one topic. Keep the default if one update depends on another. Outside a disconnect drain a failure ends the connection without acknowledging that delivery or any later one. Work already started can still have effects. A resumed session can deliver unacknowledged messages again. Make effects safe to repeat and see [how the client remembers QoS 2 outcomes](qos2.md#handler-failures).

## Batches

`batch()` hands several messages to one call of your handler. Use it to store them in one transaction, because a database that syncs to disk for each message is the slowest part of many consumers. The [measurement with SQLite](measurements.md#batches) shows the difference.

This consumer keeps every reading across a crash of its process. The [session file](session-file.md) lets the broker send the unacknowledged messages again, and the primary key makes a repeated reading harmless.

```ts
import { DatabaseSync } from 'node:sqlite';
import { createTcpClient } from 'durable-mqtt';
import { batch, parallel } from 'durable-mqtt/delivery';
import { openSessionFile } from 'durable-mqtt/session-file';

const database = new DatabaseSync('readings.db');
database.exec('CREATE TABLE IF NOT EXISTS reading (id TEXT PRIMARY KEY, body TEXT)');
const insert = database.prepare('INSERT OR IGNORE INTO reading VALUES (?, ?)');

const session = await createTcpClient({
  host: 'localhost',
  clientId: 'readings',
  sessionState: await openSessionFile('readings-session.db'),
  sessionExpiryInterval: 86_400,
  receiveMaximum: 128,
  delivery: parallel(128),
  onMessage: batch({ maxItems: 64 }, (messages) => {
    database.exec('BEGIN');
    try {
      for (const { topic, payload } of messages) {
        // The device puts a number into each reading that never repeats.
        const { sequence } = JSON.parse(payload.toString());
        insert.run(topic + '/' + String(sequence), payload.toString());
      }
      database.exec('COMMIT');
    } catch (error) {
      database.exec('ROLLBACK');
      throw error;
    }
  }),
}).connect();

await session.subscribe('readings/+', { qos: 1 });
```

The client acknowledges the QoS 1 and QoS 2 messages of a batch only after the handler returned or its promise fulfilled. After a crash between the commit and the acknowledgment they can arrive a second time.

**Set `delivery` too.** `parallel(n)` lets `n` QoS 1 and QoS 2 messages wait in batches at once. The default of one delivery at a time gives each of these messages a batch of its own. With `n` and `receiveMaximum` at twice `maxItems`, the next batch can fill while one is being stored. The broker has its own limit for unacknowledged messages, such as `max_inflight_messages` in Mosquitto, which is 20 by default. It limits the QoS 1 and QoS 2 messages in a batch as well.

| Option | Default | Meaning |
| --- | --- | --- |
| `maxItems` | Required | The most messages in one batch, from 1 to 65,535 |
| `maxWaitMs` | 0 | How long the oldest message may wait for more. With 0 a batch takes what is there, and no message waits for a timer. |
| `maxWaitingItems` | 16,384, or `maxItems` when that is more | The most messages of every QoS that wait for their batch to start. One more ends the session with `ERR_MQTT_RECEIVE_LIMIT`. |

Start with `maxWaitMs` at 0. Messages that arrive while the handler runs go into the next batch, so batches grow with the load. A longer wait makes sense only when each call is expensive even at a low rate, for example an HTTP request.

One batch runs at a time. The batches and the messages in them keep the order in which the client called the handler. For QoS 1 and QoS 2 together that is the arrival order. After a resume there is one exception: a repeated QoS 2 message waits for its first delivery, and when that one fails, the client calls the handler again after messages that arrived later. `parallel(n)` with an ordinary handler does not promise that effects finish in order, and a batch does. QoS 0 messages can share a batch with the others. They skip the queue for `parallel(n)`, so one can get ahead of a QoS 1 message that still waits for its place. They have no acknowledgment, so only `maxWaitingItems` limits how many wait.

When the handler throws or rejects, the session ends as with [any handler](#failure-and-close). The waiting batches fail with the same error and do not run, and neither does a message that arrives before the session has ended. If another handler also takes the message, the session ends only after that one has finished too, and later messages can reach the batch before that.

- **Share or separate.** Each call of `batch()` creates one queue. If you pass its result to several subscriptions or clients, their messages share batches, and one failure ends every session that has a message waiting.
- **After a lost connection** the queue goes on, and the waiting messages still reach the handler. When the session resumes, the broker sends the unacknowledged ones again. The handler then gets a QoS 1 message twice. For a repeated QoS 2 message the client waits for the first delivery. If that succeeds, it does not call the handler again. If it fails, the client calls the handler again. A batch handler that both connections share refuses this call, because it still fails everything from that turn. The new connection then ends as well, and the message arrives once more on the next one. A QoS 0 message does not come back.
- **`disconnect()`** does not wait for a batch and does not cancel one, as for any other handler.
- **`handlerTimeoutMs`** covers a QoS 1 or QoS 2 message from its arrival in the batch until the batch is done, so it includes `maxWaitMs` and the time that the batch before it takes. The timeout ends the session, but it cannot stop your function. The next batch starts when that function settles.

## Failure and close

A [reconnecting client](reconnect.md#retries) retries when a handler throws or rejects, whatever the error. A failed QoS 1 or QoS 2 message can arrive again on resume. If one bad message always fails, each delivery ends another connection, and the messages behind it wait. [`limitFailures`](#a-message-that-always-fails) ends that.

A handler rejection, inbound deadline, or failed PUBACK write retires the connection and preserves its first failure. An excess publication triggers a bounded attempt to send DISCONNECT with reason 0x93 before forcing transport closure. The public error keeps code 0x93 if that report cannot be written. Calling `disconnect()` stops new deliveries. A handler that fulfills during the drain can still get PUBACK if its turn comes before DISCONNECT. Nothing follows DISCONNECT (MQTT-3.14.4-1). The client does not wait for a running handler, which may itself await `disconnect()`.

### A message that always fails

`limitFailures()` gives up on a message after a number of failures and acknowledges it. `onGiveUp` gets the message first, so you can store it for inspection.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { limitFailures } from 'durable-mqtt/delivery';

const client = createReconnectingClient(
  createTcpClient,
  {
    host: 'localhost',
    clientId: 'orders',
    sessionExpiryInterval: 86_400,
    onMessage: limitFailures<Buffer>(
      {
        maxFailures: 5,
        onGiveUp({ topic, payload }, error, failures) {
          console.error(`Gave up on a message from ${topic} after ${failures} failures`, error, payload.toString());
        },
      },
      async ({ payload }) => {
        const order = JSON.parse(payload.toString());
        console.log('Order', order.id);
      },
    ),
  },
  { resume: true, subscriptions: [{ topic: 'orders/new', qos: 1 }] },
);
```

Before the last allowed failure, a failure ends the session as without the function. The client connects again after the usual [delay](reconnect.md#retries), and the broker sends the message again. This gives a database that is down for a moment time to come back. Set `maxFailures` so that the delays together last longer than such an outage. Nobody acknowledges a message without your choice, so the function is not on by default.

- **`onGiveUp` decides.** The client acknowledges the message once `onGiveUp` returned or its promise fulfilled. If it throws or rejects, the session ends and the message stays with the broker. The next failure calls `onGiveUp` again.
- **The same message** arrives again with its Packet Identifier, the DUP flag, its topic and its payload. MQTT-4.4.0-1 requires the identifier, and MQTT-3.3.1-1 requires the flag. A message without DUP starts a new count. So does another payload, because a broker that lost its session can use the identifier for another message.
- **A retained message** is counted by its topic at every QoS, because the broker sends it as a new PUBLISH for each new subscription. A newer retained message on that topic continues the count until the handler succeeds once.
- **Cost.** To recognize a message, the function reads its payload once before each handler call. That takes about 2 ns per byte on an i7-7500U, so 2 µs for 1 KB and 2 ms for 1 MB. Retained messages and QoS 0 messages do not pay it.
- **QoS 0.** A message that is not retained does not come back, so its failures are not counted and `onGiveUp` is not called.
- **A lost connection can look like a failure.** If your handler publishes and the connection ends, its error counts too. Check `error` in `onGiveUp`, and throw it again to keep the message.
- **A handler that never settles** does not fail, also when `handlerTimeoutMs` ends the session. Give slow work its own timeout that rejects.
- **Use `resume` or a session file.** Without them the broker does not send a failed QoS 1 or QoS 2 message again, unless it is retained.
- **One call for each client and handler.** Packet Identifiers belong to one session, so two clients must not share the result.
- **Types.** In the `onMessage` option of `createReconnectingClient`, TypeScript gives both functions a `Uint8Array` payload. Write `limitFailures<Buffer>()` in Node to get `Buffer`.
- **Not around [`batch`](#batches).** `limitFailures` throws `ERR_MQTT_INVALID_ARGUMENT` for a handler that `batch` made. When a batch fails, the messages that wait for the next batch fail with it, so good messages would count as failed. Catch the error of a single message inside the batch handler instead. Do not hide a `batch` handler in a function of your own either, because the check cannot see it there.

The counts live in memory for 65,535 messages. A message takes a place while its handler runs and keeps it after a failure. A new message takes the place of the one that failed longest ago, also when the new one then succeeds. They start again when the process restarts. If more retained topics than that fail on each connection, none of them reaches `maxFailures`.

### Known limit

The client discards messages still waiting for a handler when the drain starts. It leaves them, new work and handlers that fail during the drain unanswered on this connection. A resumed QoS 2 duplicate can still need PUBREC for a delivery that already succeeded. It waits behind any earlier work that can still answer. Skipping an abandoned delivery releases no receive credit. The replies that do leave stay in arrival order. MQTT-4.5.0-2 requires acknowledgment regardless of whether the application processes a message, but sets no deadline. Acknowledging an unfinished delivery would lose the message. The broker can send it again when the session resumes.

`disconnect()` does not wait for a running handler, because the handler itself may call it. A message whose acknowledgment did not go out arrives again when the session resumes. To make that rare at a planned stop, wait for your handlers and then for one round trip, such as `session.ping()`. The application still has to accept a repeated message.

QoS 1 delivers at least once. The client keeps no record of inbound QoS 1 messages between connections. When a session resumes with `cleanStart: false`, the broker sends again, with DUP set, each message the client has not acknowledged, and the handler receives it again. The application owns durable or idempotent processing and should handle repeat delivery. [Resuming the session](reconnect.md#resuming-the-session) [QoS 2](qos2.md#receive-at-qos-2) describes delivery that happens once.

## A message without a handler

A QoS 1 or QoS 2 message can arrive that no handler takes. `subscribe()` at QoS 1 or QoS 2 needs a handler, so the message comes from one of these subscriptions.

- A subscription of this client that ended. The broker can still send messages that it had queued (MQTT 5 section 3.10.4).
- A subscription of an earlier process whose filter was not named in the [`handlers` of the session file](subscription-handlers.md#after-a-process-restart).
- A subscription of this client that has no handler of its own, on a later connection without `onMessage`. The client prevents this for QoS 1 and QoS 2 as [resumed sessions](#resumed-sessions) describes, and not for a subscription at QoS 0.
- A subscription that the broker assigned, or that another program made under the same Client Identifier.

MQTT-4.5.0-2 reads "The Client MUST acknowledge any Publish packet it receives according to the applicable QoS rules regardless of whether it elects to process the Application Message that it contains". The session goes on in both cases, and the client answers as follows.

| Message without a handler | Answer | Event for `onDiagnostic` |
| --- | --- | --- |
| QoS 1 | The client refuses it with PUBACK and reason code 0x83, Implementation specific error. MQTT 5 section 3.4.2.1 describes that code as "The PUBLISH is valid but the receiver is not willing to accept it." | `{ kind: 'refused', qos: 1 }` |
| QoS 2 | The client accepts it with PUBREC, finishes the exchange and drops the message. | `{ kind: 'dropped', qos: 2 }` |
| QoS 0 | The client drops the message. QoS 0 has no acknowledgment. | `{ kind: 'dropped', qos: 0 }` |

The message is lost for this client. MQTT-4.4.0-2 forbids the broker to send a refused one again, and an accepted one is finished. No answer in MQTT 5 makes a broker keep one message for later. Set `onMessage` to receive these messages. If you do not set it, set [`onDiagnostic`](recipes/using-logs-to-debug.md) to learn that messages were lost.

`onMessage` in the client options receives each message that no [subscription handler](subscription-handlers.md) takes. The option also decides what the client can subscribe to.

| `onMessage` in the client options | Highest QoS of `subscribe()` | A message that no subscription handler takes |
| --- | --- | --- |
| Set | 2 | Goes to `onMessage` |
| Absent | 2 with a subscription handler, otherwise 0 | QoS 1 is refused, and QoS 0 and QoS 2 are dropped |
| Neither a function nor undefined, such as `null` | None. `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. | |

The client reports one event for each message. The event has no topic, as diagnostics carry no packet contents. A message without a handler takes its turn among the handlers, so PUBACK and PUBREC packets still leave in arrival order.

The client does not refuse at QoS 2 because of [a bug in Mosquitto](https://github.com/eclipse-mosquitto/mosquitto/issues/3879) up to and including version 2.1.4. Section 4.9 of MQTT 5 has the broker free the place of a message in the Receive Maximum when a PUBREC with an error code arrives, and Mosquitto does not. After as many refused QoS 2 messages as the Receive Maximum, 16 by default, it would deliver no further QoS 1 or QoS 2 message on that connection. Mosquitto handles a refusal at QoS 1 correctly.

MQTT.js 5.18.1 acknowledges such a message with success, also when the application has no `message` listener. The publisher and the broker then cannot tell it from a message that was processed.

MQTT 5 section 3.3.4 calls for DISCONNECT with reason 0x9B for an unsolicited PUBLISH above the Maximum QoS in CONNACK. The client reports `ERR_MQTT_PROTOCOL` only when the message also exceeds the highest QoS granted to a subscription in this session or requested by a SUBSCRIBE still awaiting SUBACK. That upper bound survives an unsubscribe. The client cannot tell whether a particular message matched a subscription from the QoS alone.

### Before CONNACK

MQTT-3.2.0-1 reads "The Server MUST send a CONNACK with a 0x00 (Success) Reason Code before sending any Packet other than AUTH". A PUBLISH of any QoS, a PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK or PINGRESP that arrives before CONNACK ends the attempt, whatever handlers the client has. `connect()` rejects with `ERR_MQTT_PROTOCOL` and reason 0x82, and the error is a `ProtocolInputError`. After CONNECT the client tries to send DISCONNECT 0x82 and closes the transport without waiting for the write. A DISCONNECT before CONNACK ends the attempt with `ERR_MQTT_BROKER_DISCONNECT` and the broker's reason code. AUTH is a protocol error in every phase.

### Resumed sessions

A broker session that resumes still has its subscriptions, so the broker delivers at their granted QoS as soon as it sent CONNACK. The [session state](reconnect.md#resuming-the-session) keeps the handlers of the subscriptions. For the subscriptions without a handler of their own it records the highest QoS at which the broker can deliver. That is the highest QoS that a SUBACK granted or that a SUBSCRIBE without a SUBACK requested. When it is above 0, a connection with `cleanStart: false` and without `onMessage` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. A CONNACK with Session Present false resets the record. A connection with Clean Start true skips the check, because the broker then discards the subscriptions. An unsubscribe does not lower the record.

A [session file](session-file.md) does not say which subscriptions had a handler. After a restart one named handler is enough for the check, either in `handlers` or in the `subscriptions` of a reconnecting client. If you name only `alerts/#` and the earlier process also subscribed to `commands/#`, the client connects and refuses the QoS 1 messages of `commands/#`. Name every filter or set `onMessage`.

The client asks for the handler before it connects because a message that it refuses or drops does not come again.

Two kinds of subscription stay unknown to the state. One is made by another program under the same Client Identifier while the state holds the session. The other is assigned by the broker itself. When the client has [no handler](#a-message-without-a-handler) for a message of such a subscription, it refuses the message at QoS 1 and drops it at QoS 2. Give each program its own Client Identifier, and set `onMessage` when the broker assigns subscriptions.

## Verification

Fixed wire vectors cover CONNECT Receive Maximum, QoS 1 SUBSCRIBE and DISCONNECT 0x93. Scripted peers cover separate ID directions, opening delivery, held handlers and writes, overflow, failures and the graceful-close fence. `test/receive-maximum.test.ts` covers the option, the order of handlers and acknowledgments, the limit and the waiting publications at a close, for QoS 1, QoS 2 and both together. Packed Mosquitto fixtures verify that ping still succeeds with the first handler held, then confirm the second QoS 1 delivery after release. The DOM-only type fixture checks that the browser callback and subscription types compile without Node declarations. `test/unhandled-message.test.ts` covers `onMessage` at every QoS and refused messages. `test/inbound-acknowledgement.test.ts` covers a message without a handler over a scripted transport and over the TCP, Node WebSocket and browser clients. It also covers each packet before CONNACK and the granted QoS in the session state.

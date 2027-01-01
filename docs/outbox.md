# Store QoS 1 publications offline on Node

A gateway can save a reading while its modem is off. A successful `add` means the SQLite transaction committed. The file keeps the work across a process restart, even if the application never connected. Pass the open box to a client to send queued work. The outbox orders retained updates and deletions separately for each topic. A receipt says nothing about broker or subscriber delivery.

## Save a reading

```ts
import { openOutbox } from 'durable-mqtt/outbox';
import { DatabaseSync } from 'node:sqlite';

using outcomes = new DatabaseSync('./outcomes.db');
outcomes.exec('CREATE TABLE IF NOT EXISTS outcome (id TEXT PRIMARY KEY, result TEXT)');
const save = outcomes.prepare('INSERT OR IGNORE INTO outcome VALUES (?, ?)');
await using box = await openOutbox('./gateway.db', {
  onResults(results) {
    outcomes.exec('BEGIN');
    try {
      for (const result of results) save.run(result.id, JSON.stringify(result));
      outcomes.exec('COMMIT');
    } catch (error) {
      if (outcomes.isTransaction) outcomes.exec('ROLLBACK');
      throw error;
    }
  },
});

const receipt = await box.add('meter/7', '{"reading":812,"value":18}', {
  id: 'meter-7-812',
  contentType: 'application/json',
  messageExpiryInterval: 60,
});
console.log(receipt.id, await box.lookup(receipt.id), box.stats());
```

Open one file per broker cluster, tenant and Client Identifier. The directory must already exist and be private. Keep the database and SQLite recovery files together on a local disk. The worker takes an exclusive lock. A second opener can get `ERR_MQTT_SESSION_IN_USE`. An outbox has its own file format. Neither opener converts a [session file](session-file.md) to the other format. A storage error rejects affected calls with `ERR_MQTT_SESSION_STORE`. Preserve the file and inspect the cause before reopening. The data is plaintext. Process crash recovery assumes working storage.

## Connect the sender

Pass the open box as `sessionState`. Choose a stable, nonempty Client Identifier and a positive Session Expiry Interval. Supply any receive handlers as for a [session file](session-file.md#what-survives). The following example opens the saved file on a later run. It gives the sender up to 30 seconds before disconnecting. A remaining entry stays in the file.

```ts
import { createTcpClient } from 'durable-mqtt';
import { openOutbox } from 'durable-mqtt/outbox';

await using box = await openOutbox('./gateway.db', {
  onResults(results) {
    // This example chooses to discard results after logging them.
    for (const result of results) console.log(result.id, result.kind);
  },
});
const session = await createTcpClient({
  host: 'localhost',
  clientId: 'meter-7',
  sessionState: box,
  sessionExpiryInterval: 3600,
}).connect();
const signal = AbortSignal.timeout(30_000);
try {
  await box.drain({ signal });
} catch (error) {
  if (!signal.aborted || error !== signal.reason) throw error;
} finally {
  await session.disconnect();
}
```

A service that runs all the time uses `createDurableClient`. It reconnects, resumes the session in the file and sends what the outbox holds.

```ts
import { createTcpClient } from 'durable-mqtt';
import { createDurableClient, openOutbox } from 'durable-mqtt/outbox';

const box = await openOutbox('./gateway.db', {
  onResults: (results) => results.forEach(({ id, kind }) => console.log(id, kind)),
});
const client = createDurableClient(createTcpClient, box, { host: 'localhost', clientId: 'meter-7' });
await box.add('meter/7', '{"reading":813,"value":18}');
```

A new file starts a new session and discards one that the broker still has for this Client Identifier. [First connection and reset](session-file.md#first-connection-and-reset) lists the options that the function sets.

With [`createReconnectingClient`](reconnect.md#resuming-the-session) directly, use `resume: true` and forward the attempt options to the factory. The file belongs to that client through retry delays. It sends queued outbox entries after restoring subscriptions. A handler that runs before SUBACK can already publish through `currentSession()` or [respond](request-response.md). These direct replies do not enter the outbox. A factory that selects another session state cannot send from this box. A direct connection owns the file until its lease ends. Closing while a client owns it rejects with `ERR_MQTT_INVALID_ARGUMENT`. Disconnect first. After that, `close()` waits for a connection attempt that is still being canceled. Offline admission, expiry and result reporting continue after disconnect.

The outbox file is also the [session file](session-file.md) of its client. The same connection can subscribe, receive commands and [answer requests](request-response.md), and the broker queues QoS 1 messages for it while the process is down. Do not open a second file for that.

Each entry starts queued. Before sending, the worker commits a link between its sequence and an MQTT Packet Identifier. The outbox shares the broker's Receive Maximum, the client's pending publication limits and the native write budget with direct traffic. One waiting outbox entry can join the admission queue even when the public wait queue is full. Outbox publications use the full topic. Direct publishes can still use Topic Aliases. There is no ordering guarantee between `add` and `session.publish`.

The sender uses one ordered writer and can have several unacknowledged packets. If the broker answers an active resumed exchange before its replay reaches the writer, the client accepts the answer and skips that replay. If the broker resumes the session, the client finishes the stored exchanges in the original send order with their original Packet Identifiers and DUP set on PUBLISH. It waits for the available credit even when the new window is smaller. A conflicting packet size or Maximum QoS ends the attempt with `ERR_MQTT_SESSION_CONFLICT` and preserves the link. Restore compatible settings or explicitly [reset the session](session-file.md).

If the broker lost the session or the application reset it, the same transaction clears the links and returns live entries to the queue. An expired entry gets a result instead. A reset keeps the Client Identifier guard while work remains. Direct publications can appear in `dropped`. The outbox keeps its own entries and identifies them with `outboxId` in `inFlight`, `uncertain`, `resent` and the resumed `puback` event. A matching direct `tag` has no effect on an outbox entry.

A broker can process A and B, then lose the session before the sender saves either PUBACK. If B expires, the sender can publish A again. A subscriber can see A, B, A. Use `maxInFlight: 1` to wait for each durable settlement before sending the next outbox entry. Keep a business ID in each payload and deduplicate it where the application records the effect. QoS 1 can deliver duplicates even with a window of one.

## Publish retained state

Keep every retained change for a topic in the same outbox. A retained publication with an empty payload removes the broker's stored value. Each update and deletion has its own ID and outcome. They cannot overtake one another on that exact topic.

```ts
import { openOutbox } from 'durable-mqtt/outbox';

await using box = await openOutbox('./meter-state.db', {
  onResults(results) {
    for (const result of results) console.log(result.id, result.kind);
  },
});
await box.add('meter/7/state', 'online', { id: 'start-812', retain: true });
await box.add('meter/7/state', '', { id: 'remove-813', retain: true });
```

With a window of three, the outbox can send a retained update on `meter/7/state`, an ordinary reading on that same topic and a retained update on `meter/8/state` together. The deletion in the example waits until the first update has a committed result, even if the broker lost the session or the process restarted. A slow or failing `onResults` callback cannot delay that deletion. Topic names are case sensitive and use their original Unicode spelling.

A waiting entry can expire. An expired deletion leaves the broker's stored value alone. When the broker advertises Retain Available 0, each fresh retained update or deletion gets an `unsendable` result with reason `retain-unavailable`. If a resumed session must replay an earlier retained exchange, the connection instead fails with `ERR_MQTT_SESSION_CONFLICT` and the file keeps the exchange.

A direct retained `session.publish` can race an earlier offline update, even on a connection using this outbox. Another client, a Will or a restored backup can also change the broker's value. This ordering guarantee covers only one outbox. A refusal or expiry does not establish a new retained value.

## Choose an ID and a deadline

Supply a stable application ID when a producer could repeat a call. It must take 1 through 256 bytes of MQTT UTF-8 text. IDs are local, case sensitive and compared without Unicode normalization. An omitted ID gets a fresh UUID. If the process dies after the commit and before the receipt, a caller that generated its own ID can reconcile against `lookup(id)` and its saved results. A missing lookup alone proves nothing about an earlier commit. The entry may have been collected already.

The outbox captures the full topic, payload bytes, Correlation Data and ordered User Properties before `add` returns. It never detaches a caller's buffer. An identical retry of a live ID gets its original receipt and deadline. Text and the same UTF-8 bytes compare equal. A different input rejects with `ERR_MQTT_INVALID_ARGUMENT`. After a terminal decision an identical retry rejects with `OutboxSettledError` and its `result`, until collection commits. Use a fresh ID for a deliberate new publication. Collection removes the ID from the file. Keep any longer history in your own application.

`addedAt`, `expiresAt` and `finishedAt` are UTC milliseconds. The optional `messageExpiryInterval` is in seconds and starts at capture. Less than a whole second remaining means a fresh message expires. Zero immediately records an expired result. Omitting the interval keeps the work until a terminal decision. Offline expiry runs while the file is open and catches up on reopen. Set the system clock before adding entries with a deadline. A gateway without a clock battery can start in 1970 or at its last shutdown time. When network time moves the clock forward, all deadlines already passed expire together at the next expiry check. An unlimited entry has no such deadline. A clock that starts too far behind after a restart can extend a lifetime.

The sender recomputes whole seconds immediately before submission, including time spent waiting for storage, credit and the native writer. A fresh entry can expire up to a second early. A linked entry on a resumed session must finish its exchange even if its remaining interval reached zero. The resend carries one second in that case. Mosquitto 2.0.22 can keep a message with an interval of zero indefinitely. One second is the shortest positive interval and can still allow a late delivery. MQTT cannot recall a message already delivered. Put any hard application deadline in the payload and check it before acting.

## Handle results in pages

A PUBACK commits the result and releases the stored payload in the same transaction. An interrupted write alone leaves the exchange to recover. A result can arrive even if the native writer later fails. `priorDeliveryPossible` means an earlier attempt may already have reached the broker. It can be true after a crash just before the write.

| Result | Meaning |
| --- | --- |
| `accepted` | PUBACK was 0 or 16. Neither code proves a consumer stored the message. Code 16 means no matching subscribers. The broker dropped the message, unless it is retained, and the outbox does not send it again. |
| `refused` | The broker rejected the exchange. The result carries the PUBACK reason code. Make any new attempt with a new outbox ID. |
| `expired` | No fresh attempt could start before the deadline. |
| `unsendable` | The broker allows only QoS 0, disallows the requested retained publication, the packet exceeds its maximum size or the entry cannot fit an empty local budget. Other work continues. |

Code 16 on a topic that should always have a consumer usually means that the broker lost the consumer's session, for example in a restart. The outbox has deleted the payload by then. An application that must be able to send such a message again needs its own copy and adds it under a new ID when the consumer is back. That suits messages such as readings, which carry a sequence number or a time, because the message arrives after newer ones. Do not repeat a retained update this way. The broker has stored it despite code 16, and an old value would replace a newer one. A broker can also answer 0 without a subscriber, so only an answer from the consumer itself proves the delivery.

`onResults` receives a page of 1 through 64 committed results in original sequence order among available results. A single result is enough to start a page. The callback runs once at a time and never waits to fill a page. A still-live earlier entry does not block it. The callback can call `lookup` and `add`. Record the whole page in one application transaction, then return or fulfill. The worker deletes that exact page and selects the next in one transaction. Throw or reject to retry the same page after 1, 2, 4, 8, 16, 32 and then 60 seconds between attempts. A hung callback holds later results. Later results cannot join a page during backoff. Reporting restarts immediately on reopen and the page boundaries may change.

A crash after the callback's effect and before the deletion commits can repeat every result on that page. Make effects idempotent, as the example does with a unique ID. Closing cancels timers and flushes requested storage work. It does not await a running callback, which may call `close()` itself. A return after close cannot collect the page. The next opener may receive those results again. Repeated close and async disposal return the same promise. New operations during close reject with `ERR_MQTT_CLOSING`.

## Wait for space

Use `wait: true` to let a slow destination hold back the producer.

```ts
import { openOutbox } from 'durable-mqtt/outbox';

await using box = await openOutbox('./readings.db', {
  maxItems: 100,
  onResults(results) {
    for (const result of results) console.log(result.id, result.kind);
  },
});
await box.add('meter/7', '18', { id: 'reading-812', wait: true, signal: AbortSignal.timeout(5000) });
```

A new entry needs a staging slot and enough bytes for its packet, ID and metadata. With `wait: true` it also waits for room in the file. Only the oldest waiting call can take the next place. A smaller call cannot pass it. A new entry without `wait: true` rejects with `ERR_MQTT_CAPACITY` while a call waits. A call with `wait: true` still checks a supplied [ID](#choose-an-id-and-a-deadline) against stored input. An identical retry of a live entry needs no new storage. A result awaiting collection still holds a slot and its metadata bytes.

The outbox captures the packet before returning the promise. Waiting counts toward the Message Expiry Interval. An entry that cannot fit the staging limits or an empty file rejects without waiting. The [waiting limits](#bound-the-backlog) apply only when the call needs to queue. A waiting call has no durable record. A crash loses it. Closing the file rejects waiting calls with `ERR_MQTT_CLOSING` and finishes admitted storage requests.

An already aborted signal rejects the call with its reason. Aborting while waiting removes the call and rejects with the same reason. Once the outbox admits the call, the storage transaction decides its outcome. Do not wait inside `onResults` for space that only collecting that page can release.

## Wait for collection

`await box.drain({ signal })` includes the entries in the file and every addition requested before the call, including calls waiting for space. The wait ends when the worker collects their results after `onResults` succeeds. Later additions do not extend the boundary. An addition that rejects before insertion leaves no entry to collect. Check each receipt for admission and each result for the broker's answer.

An offline sender or a callback that keeps rejecting can hold the wait open. Pass `AbortSignal.timeout(ms)` to bound it. Aborting rejects the wait with the signal's reason. Closing rejects it with `ERR_MQTT_CLOSING`. A storage failure rejects it with `ERR_MQTT_SESSION_STORE`. Cancelling a drain leaves the work in the file. Never await a drain from `onResults`. That page needs the callback to return first. Call `box.drain()` before [disconnecting the sender](options.md#disconnect). The session does not wait for outbox collection.

## Forward messages between two brokers

Give the source a session file and the destination its own outbox. The producer must supply a unique, stable `event-id` User Property for each event. This works even for an empty retained deletion. Use the same ID only for a retry of the same event. Keep completed IDs outside the outbox because the source can retry after the worker collects a result.

This example stores every destination decision for review, including refusals. It forwards the topic, payload, retain flag and event ID at QoS 1. Run it with the source on port 1883 and the destination on port 1884. Stop it with Ctrl+C.

```ts
import { once } from 'node:events';
import { DatabaseSync } from 'node:sqlite';
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';
import { openOutbox, OutboxSettledError } from 'durable-mqtt/outbox';

using ledger = new DatabaseSync('./forwarded.db');
ledger.exec('CREATE TABLE IF NOT EXISTS done (id TEXT PRIMARY KEY, result TEXT)');
const save = ledger.prepare('INSERT OR IGNORE INTO done VALUES (?, ?)');
const done = ledger.prepare('SELECT 1 FROM done WHERE id=?');
await using box = await openOutbox('./destination.db', {
  maxItems: 1000,
  onResults(page) {
    ledger.exec('BEGIN');
    try {
      for (const result of page) save.run(result.id, JSON.stringify(result));
      ledger.exec('COMMIT');
    } catch (error) {
      if (ledger.isTransaction) ledger.exec('ROLLBACK');
      throw error;
    }
  },
});
await using file = await openSessionFile('./source.db');
const destination = createReconnectingClient(createTcpClient, {
  host: 'localhost', port: 1884, clientId: 'forward-out',
  sessionState: box, sessionExpiryInterval: 3600,
}, { resume: true });
const source = createReconnectingClient(createTcpClient, {
  host: 'localhost', port: 1883, clientId: 'forward-in',
  sessionState: file, sessionExpiryInterval: 3600, receiveMaximum: 1,
  async onMessage(message) {
    const id = message.userProperties?.find(([key]) => key === 'event-id')?.[1];
    if (!id) throw new Error('Missing event-id');
    if (done.get(id)) return;
    try {
      await box.add(message.topic, message.payload, {
        id, retain: message.retain, userProperties: [['event-id', id]], wait: true,
      });
    } catch (error) {
      if (!(error instanceof OutboxSettledError)) throw error;
    }
  },
}, {
  resume: true,
  subscriptions: [{ topic: 'meter/#', qos: 2, retainAsPublished: true, retainHandling: 1 }],
});
try {
  await once(process, 'SIGINT');
} finally {
  await source.disconnect();
  await destination.disconnect();
}
```

When the outbox fills, the receive handler waits. The source broker gets PUBACK or PUBREC only after durable admission or recognition of an earlier result. Receive Maximum 1 holds back the next QoS 1 or 2 message. If the process dies before admission, the source broker must resume the session to deliver the message again. A lost destination PUBACK can cause another delivery. Use the event ID to deduplicate effects there too.

The wait runs inside the handler. A [handler timeout](qos1-receive.md) ends the source session and cannot cancel the work. To limit the admission wait, pass a signal to `add` with a shorter deadline. Let the rejection leave the handler so the source gets no acknowledgment. A [reconnecting client](reconnect.md#retries) retries even for `ERR_MQTT_CAPACITY`. If a packet is too large to ever fit, save it elsewhere before letting the handler fulfill, or each delivery can end another connection. A real gateway needs a policy for invalid input and a retention period for completed IDs.

## Check recovery against a broker

The [gateway test](../test/packed/outbox-gateway.ts) runs a producer, a receiving application and a supervisor against the installed package on Mosquitto and EMQX. It withholds PUBACKs, interrupts both applications after their own database commits and recovers with and without the original broker session. A fresh subscriber checks the retained values before and after the interruption. The test compares receipts, outcomes and consumer effects by application ID. Duplicate deliveries and repeated result callbacks count separately.

The packed service and EMQX tests exercise session recovery on running brokers. The `packed-consumer` job also runs the [restart fixture](../test/packed/outbox-restart.ts) with a disposable Mosquitto container. It first preserves the broker database, then starts another broker with an empty directory. To reproduce the check from the repository root with Docker available, set `consumer` to a clean directory containing the installed tarball and run these commands.

```sh
bash test/packed/mosquitto-container.sh --pull
cp test/packed/outbox-gateway.ts "$consumer/"
timeout 120 node test/packed/outbox-restart.ts "$consumer/outbox-gateway.ts"
```

## Bound the backlog

| Option | Default | What it bounds |
| --- | ---: | --- |
| `maxItems` | 10,000 | All rows including uncollected results |
| `maxBytes` | 64 MiB | Charged bytes of committed rows |
| `maxEntryBytes` | 1 MiB | Full MQTT packet size of one new publication |
| `maxPendingAdds` | 64 | Concurrent additions awaiting capture or commit |
| `maxPendingBytes` | 4 MiB | Charged bytes of additions in progress |
| `maxWaitingAdds` | 1,024 | Calls waiting for admission |
| `maxWaitingBytes` | 4 MiB | Charged bytes of those calls |
| `maxInFlight` | 16 | Outbox exchanges, from 1 to 65,535 |

Use positive safe integers. A live row costs its full unaliased QoS 1 packet length, its UTF-8 ID length and 256 metadata bytes. A terminal row releases the packet charge. Physical SQLite files also include indexes, free space and the journal. The outbox allows 64 concurrent lookups and 64 concurrent drains. Up to 64 additional ID checks can identify retries when a call cannot queue. Exceeding a limit rejects with `ERR_MQTT_CAPACITY`. Reopening with tighter limits preserves existing work.

`stats()` combines the latest committed worker counts with local staging reservations. `waitingAdds` and `waitingBytes` cover calls waiting for admission. The snapshot can lag a commit whose reply is in transit. `oldestAddedAt` covers live work. `reporting` lists the selected IDs and retry time. The sender moves from `detached` to `connecting` and `ready`. A reconnecting client can be `waiting` between attempts. A storage error leaves the sender `failed`.

## Size the sender

Measure with the gateway's actual storage, broker and result handler. A wider window can hide network delay, but the client must still commit links, results and collection. More outstanding entries also mean more work can repeat after a crash.

In a local Mosquitto 2.0.22 run with 4,000 queued 100-byte payloads, the result handler received 682 results per second at the default window of 16, 872 at 64 and 893 at 256. At 16 the process used about 660 microseconds of CPU per message. Direct QoS 1 publishing with a session file and 16 concurrent calls completed 1,984 calls per second at about 454 microseconds of CPU each. The outbox timing began after admission and ended at the last callback, before final collection. The callback only counted results. These figures describe one run on a shared two-core machine.

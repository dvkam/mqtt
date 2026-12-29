# Store QoS 1 publications offline on Node

A gateway can save a reading while its modem is off. A successful `add` means the SQLite transaction committed. The file keeps the work across a process restart, even if the application never connected. Pass the open box to a client to send queued work. This preview rejects retained messages. A receipt says nothing about broker or subscriber delivery.

## Save a reading

```ts
import { openOutbox } from 'mqtt/outbox';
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
import { createTcpClient } from 'mqtt';
import { openOutbox } from 'mqtt/outbox';
import { setTimeout as delay } from 'node:timers/promises';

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
try {
  const end = Date.now() + 30_000;
  while (box.stats().bytes > 0 && Date.now() < end) await delay(50);
} finally {
  await session.disconnect();
}
```

With a [reconnecting client](reconnect.md#resuming-the-session), use `resume: true` and forward the attempt options to the factory. The file belongs to that client through retry delays. It sends queued outbox entries after restoring subscriptions. A handler that runs before SUBACK can already publish through `currentSession()` or [respond](request-response.md). These direct replies do not enter the outbox. A factory that selects another session state cannot send from this box. A direct connection owns the file until its lease ends. Closing while a client owns it rejects with `ERR_MQTT_INVALID_ARGUMENT`. Disconnect first. Offline admission, expiry and result reporting continue after disconnect.

Each entry starts queued. Before sending, the worker commits a link between its sequence and an MQTT Packet Identifier. The outbox shares the broker's Receive Maximum, the client's pending publication limits and the native write budget with direct traffic. One waiting outbox entry can join the admission queue even when the public wait queue is full. Outbox publications use the full topic. Direct publishes can still use Topic Aliases. There is no ordering guarantee between `add` and `session.publish`.

The sender uses one ordered writer and can have several unacknowledged packets. If the broker answers an active resumed exchange before its replay reaches the writer, the client accepts the answer and skips that replay. If the broker resumes the session, the client finishes the stored exchanges in the original send order with their original Packet Identifiers and DUP set on PUBLISH. It waits for the available credit even when the new window is smaller. A conflicting packet size or Maximum QoS ends the attempt with `ERR_MQTT_SESSION_CONFLICT` and preserves the link. Restore compatible settings or explicitly [reset the session](session-file.md).

If the broker lost the session or the application reset it, the same transaction clears the links and returns live entries to the queue. An expired entry gets a result instead. A reset keeps the Client Identifier guard while work remains. Direct publications can appear in `dropped`. The outbox keeps its own entries and identifies them with `outboxId` in `inFlight`, `uncertain`, `resent` and the resumed `puback` event. A matching direct `tag` has no effect on an outbox entry.

A broker can process A and B, then lose the session before the sender saves either PUBACK. If B expires, the sender can publish A again. A subscriber can see A, B, A. Use `maxInFlight: 1` to wait for each durable settlement before sending the next outbox entry. Keep a business ID in each payload and deduplicate it where the application records the effect. QoS 1 can deliver duplicates even with a window of one.

## Choose an ID and a deadline

Supply a stable application ID when a producer could repeat a call. It must take 1 through 256 bytes of MQTT UTF-8 text. IDs are local, case sensitive and compared without Unicode normalization. An omitted ID gets a fresh UUID. If the process dies after the commit and before the receipt, a caller that generated its own ID can reconcile against `lookup(id)` and its saved results. A missing lookup alone proves nothing about an earlier commit. The entry may have been collected already.

The outbox captures the full topic, payload bytes, Correlation Data and ordered User Properties before `add` returns. It never detaches a caller's buffer. An identical retry of a live ID gets its original receipt and deadline. Text and the same UTF-8 bytes compare equal. A different input rejects with `ERR_MQTT_INVALID_ARGUMENT`. After a terminal decision an identical retry rejects with `OutboxSettledError` and its `result`, until collection commits. Use a fresh ID for a deliberate new publication. Collection removes the ID from the file. Keep any longer history in your own application.

`addedAt`, `expiresAt` and `finishedAt` are UTC milliseconds. The optional `messageExpiryInterval` is in seconds and starts at capture. Less than a whole second remaining means a fresh message expires. Zero immediately records an expired result. Omitting the interval keeps the work until a terminal decision. Offline expiry runs while the file is open and catches up on reopen. Set the system clock before adding entries with a deadline. A gateway without a clock battery can start in 1970 or at its last shutdown time. When network time moves the clock forward, all deadlines already passed expire together at the next expiry check. An unlimited entry has no such deadline. A clock that starts too far behind after a restart can extend a lifetime.

The sender recomputes whole seconds immediately before submission, including time spent waiting for storage, credit and the native writer. A fresh entry can expire up to a second early. A linked entry on a resumed session must finish its exchange even if its remaining interval reached zero. The resend carries one second in that case. Mosquitto 2.0.22 can keep a message with an interval of zero indefinitely. One second is the shortest positive interval and can still allow a late delivery. MQTT cannot recall a message already delivered. Put any hard application deadline in the payload and check it before acting.

## Handle results in pages

A PUBACK commits the result and releases the stored payload in the same transaction. An interrupted write alone leaves the exchange to recover. A result can arrive even if the native writer later fails. `priorDeliveryPossible` means an earlier attempt may already have reached the broker. It can be true after a crash just before the write.

| Result | Meaning |
| --- | --- |
| `accepted` | PUBACK was 0 or 16. Code 16 means no matching subscribers. Neither code proves a consumer stored the message. |
| `refused` | The broker rejected the exchange. The result carries the PUBACK reason code. Make any new attempt with a new outbox ID. |
| `expired` | No fresh attempt could start before the deadline. |
| `unsendable` | The broker allows only QoS 0, the packet exceeds its maximum size or the entry cannot fit an empty local budget. Other work continues. |

`onResults` receives a page of 1 through 64 committed results in original sequence order among available results. A single result is enough to start a page. The callback runs once at a time and never waits to fill a page. A still-live earlier entry does not block it. The callback can call `lookup` and `add`. Record the whole page in one application transaction, then return or fulfill. The worker deletes that exact page and selects the next in one transaction. Throw or reject to retry the same page after 1, 2, 4, 8, 16, 32 and then 60 seconds between attempts. A hung callback holds later results. Later results cannot join a page during backoff. Reporting restarts immediately on reopen and the page boundaries may change.

A crash after the callback's effect and before the deletion commits can repeat every result on that page. Make effects idempotent, as the example does with a unique ID. Closing cancels timers and flushes requested storage work. It does not await a running callback, which may call `close()` itself. A return after close cannot collect the page. The next opener may receive those results again. Repeated close and async disposal return the same promise. New operations during close reject with `ERR_MQTT_CLOSING`.

## Bound the backlog

| Option | Default | What it bounds |
| --- | ---: | --- |
| `maxItems` | 10,000 | All rows including uncollected results |
| `maxBytes` | 64 MiB | Charged bytes of committed rows |
| `maxEntryBytes` | 1 MiB | Full MQTT packet size of one new publication |
| `maxPendingAdds` | 64 | Concurrent additions awaiting capture or commit |
| `maxPendingBytes` | 4 MiB | Charged bytes of additions in progress |
| `maxInFlight` | 16 | Outbox exchanges, from 1 to 65,535 |

Use positive safe integers. A live row costs its full unaliased QoS 1 packet length, its UTF-8 ID length and 256 metadata bytes. A terminal row releases the packet charge. Physical SQLite files also include indexes, free space and the journal. Limit simultaneous lookups to 64. Capacity pressure rejects with `ERR_MQTT_CAPACITY`. Slow the source and retry later. Reopening with tighter limits preserves existing work.

`stats()` combines the latest committed worker counts with local staging reservations. It can lag a commit whose reply is in transit. `oldestAddedAt` covers live work. `reporting` lists the selected IDs and retry time. The sender moves from `detached` to `connecting` and `ready`. A reconnecting client can be `waiting` between attempts. A storage error leaves the sender `failed`.

## Size the sender

Measure with the gateway's actual storage, broker and result handler. A wider window can hide network delay, but the client must still commit links, results and collection. More outstanding entries also mean more work can repeat after a crash.

In a local Mosquitto 2.0.22 run with 4,000 queued 100-byte payloads, the result handler received 682 results per second at the default window of 16, 872 at 64 and 893 at 256. At 16 the process used about 660 microseconds of CPU per message. Direct QoS 1 publishing with a session file and 16 concurrent calls completed 1,984 calls per second at about 454 microseconds of CPU each. The outbox timing began after admission and ended at the last callback, before final collection. The callback only counted results. These figures describe one run on a shared two-core machine.

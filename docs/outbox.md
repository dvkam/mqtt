# Store QoS 1 publications offline on Node

A gateway can save a reading while its modem is off. A successful `add` means the SQLite transaction committed. The file keeps the work across a process restart, even if the application never connected. **This storage preview has no network sender yet.** The client rejects the box as a connection's session state, and `add` rejects retained messages. A receipt says nothing about broker or subscriber delivery.

## Save a reading

```ts
import { openOutbox } from 'mqtt/outbox';
import { DatabaseSync } from 'node:sqlite';

using outcomes = new DatabaseSync('./outcomes.db');
outcomes.exec('CREATE TABLE IF NOT EXISTS outcome (id TEXT PRIMARY KEY, result TEXT)');
const save = outcomes.prepare('INSERT OR IGNORE INTO outcome VALUES (?, ?)');
await using box = await openOutbox('./gateway.db', {
  onResult(result) {
    save.run(result.id, JSON.stringify(result));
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

## Choose an ID and a deadline

Supply a stable application ID when a producer could repeat a call. It must take 1 through 256 bytes of MQTT UTF-8 text. IDs are local, case sensitive and compared without Unicode normalization. An omitted ID gets a fresh UUID. If the process dies after the commit and before the receipt, a caller that generated its own ID can reconcile against `lookup(id)` and its saved results. A missing lookup alone proves nothing about an earlier commit. The entry may have been collected already.

The outbox captures the full topic, payload bytes, Correlation Data and ordered User Properties before `add` returns. It never detaches a caller's buffer. An identical retry of a live ID gets its original receipt and deadline. Text and the same UTF-8 bytes compare equal. A different input rejects with `ERR_MQTT_INVALID_ARGUMENT`. After a terminal decision an identical retry rejects with `OutboxSettledError` and its `result`, until collection commits. Use a fresh ID for a deliberate new publication. Collection removes the ID from the file. Keep any longer history in your own application.

`addedAt`, `expiresAt` and `finishedAt` are UTC milliseconds. The optional `messageExpiryInterval` is in seconds and starts at capture. Less than a whole second remaining means a fresh message expires. Zero immediately records an expired result. Omitting the interval keeps the work until a terminal decision. Offline expiry runs while the file is open and catches up on reopen. A working system clock matters.

## Handle a result

`onResult` handles one committed result at a time in original sequence order among available results. A still-live earlier entry does not block it. In this preview only expiry produces a result. The callback can call `lookup` and `add`. Return or fulfill after recording the outcome. The worker then deletes that exact row. Throw or reject to retry after 1, 2, 4, 8, 16, 32 and then 60 seconds between attempts. A hung callback holds later results. Reporting restarts immediately on reopen.

A crash after the callback's effect and before the deletion commits repeats the result. Make effects idempotent, as the example does with a unique ID. Closing cancels timers and flushes requested storage work. It does not await a running callback, which may call `close()` itself. A return after close cannot collect the row. The next opener may receive that result again. Repeated close and async disposal return the same promise. New operations during close reject with `ERR_MQTT_CLOSING`.

## Bound the backlog

| Option | Default | What it bounds |
| --- | ---: | --- |
| `maxItems` | 10,000 | All rows including uncollected results |
| `maxBytes` | 64 MiB | Charged bytes of committed rows |
| `maxEntryBytes` | 1 MiB | Full MQTT packet size of one new publication |
| `maxPendingAdds` | 64 | Concurrent additions awaiting capture or commit |
| `maxPendingBytes` | 4 MiB | Charged bytes of additions in progress |
| `maxInFlight` | 16 | Reserved for the sender, from 1 to 65,535 |

Use positive safe integers. A live row costs its full unaliased QoS 1 packet length, its UTF-8 ID length and 256 metadata bytes. A terminal row releases the packet charge. Physical SQLite files also include indexes, free space and the journal. Limit simultaneous lookups to 64. Capacity pressure rejects with `ERR_MQTT_CAPACITY`. Slow the source and retry later. Reopening with tighter limits preserves existing work.

`stats()` combines the latest committed worker counts with local staging reservations. It can lag a commit whose reply is in transit. `oldestAddedAt` covers live work. `reporting` identifies the selected result and retry time. The sender is detached in this preview and becomes failed after a storage error.

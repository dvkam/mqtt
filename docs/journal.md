# Session journal

Status: not available yet. A session state that survives a process restart is [#14](https://github.com/dvkam/mqtt/issues/14). So far the repository holds two parts of it. The byte format of the journal and its recovery rules are in `src/journalFormat.ts`. The interface between the client and a store that makes its changes durable is in `src/sessionState.ts`, and the client waits for such a store where the section below says. No entry point exports either, nothing reads or writes a file yet, and no client option refers to a journal. Until the rest lands, the session state lives in memory. [Resuming the session](reconnect.md#resuming-the-session)

## The client and its store

The client keeps the session state behind an internal interface, `SessionBinding` in `src/sessionState.ts`. `createSessionState()` returns the state in memory. A store that survives a restart provides the same members and registers them with `registerSessionBinding`. The same rules hold for both, and `test/session-store-conformance.ts` states them as tests that any store has to pass.

### The lease

A connection claims the state before its transport opens and gets a lease. One lease exists at a time. The lease carries every step that changes the state, and each step is synchronous. A store that writes to a disk applies a step to a copy in memory and writes it later.

| Member | When the client calls it |
| --- | --- |
| `setCleanStartPending` | With true just before the transport takes a CONNECT with Clean Start true, and with false when a valid CONNACK refuses that CONNECT. |
| `resume` | After CONNACK, with the Session Present flag. It returns the stored exchanges or the error that ends the connection. |
| `record` | When a new QoS 1 or QoS 2 publication gets its Packet Identifier, before its first PUBLISH. |
| `settle` | When a PUBACK arrives. |
| `received` | When a PUBREC arrives. |
| `completed` | When a PUBCOMP arrives. |
| `forget` | When the write budget turned a new publication away before any byte of it left. |
| `inbound.begin`, `inbound.failed` | When the handler of an inbound QoS 2 message starts, and when it fails. A store writes nothing for them. |
| `inbound.delivered` | When that handler fulfilled. |
| `inbound.release` | When the PUBREL arrives. |
| `requested` | Before a SUBSCRIBE is written. Its QoS counts until `answered`. |
| `answered` | When the SUBACK arrives, or when the client refused the SUBSCRIBE before its write. |
| `granted` | When a SUBACK grants a QoS. |
| `commit` | Before each packet of the next table. A store that keeps nothing durable has no `commit`. |
| `release` | When the connection ended. |

If the state held a session and a Clean Start went unanswered, `release` leaves `requiresCleanStart()` true. The next connection must [start a new session](connack-agreement.md#an-unanswered-clean-start). A store that survives a restart will need to record that possibility before the CONNECT write. The in-memory state and the test store track it within one process. The journal format does not yet record it.

The lease has a session epoch. The epoch counts the broker sessions that the state has held. It goes up when a CONNACK with Session Present false replaces a session that the state held, and when a reconnecting client resets the state. A step through a lease of an earlier epoch changes nothing, and neither does a step through a lease that was released. Two exceptions follow from the client. A handler of an inbound QoS 2 message can settle after its connection ended, so `inbound.delivered` and `inbound.failed` still count, and the token of the delivery keeps them away from a later session. A SUBSCRIBE that the write budget refuses ends the connection before the client calls `answered`, so `granted` and `answered` count until the epoch changes.

### What waits for a commit

`commit()` returns undefined when every change is durable. Otherwise it returns a promise that fulfills once every change made before the call is durable. The client waits for it before it writes a packet that tells the broker something the state must not forget.

| Before the client writes | This is durable | Without the wait, a process that stops in between |
| --- | --- | --- |
| The first PUBLISH of a QoS 1 or QoS 2 publication | The publication with its Packet Identifier | Forgets a Packet Identifier that the broker holds. A new QoS 2 publication with that identifier gets PUBREC and is never delivered (MQTT-4.3.3-10). |
| PUBREL | That the PUBREC arrived | Sends the PUBLISH again after the broker released the message, which delivers it twice (MQTT-4.3.3-6). |
| PUBREC | That the handler fulfilled | Has no record of the delivery. When the PUBREC did not reach the broker, the broker sends the PUBLISH again and the handler runs a second time, so the window depends on the network. With the wait, only a stop between the handler's return and the commit runs the handler twice. |
| PUBCOMP | That the PUBREL arrived | Keeps a Packet Identifier that the broker has freed. The broker may give it to a new message (MQTT-4.3.3-12), which then gets PUBREC without a delivery. |
| Any packet after a CONNACK that started or adopted a session | The new session | Continues, after a restart, the session that the broker replaced. |
| SUBSCRIBE | Nothing yet. The client calls `requested` before the SUBSCRIBE and does not wait for its commit. That wait comes with a later pull request. | Forgets the requested QoS until a later commit made it durable. After such a restart, `connect()` with `cleanStart: false` checks the handlers against a QoS that is too low. A delivery at a QoS that the client has no handler for then ends the session with `ERR_MQTT_PROTOCOL` and reason 0x9B, as [Error codes](errors.md#a-publish-above-the-qos-of-the-handlers) describes. |

The client also waits before `publish()` rejects for a refusal by the broker or for a write budget error. The caller may publish the message again once it knows, and a restarted process must not send the stored copy as well (MQTT-4.4.0-2). `disconnect()` resolves once the last changes are durable. It waits for them after the DISCONNECT went out and the transport closed, and `onSessionEnd` has reported `disconnect` by then. When the store fails in that wait, `disconnect()` rejects with the error of the store, because the last changes are not durable and no other channel reports an error after the session ended. When the wait outlasts `timeoutMs`, `disconnect()` rejects with `ERR_MQTT_TIMEOUT`. In both cases the client writes nothing more and closes nothing again.

Nothing waits for the record of a PUBACK or a PUBCOMP. A process that stops before it is durable sends the PUBLISH again with DUP, which QoS 1 allows, or a PUBREL that the broker answers with PUBCOMP.

Four more rules for the wait:

- The PUBLISH packets of new publications leave in the order of their records, which is the order a resumed session sends them again in (MQTT-4.6.0-1). The PUBRELs leave in the order the PUBRECs arrived (MQTT-4.6.0-4), and the PUBRECs in the order of their PUBLISH packets (MQTT-4.6.0-3). A store may fulfill one wait and make the next change durable in the same turn, and `commit()` then returns undefined for the next one. So each wait before a first PUBLISH also waits for the wait of the PUBLISH before it, and each wait before a PUBREL for that of the PUBREL before it. PUBREC and PUBCOMP share one chain, so each wait before either also waits for the wait of the PUBREC or PUBCOMP before it. The receive slot alone does not order the PUBRECs, because a PUBLISH that the broker sends again for a delivery of an earlier connection gets its PUBREC without the slot. The client calls `commit()` in the turn of the change, so a change joins the batch that waits, and it calls `commit()` no more once the session ended.
- The operation timeout covers it. A commit that outlasts `timeoutMs` ends the session with `ERR_MQTT_TIMEOUT`, and the packet is not written. The record can still reach the disk, and the next connection then sends the publication.
- A commit that rejects ends the session with the error of the store. The client writes DISCONNECT with reason 0, so the broker keeps its session. When `disconnect()` already made its DISCONNECT due, the client writes no second one and closes the transport. A commit that rejects after the session ended changes nothing on the wire.
- A DISCONNECT that became due during the wait is the last packet (MQTT-3.14.4-1). The change stays stored for the next connection.

The state in memory has no `commit`. The waits sit in wrappers that the client installs only for a store with `commit`, so the message path of every other session is the code it was before the lease.

### What a store must get right

`test/session-store.test.ts` runs the suite against the state in memory and against a test store, `test/experiments/durable-session.ts`, which logs each change and makes it durable when the test says so or one loop turn later. `test/session-durable-order.test.ts` drives the public client with that store and checks each row of the table on the wire. Two mistakes of a store with a group commit are in the suite, each with a store that makes it:

- A batch that starts inside the first `commit()` of a loop turn holds one change, and every other change of that turn waits for a second write. The batch has to start one turn later.
- A `commit()` that starts the batch has to return the promise it took before the start. A store that returns what its variable holds afterwards returns undefined, the client takes that for "everything is durable", and the packet leaves before its record is on the disk.

## Segment format, version 1

A journal is a sequence of segment files. A segment has a generation, which is the number in its file name, and holds the session state of one client at one broker: the QoS 1 and QoS 2 publications that were written and not acknowledged, the QoS 2 publications that wait for PUBCOMP, and the Packet Identifiers of inbound QoS 2 publications that wait for PUBREL. [MQTT 5 section 4.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) lists these as the session state of a client.

All integers are big-endian. A text is a two-byte length and that many bytes of an MQTT UTF-8 string. No release has written version 1 to a disk yet, so the layout below can still change without a new version number.

### Prefix and nonce

A segment starts with 16 bytes.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 7 | The ASCII text `MQTTJNL` |
| 7 | 1 | The version, `1` |
| 8 | 8 | The nonce of the segment |

The nonce is eight bytes that the writer draws from a cryptographic random source for each new segment. Every frame repeats it. Bytes that carry another value are not a frame of the segment, whatever else they hold. The nonce is there because a file can hold frame-shaped bytes that the writer never wrote as frames:

- A publication payload is stored inside a frame. A party that supplies payloads can compute every field of a frame except the nonce.
- After a power loss, a file system that does not order data before metadata can leave blocks of a deleted file in the tail of a segment. Those blocks can hold frames of an older segment of this journal or of another journal.

### Frames

Frames follow the prefix. A frame is one commit batch. The writer syncs a frame to the disk before it writes the next one.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | The ASCII text `MQJF` |
| 4 | 4 | Length of the records in bytes |
| 8 | 4 | CRC-32 of every byte of the frame after this field, with the polynomial 0xEDB88320, as `crc32` of `node:zlib` computes it |
| 12 | 8 | The nonce of the segment |
| 20 | 4 | Batch number, which counts from 1 within the segment |
| 24 | 4 | Session epoch before the first record of the frame |
| 28 | 8 | Wall clock time of the write, in milliseconds since 1970 |
| 36 | | Records |

A frame can hold no record. A reader compares the nonce before it computes the CRC-32, so bytes that only look like a frame cost one comparison.

### Records

A record is one type byte, a four-byte length and a body of that length.

| Type | Record | Body | Meaning |
| ---: | --- | --- | --- |
| 1 | `segment` | Generation (8), process ID (4), uptime in seconds (4), epoch (4), established (1), next sequence number (8), then the texts host name, token, Client Identifier and broker name | First record of a snapshot only. The file the segment belongs to, the process that owns it, the identity of the session, its epoch and whether a CONNACK established it. |
| 2 | `publication` | Sequence number (8), then a PUBLISH packet | A stored QoS 1 or QoS 2 publication. After the snapshot, a writer appends it before the first write of the publication. |
| 3 | `acknowledged` | Packet Identifier (2) | A PUBACK, or a PUBREC of 0x80 or above, ended the publication |
| 4 | `received` | Packet Identifier (2) | A PUBREC below 0x80 arrived. The publication keeps its topic and waits for PUBCOMP. |
| 5 | `completed` | Packet Identifier (2) | A PUBCOMP ended the publication |
| 6 | `withdrawn` | Packet Identifier (2) | The publication was never written |
| 7 | `delivered` | Packet Identifier (2) | The handler of an inbound QoS 2 publication fulfilled |
| 8 | `released` | Packet Identifier (2) | The PUBREL of an inbound QoS 2 publication arrived |
| 9 | `releasing` | Packet Identifier (2), topic text | Snapshot only. A publication that waits for PUBCOMP. |
| 10 | `epoch` | Epoch (4), established (1) | The next session epoch starts. Everything stored is dropped, the facts return to 0 and the connection is forgotten. |
| 11 | `connected` | Session Expiry Interval (4) | A CONNACK established the session and opened a connection |
| 12 | `ended` | Time (8) | The connection was last known to be open at this time |
| 13 | `fact` | Highest requested QoS (1), highest granted QoS (1), subscriptions acknowledged (1) | Replaces the three values |
| 14 | `closed` | None | The writer closed the journal. No record follows. |

A flag is the byte 0 or 1. The epoch counts the broker sessions the client knew, and an `epoch` record carries the epoch before it plus one. At a CONNACK with Session Present 0 a writer appends `epoch` before `connected`. A sequence number names a publication for the life of the journal and gives the resend order (MQTT-4.6.0-1).

### The snapshot

The first frame of a segment has batch number 1 and is the snapshot. Its records come in this order.

1. The `segment` record. The frame carries the same epoch.
2. `connected`, when the epoch had a connection, and then `ended` unless that connection is open.
3. `fact`, unless the three values are 0.
4. One `publication` for each stored publication, in rising sequence order. The numbers have gaps where publications ended, and each is below the next sequence number of the `segment` record.
5. One `releasing` for each publication that waits for PUBCOMP, in the order the PUBRECs arrived.
6. One `delivered` for each stored inbound Packet Identifier.
7. `closed`, when the state is closed. A writer that closes a journal appends `closed` to its segment, so only a snapshot of a state that was read from a closed segment and not continued has it.

After the snapshot each record is one change, and a `publication` carries exactly the next sequence number. A reader accepts the records of a snapshot in any order that the rules for single records allow.

### The stored PUBLISH

A `publication` record holds the publication as an MQTT 5 PUBLISH packet of a first transmission, with its Packet Identifier, QoS 1 or 2, DUP 0 and the full topic name. A writer takes the packet from the client's encoder. That encoder writes the properties in this order: every User Property, Payload Format Indicator, Message Expiry Interval, Content Type, Response Topic, Correlation Data.

A reader decodes the packet with the client's decoder and refuses it unless all of these hold.

- It is a PUBLISH with QoS 1 or 2 and without DUP.
- It has no Topic Alias and no Subscription Identifier.
- A payload that the Payload Format Indicator marks as text is UTF-8, as the client requires of a caller's bytes.
- The client's encoder accepts the decoded publication, and the packet it writes for it has the same first byte, the same Remaining Length and the same length.

The order of the properties is free for a reader. An encoder that orders them differently in a later release therefore still reads a segment of today, and the format version does not change with the encoder. `test/journal-format.test.ts` holds a segment in hex with a publication that carries every property. A change that makes that segment unreadable fails the test.

The stored packet is a storage encoding. No connection writes its bytes. Recovery turns it into the publication value that the in-memory session state holds, with its topic, payload, properties and byte counts. The session resume code checks that value against the limits of the new connection, so one rule covers a publication from memory and one from a journal. A resumed session encodes the PUBLISH again with DUP set. When the broker's new Maximum Packet Size is smaller than the publication, or the broker no longer accepts the QoS or a retained message, the connection ends with `ERR_MQTT_SESSION_CONFLICT` and the publication stays stored. [Resuming the session](reconnect.md#resuming-the-session) has the table. A Topic Alias belongs to one network connection and the journal never stores it.

### Recovery

Recovery takes the bytes of a segment and its generation from the file name. It reads the nonce from the prefix and then the frames in order. The frames end at the first one that is short, fails its CRC-32, carries another nonce or does not have the next batch number.

| What recovery finds | Result |
| --- | --- |
| Every byte belongs to a valid frame | The state after the last frame |
| Bytes after the last valid frame, and among them no valid frame with the next batch number or a higher one | A torn tail. No commit covered those bytes, so recovery drops them and returns the state after the last valid frame. A valid frame with a lower batch number among them is a copy of an earlier frame and changes nothing. |
| A frame that is not valid, and at its place or after it a valid frame with that batch number or a higher one | Unreadable, reason `damaged`. A writer writes a frame only after it synced the one before, so the later frame proves that a commit covered the damaged bytes. |
| A prefix whose text or nonce is damaged, and a first frame that passes its checks with the nonce it carries | Unreadable, reason `damaged`, at offset 0 |
| A prefix whose text is damaged, and a first frame that does not pass those checks | Incomplete. The nonce is unknown, so no later bytes are taken for frames. |
| No valid frame at all | Incomplete. The writer stopped before the snapshot was written. |
| A snapshot whose `segment` record names another generation | Incomplete. The bytes are a segment, and not the one of this file name. |
| A version byte other than 1 after the prefix text | Unreadable, reason `version` |
| A record type this version does not know, a record whose body does not match its type, or a record that does not apply to the state before it | Unreadable, reason `record` |
| A frame whose epoch is not the epoch the frames before it lead to, or an `epoch` record that does not carry the next epoch | Unreadable, reason `epoch` |

The first frame is the only one that vouches for itself when the prefix is damaged. It starts at offset 16, where a writer puts no payload, and the prefix and its header are written together. Foreign bytes can still lie there, when a file system leaves a block of a deleted file at the start of a segment that was never written. If those bytes hold a frame with batch number 1 that passes its checks with the nonce it carries, the result is `damaged`. That is the loud result, and the journal below it is not touched.

A record applies only to the state it changes.

- `acknowledged` and `withdrawn` name a stored publication, and `received` a stored QoS 2 publication.
- `completed` names a publication that waits for PUBCOMP, and `released` a stored inbound identifier.
- `publication`, `releasing` and `delivered` carry an identifier that is not stored in their list. `publication` and `releasing` share one list of identifiers.
- `ended` follows an open connection and `connected` follows none.
- `segment` and `releasing` occur only in the snapshot, and nothing follows `closed`.

A writer appends one record for each change that took effect, so a record that fits none of these is a defect and not a tail to drop.

### What a storage layer must do

The module does no input or output. These rules are for the code that reads and writes the files. The recovery rules above rely on them.

- Draw a new nonce for every segment from a cryptographic random source, also for the segment that a compaction or a new writer starts. A nonce that two segments share lets the frames of one count in the other.
- Create each segment file with mode 0600, so that only the owner reads the nonce. On Windows a file mode does not restrict readers, and the access control list of the directory decides who can read the files.
- Draw the first generation of a new journal directory at random, for example a random multiple of 2^32. The next generation is one above the highest number among all segment files of the directory, incomplete ones included, and no number is ever created twice. A deleted and recreated directory then does not repeat a generation, so a whole older segment that a file system leaves at the start of a new file names another generation and reads as `incomplete`.
- Treat `incomplete` as "use the generation below". When no generation below can be read, the journal is new only if the file is no longer than the first write of a new journal, which is the prefix and the snapshot of an empty state. A longer file held more than that, so the journal is unreadable. Damage to the only frame of a segment and a lost first block both read as `incomplete`, and this rule keeps them from being taken for a fresh journal.
- Write a second frame, which can be empty, after a snapshot and before the generation below is deleted. Damage to the snapshot then reads as `damaged`.
- Keep the state in a mirror from `journalMirror` and apply each record to it before the record goes into a frame. The mirror runs the code that recovery runs and the value checks that `encodeFrame` runs, and it throws for a record that either would refuse. A record is written only when the mirror took it.
- Hand the mirror the publication as the caller gave it. `apply` keeps a copy of the payload and the Correlation Data, as `record` of the in-memory session state does, because the caller may reuse those bytes once the publish settles and a later snapshot still encodes them.
- The in-memory session state on `main` is more tolerant than the mirror in two places, so a storage layer cannot write a record for every call it sees. `inbound.release` reports an identifier as known when only a running handler held it, and that identifier was never `delivered`. `settle`, `completed` and `forget` ignore an identifier that is not stored.
- Start a snapshot for a new writer from `continuedJournalState`. It clears `closed`, and it ends a connection that the earlier writer left open at the time of the last frame. No writer appends to a segment that it recovered.

### Limits

- Damage inside the last frame of a segment, with nothing after it, looks like a torn tail. Recovery drops that frame. Telling the two apart would take a second sync for every commit.
- The nonce is in the file. A party that can read the segment file and also supplies payloads can plant frames that carry it. Such a party can make a torn tail of that segment read as `damaged`, so the journal does not open, and can make recovery slow, because each planted frame header then costs a CRC-32 over the bytes after it. A crafted tail of 4 MiB took a reviewer 114 seconds. That party cannot get a planted frame applied as a commit, because recovery never returns the state after a frame that follows a damaged one. It also cannot plant for the next segment, whose nonce does not exist yet. The file mode in the storage rules keeps other users of the machine from reading the nonce.
- The nonce does not tell a fresh segment from a whole older one. When a file system leaves the first block of a deleted segment at the start of a new file, the prefix, the nonce and the snapshot of the deleted segment agree with each other. The generation in the `segment` record catches it as long as no generation number is used twice, which the storage rules require, and the Client Identifier and broker name catch a segment of another session.
- A publication is encoded twice on its way into a segment. `apply` of the mirror encodes it to check it and keeps the payload of that packet as its copy, and `encodeFrame` encodes it again and copies the packet into the frame. The PUBLISH encoder has no way to write into a given buffer. The storage change measures the journaled publish and decides whether one encoding is worth a second code path.

### Size

A frame takes 36 bytes and each record 5 bytes more than its body, so a QoS 1 publication with a 9-byte topic and a 16-byte payload takes 5 + 8 + 32 = 45 bytes, and its PUBACK takes 7. A writer starts the next segment with a new snapshot once the current one is larger than 1 MiB and larger than four times its snapshot. It checks before each frame, so a segment is at most that threshold and one frame.

### Verification

`test/journal-format.test.ts` pins the bytes of a frame and of a whole segment and checks every row of the recovery table. `test/experiments/journal-segments.ts` writes segments byte by byte from this document, with a CRC-32 of its own, and keeps the state that each frame must lead to. It imports only types from the module, so the property tests compare the module with a second writer and a second model of the record meanings. One test also compares the module's encoder with that writer byte for byte.

The property tests use fixed seeds, and the default run takes about one second. It recovers every truncation of ten segments, flips one bit of every byte, appends zeros, noise and frames of another segment, and applies random damage. Some payloads in those segments hold planted frames and copies of the segment's own frames. No recovery may return a state that no commit made durable. A longer run flips every bit of every byte of as many segments as it is given:

    MQTT_TEST_JOURNAL_SEGMENTS=300 pnpm -s test test/journal-format.test.ts

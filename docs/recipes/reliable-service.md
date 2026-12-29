# Build a reliable service

This recipe combines the [session file](../session-file.md), the [reconnecting client](../reconnect.md) and a [Will](../will-message.md) in one Node program. The service sends temperature readings and takes commands. It keeps working through a lost connection, a restarted broker and a crash of its own process.

## The service

Start the [local broker](../running-the-sample.md). Save this as `service.mjs` in the project where you installed the tarball and run `node service.mjs`. Stop it with Ctrl+C.

```js
import { DatabaseSync } from 'node:sqlite';
import { createReconnectingClient, createTcpClient, isMqttError } from 'durable-mqtt';
import { openSessionFile } from 'durable-mqtt/session-file';

const status = 'plant/7/status';
const store = new DatabaseSync('./plant-7.db');
store.exec(`
  CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT, body TEXT, correlation BLOB);
  CREATE TABLE IF NOT EXISTS refused (id INTEGER PRIMARY KEY, topic TEXT, body TEXT, correlation BLOB, reason TEXT);
  CREATE TABLE IF NOT EXISTS commands (id TEXT PRIMARY KEY, answer TEXT);
  CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value REAL);
`);
const add = store.prepare('INSERT INTO outbox (topic, body, correlation) VALUES (?, ?, ?)');
const trim = store.prepare('DELETE FROM outbox WHERE id <= (SELECT max(id) FROM outbox) - 10000');
const oldest = store.prepare('SELECT * FROM outbox ORDER BY id LIMIT 1');
const remove = store.prepare('DELETE FROM outbox WHERE id = ?');
const keep = store.prepare('INSERT INTO refused VALUES (?, ?, ?, ?, ?)');
const earlier = store.prepare('SELECT answer FROM commands WHERE id = ?');
const finish = store.prepare('INSERT INTO commands (id, answer) VALUES (?, ?)');
const set = store.prepare('INSERT OR REPLACE INTO settings (name, value) VALUES (?, ?)');

function together(changes) {
  store.exec('BEGIN IMMEDIATE');
  try {
    changes();
    store.exec('COMMIT');
  } catch (error) {
    store.exec('ROLLBACK');
    throw error;
  }
}

let added = Promise.withResolvers();
function enqueue(topic, body, correlation = null) {
  add.run(topic, body, correlation);
  trim.run();
  added.resolve();
}

function parse(payload) {
  try {
    const command = JSON.parse(payload.toString());
    return typeof command?.id === 'string' && Number.isFinite(command.celsius) ? command : undefined;
  } catch {
    return undefined;
  }
}

// The effect, the record of the command and the answer reach the disk together, before the client sends PUBACK.
function onMessage(message) {
  const command = parse(message.payload);
  together(() => {
    let answer = command === undefined ? '{"ok":false}' : earlier.get(command.id)?.answer;
    if (answer === undefined) {
      set.run('target', command.celsius);
      answer = JSON.stringify({ ok: true, target: command.celsius });
      finish.run(command.id, answer);
    }
    if (message.responseTopic) enqueue(message.responseTopic, answer, message.correlationData ?? null);
  });
}

const file = await openSessionFile('./plant-7-session.db');
const client = createReconnectingClient(
  createTcpClient,
  {
    host: '127.0.0.1',
    port: 1883,
    clientId: 'plant-7',
    sessionState: file,
    cleanStart: file.clientId === undefined,
    sessionExpiryInterval: 86_400,
    connectTimeoutMs: 5000,
    will: { topic: status, payload: 'offline', qos: 1, retain: true },
    onMessage,
  },
  {
    resume: true,
    subscriptions: [{ topic: 'plant/7/command', qos: 1 }],
    onReconnect(event) {
      if (event.kind === 'connected') {
        const failed = event.subscriptions.find(({ error }) => error);
        if (failed) return fail('Subscription failed', failed.error);
        event.session
          .publish(status, 'online', { qos: 1, retain: true })
          .catch((error) => console.error('Status not published', error.message));
        console.log('Connected');
      }
      if (event.kind === 'retrying') console.log('Retrying after', event.error.message);
      if (event.kind === 'stopped' && event.reason !== 'disconnect') fail('Client stopped', event.error);
    },
  },
);

let stopping = false;
async function send() {
  while (!stopping) {
    // This rejects when the client stopped. The `stopped` event reports the reason.
    const session = await client.session().catch(() => undefined);
    if (session === undefined || stopping) return;
    // Read the entry after the wait, because the outbox can drop its oldest entries during an outage.
    const next = oldest.get();
    if (next === undefined) {
      added = Promise.withResolvers();
      await added.promise;
      continue;
    }
    try {
      const correlationData = next.correlation ?? undefined;
      await session.publish(next.topic, next.body, { qos: 1, wait: true, correlationData });
    } catch (error) {
      // The connection ended. The entry stays in the outbox and goes out again on the next connection.
      if (!isMqttError(error) || error.fatal) continue;
      console.error('Not accepted', next.topic, error.message);
      together(() => {
        keep.run(next.id, next.topic, next.body, next.correlation, `${error.code} ${error.reasonCode ?? ''}`);
        remove.run(next.id);
      });
      continue;
    }
    remove.run(next.id);
  }
}
const sending = send().catch((error) => fail('Sending failed', error));

const timer = setInterval(() => {
  const reading = { id: crypto.randomUUID(), celsius: 20 + Math.random() };
  enqueue('plant/7/temperature', JSON.stringify(reading));
}, 1000);

function fail(text, error) {
  console.error(text, error);
  process.exitCode = 1;
  void stop();
}

async function stop() {
  if (stopping) return;
  stopping = true;
  clearInterval(timer);
  added.resolve();
  // Reason 4 asks the broker to publish the Will, so the status says offline after a planned stop too.
  await client.disconnect({ reasonCode: 4 }).catch((error) => console.error('Disconnect failed', error.message));
  await sending;
  await file.close();
  store.close();
}
process.once('SIGINT', stop);
process.once('SIGTERM', stop);
```

## What each part is for

- **The outbox is a table of the service's own database.** Here one transaction saves a setting, records the command and queues its answer. The ready-made [`openOutbox`](../outbox.md) has a file of its own, so it cannot be part of that transaction. Use it when the messages stand alone, such as readings. It then replaces this table, the sending loop and the session file.
- **The outbox keeps every message until the broker accepted it.** A `publish()` that a lost connection interrupts rejects, and the broker may or may not have the message. The service publishes the same entry again. A consumer can therefore receive a reading twice and has to ignore an `id` that it already knows. The session file alone is not enough here, because the client drops its unfinished publications when the broker has lost the session.
- **A refused message is kept.** The broker can refuse a publication, for example because a quota is full or an access rule forbids the topic. Sending it again at once would repeat the refusal, so the service moves the entry to the table `refused` in one transaction and continues. Look at that table and decide what to send again. A row says that this attempt was refused. An earlier attempt that a lost connection interrupted may have reached the broker.
- **The outbox has a limit.** It drops the oldest entries above 10,000. Choose the number from your message rate and the longest outage you want to survive, and decide whether an old message or a new one is worth more.
- **The session file lets the broker queue commands while the service is down.** With `resume: true` and an expiry of one day, the broker delivers the commands that arrived during a restart. This needs a broker that kept the session, and a command that did not reach its own `messageExpiryInterval`. [Mosquitto forgets a new session](../session-file.md#mosquitto-forgets-a-session-that-began-with-clean-start) in a restart until the client has connected a second time. `cleanStart: file.clientId === undefined` starts a new session only while the file holds none.
- **A command has an `id`.** The broker sends a QoS 1 message again when the acknowledgment got lost. The handler looks up the `id` and repeats the answer without a second effect. This works because the effect is in the same database. For an effect outside of it, such as a relay, make the action safe to repeat.
- **The handler does not throw for a bad command.** A handler that fails ends the connection, and the broker would send the same message again on the next one. It throws only when the database fails.
- **The Will and the `connected` event keep one retained status.** The broker publishes `offline` when it loses the service, and each connection publishes `online`. When the broker refuses the subscription, the service stops with exit code 1, because it could not take commands.
- **`connectTimeoutMs` is 5 seconds.** On a link that drops every packet, one attempt otherwise takes up to 30 seconds.
- **`stop()` works during an outage.** `disconnect()` also ends a client that is waiting for its next attempt. It waits for an active publication for up to `timeoutMs`, 3 seconds by default. Unsent entries stay in the outbox for the next start.

The loop sends one message at a time, so its rate is at most one message for each round trip to the broker. To send faster, start a bounded group of publishes together, for example 16, and remove each entry when its own publish fulfilled.

## Send a command and wait for the answer

Save this as `request.mjs` and run `node request.mjs` while the service runs.

```js
import { createTcpClient } from 'durable-mqtt';

const id = crypto.randomUUID();
const replies = `operator/${id}/reply`;
const answer = Promise.withResolvers();
// The connection can fail before the code below waits for the answer.
answer.promise.catch(() => {});
const session = await createTcpClient({
  host: '127.0.0.1',
  port: 1883,
  clientId: `operator-${id}`,
  onMessage(message) {
    if (message.correlationData?.toString() === id) answer.resolve(message.payload.toString());
  },
  onSessionEnd: () => answer.reject(new Error('The connection ended before the answer')),
}).connect();
const timer = setTimeout(() => answer.reject(new Error('No answer in 5 seconds')), 5000);
try {
  await session.subscribe(replies, { qos: 1 });
  const { reasonCode } = await session.publish('plant/7/command', JSON.stringify({ id, celsius: 21 }), {
    qos: 1,
    responseTopic: replies,
    correlationData: Buffer.from(id),
    messageExpiryInterval: 5,
  });
  if (reasonCode === 0x10) throw new Error('No service subscribed to the command');
  console.log('Answer', await answer.promise);
} finally {
  clearTimeout(timer);
  await session.disconnect();
}
```

It prints this line.

```text
Answer {"ok":true,"target":21}
```

A missing answer does not mean that the command had no effect. The service may have performed it before the connection failed, or it may still perform a command that the broker delivered in the last moment before `messageExpiryInterval` passed. To try again, send the same `id`.

[Error codes](../errors.md) · [Memory limits](../memory-limits.md) · [The check that runs both programs](../../test/packed/reliable-service-check.ts)

# Reconnecting

Each client factory opens one session. `createReconnectingClient` keeps a connection by building a fresh factory for each attempt. It starts the first attempt by itself, so there is no `connect()` to call. It is exported from `durable-mqtt`, `durable-mqtt/browser` and `durable-mqtt/portable`.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(
  createTcpClient,
  { host: 'broker.example', clientId: 'reconnect-tcp', onMessage: (message) => console.log(message.topic) },
  {
    subscriptions: [{ topic: 'commands/sensor-7/#', qos: 0 }],
    onReconnect(event) {
      if (event.kind === 'connected' && event.previous?.kind === 'error') {
        for (const lost of event.previous.uncertain ?? []) console.warn('Outcome unknown', lost.topic, lost.messageId);
      }
    },
  },
);

const session = await client.session();
await session.publish('telemetry/sensor-7', '21.5');
await client.disconnect();
```

Each entry of `subscriptions` can have an `onMessage` [handler of its own](subscription-handlers.md#handlers-and-reconnecting).

The first argument can be `createTcpClient`, `createWebSocketClient`, `createBrowserClient` or a custom factory. For a custom transport, annotate the factory parameter with `ByteClientOptions` so TypeScript can infer the message type of an inline handler.

```ts
import { createReconnectingClient, createTransportClient, type ByteClientOptions, type ByteTransport } from 'durable-mqtt/portable';

declare const transport: ByteTransport;
const client = createReconnectingClient(
  (options: ByteClientOptions) => createTransportClient(transport, options),
  {
    clientId: 'reconnect-transport',
    onMessage(message) {
      console.log(message.topic, message.payload.at(0));
    },
  },
  { subscriptions: [{ topic: 'commands/sensor-7/#', qos: 1 }] },
);
```

TypeScript keeps the exact values of an inline `will` and `tls`, such as `qos: 1`, so that they compile as in a call of the factory. If your own factory function changes these values or compares them with others, annotate its parameter in the same way.

The client passes the options to the factory on every attempt. It replaces `onSessionEnd` and `signal` with its own. It calls the `onSessionEnd` you set after it has handled each session end. Each attempt receives `AbortSignal.any` of the `signal` you set and the client's own signal. An invalid value or an unknown name in the reconnect options makes `createReconnectingClient` itself throw `ERR_MQTT_INVALID_ARGUMENT`.

A custom factory must accept the values that the client supplies on each attempt. For example, take an ordinary `AbortSignal` even if your original signal has extra fields. With `resume`, the client can also replace `clientId`, `cleanStart` and `sessionState`. A factory that requires `cleanStart: true` cannot resume a session.

The options can hold fields of your own for a custom factory. Take them out before you call a built-in factory, because it [rejects an unknown name](options.md).

## Fresh credentials for each attempt

A token or a signed URL can expire while the client waits for the network. Return a promise from `create` to fetch a new one before each connection. By default a refused login stops the client with reason `refused`. Use `retryLogin` only when `create` can fetch fresh credentials on each attempt.

List the CONNACK reasons a fresh login can fix. Choose Bad User Name or Password (0x86) or Not authorized (0x87) for a password rotation. Include Bad authentication method (0x8C) only when `create` can select another method. The client never changes the method itself. It copies your list once. An empty list keeps the default. Any other code or a value that is not an array throws `ERR_MQTT_INVALID_ARGUMENT` before the first attempt.

A broker can lock an account after repeated refusals. By default the client waits between half and all of a ceiling that doubles from 1 second to a maximum of 30 seconds. Once the ceiling reaches 30 seconds, a broker that refuses immediately can see two to four login attempts a minute. The first few attempts come closer together.

Choose a limit that fits the broker's policy. This example stops after three refused logins and keeps trying through a network outage. It counts only the selected login refusals and resets the count on `connected`.

```ts
import { createReconnectingClient, createTcpClient, isMqttError } from 'durable-mqtt';

declare function readToken(signal: AbortSignal): Promise<string>;

let refusals = 0;
const client = createReconnectingClient(
  async (options) => createTcpClient({ ...options, password: await readToken(options.signal) }),
  { host: 'broker.example', port: 8883, tls: {}, clientId: 'sensor-7', username: 'sensor-7' },
  {
    retryLogin: [0x86, 0x87],
    async onReconnect(event) {
      if (event.kind === 'connected') refusals = 0;
      if (event.kind !== 'retrying' || !isMqttError(event.error, 'ERR_MQTT_REFUSED')) return;
      // A token supplier or a message handler can also report a refusal.
      if (client.status().failure?.stage !== 'connect') return;
      if (event.error.reasonCode === 0x86 || event.error.reasonCode === 0x87) refusals++;
      if (refusals >= 3) await client.disconnect();
    },
  },
);
```

Calling `disconnect()` cancels the next attempt and reports `stopped` with reason `disconnect`. Use [`maxAttempts`](#retries) to limit all failures together, including network outages and failures to fetch credentials. A broker DISCONNECT with reason 0x87 still stops the client, as does a failed check of the broker's proof.

In a browser, return `createBrowserClient({ ...options, url: await signUrl(options.signal) })` in the same way. Pass on all the other options, because the client sets some of them for each attempt. If your options are an instance of a class, `create` gets its getters and methods as ordinary properties, so `{ ...options }` keeps them.

The `signal` aborts when the client stops during the attempt and when the promise takes longer than `createTimeoutMs`, 30 seconds by default. Hand it to `fetch` or your token library so that the request ends too. A result that arrives later is ignored and opens no connection.

If the promise rejects, the client retries with the [usual delays](#retries), whatever the error is, and the attempt counts toward `maxAttempts`. The `retrying` event has the error. A mistake in your own function also rejects the promise, so log that event. Call `client.disconnect()` when retrying makes no sense, for example after the user signed out.

To renew a token without a new connection, use [enhanced authentication](authentication.md#renew-a-token-on-an-existing-connection) if your broker supports it.

## Try a reconnect

Start the [local broker](running-the-sample.md). Save this as `reconnect.mjs` in the ESM project where you installed the tarball and run `node reconnect.mjs`. When it prints `Subscribed on connection 1`, stop the broker and start it again with the same configuration. The client prints `Retrying after` and the error code at least once, then `Subscribed on connection 2` and disconnects.

The client retries temporary failures without limit, even if the first connection fails. If you see `Retrying after ECONNREFUSED`, check that the broker is listening on port 1883. Press Ctrl+C to stop the example. In an application, set `maxAttempts` beside `subscriptions` to [limit attempts](#retries) or pass an `AbortSignal` as `signal` beside `host` and abort it to stop the client.

```js
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const restored = Promise.withResolvers();
const client = createReconnectingClient(
  createTcpClient,
  { host: '127.0.0.1', clientId: 'reconnect-example' },
  {
    subscriptions: [{ topic: 'example/echo' }],
    onReconnect(event) {
      if (event.kind === 'retrying') console.log('Retrying after', event.error.code ?? event.error.name);
      if (event.kind === 'stopped') restored.reject(new Error('Client stopped before reconnecting'));
      if (event.kind !== 'connected') return;
      const [grant] = event.subscriptions;
      if (!grant || 'error' in grant) {
        restored.reject(new Error('Subscription failed'));
        return;
      }
      console.log('Subscribed on connection', event.generation);
      if (event.generation === 2) restored.resolve();
    },
  },
);
try {
  await restored.promise;
  const session = await client.session();
  await session.ping();
} finally {
  await client.disconnect();
}
```

This example opens a clean session and subscribes again. To continue a session that the broker kept, see [resuming the session](#resuming-the-session). A session you saved before the interruption stays closed. Call `client.session()` again to get the next one.

## Sessions

Without `resume`, every attempt sends the factory's `cleanStart` flag, which defaults to false with a [session file](session-file.md) and true otherwise. With true, each attempt opens a new broker session. False needs a `sessionState` in the factory options. After each CONNACK, the client makes the `subscriptions` in order unless it knows that the session already holds them. It then resolves `session()` and reports a `connected` event. A refused SUBACK does not end the session. Its error is listed in the event's `subscriptions`. The event's `resumed` field holds the Session Present flag.

The client knows that the session holds the subscriptions once a `connected` event has listed a settled outcome for each of them. A SUBACK settles a subscription, and so does a refused SUBACK, because the broker has given its answer. `ERR_MQTT_INVALID_ARGUMENT` settles it too. The client raises that error from its own options before it writes a SUBSCRIBE, for example for a QoS 1 subscription without a handler or for a `$share/` filter on a transport without shared subscriptions, and it would raise it again on every connection. It also raises the error for a wildcard or `$share/` filter after a CONNACK that says the broker does not support it, which counts as the broker's answer. `ERR_MQTT_CAPACITY` does not settle a subscription, because the next connection can have another Maximum Packet Size.

After a resumed connection the client therefore usually sends no SUBSCRIBE. It subscribes again when it can no longer be sure that the broker has the subscriptions. That is the case after a CONNACK with Session Present false, after a session that ends before its `connected` event, and after an attempt that fails before a CONNACK arrives. The CONNECT of such an attempt may have started a new broker session whose CONNACK the client never read. The client cannot tell that from a connection that never opened, such as a refused TCP connection, so it subscribes again after both. An attempt whose `create` promise rejected or timed out sent no CONNECT and changes nothing. A refused CONNACK changes nothing. Section 3.1.4 of MQTT 5 has the broker process Clean Start only for a CONNECT that it accepted, so a refused CONNECT starts no session. If the factory rejects `connect()` with a fatal `ERR_MQTT_REFUSED` error that has no `cause`, the client treats that as a refused CONNACK. A message handler can throw the same error right after the broker accepts CONNECT. That counts as a handler failure. While the client knows, it sends no SUBSCRIBE after a CONNACK with Session Present true, and the event's `subscriptions` is empty.

In every other case the client subscribes, on a resumed session too. Examples are a connection that ended before a SUBACK arrived, a resume that follows a failed attempt, and a new process that continues the session an earlier process left at the broker with its [session file](session-file.md). The client then makes all the `subscriptions`, and the event lists an outcome for each. So `resumed: true` does not mean that the event has no outcome to check. Its `subscriptions` can hold a refused SUBACK or another error then.

When the session did hold a subscription, MQTT-3.8.4-3 makes the broker replace it, and MQTT-3.8.4-4 forbids the broker to lose a message when it does. By default the broker then sends the retained messages that match the filter again, so a handler has to accept a retained message more than once. A shared subscription is the exception, because a broker sends no retained message for one. Set `retainHandling: 1` in the entry of `subscriptions` to get the retained messages only when the session did not hold the subscription yet.

The client keeps this knowledge in its own memory, also when the factory options carry a `sessionState`. It does not see a CONNACK that another factory receives, so that `sessionState` must serve no other factory while the reconnecting client runs. When another factory holds the state at the moment an attempt starts, the attempt rejects with `ERR_MQTT_INVALID_ARGUMENT` and the client stops with reason `fatal`. A [session file](session-file.md) refuses another factory instead while a reconnecting client with `resume: true` uses it. Your `create` function therefore has to pass on the `sessionState` of the options it gets.

The client does not follow `unsubscribe()` calls on a session. After `unsubscribe()`, a resume on which the client makes no subscription leaves the filter removed. Every connection on which the client makes its subscriptions brings the filter back. That is a CONNACK with Session Present false, and also a resume after a failed attempt.

The event's `generation` counts the sessions that connected, starting at 1. A failed attempt does not count. Its `attempt` counts the attempts since the last stable session, including the one that connected.

`session()` returns the same promise until that session ends. After an end, it returns the promise of the next session. A session object stays tied to its connection. Once the session ends, its calls reject with its error, so call `session()` again. Calls made while the client waits are not queued.

`currentSession()` returns the session of the latest attempt and never waits for a later one. It fulfills once the broker accepted the connection, which is before the subscriptions are made, and it rejects when the attempt fails. Use it in a message handler that has to publish on the connection that delivered the message, and call it at the start of the handler, before the first `await`. A later call, also one in a [batch](qos1-receive.md#batches), can already return the session of the next attempt. A broker can deliver messages before `session()` fulfills. If that attempt fails, a handler that waits for `session()` would keep its data until a later attempt connects.

## Lost publications

When a session ends, every pending publish rejects with the session's error. A QoS 1 or QoS 2 publication that was written but whose exchange did not end may or may not have reached the broker. The next `connected` event lists it in `previous.uncertain` with its topic, Packet Identifier, `qos` and the [`tag`](publishing.md#name-a-message) of its publish call. Its `acknowledged` field is true when the broker accepted it, and only then is it known that the broker has the message. At QoS 1 that is a PUBACK with a reason below 0x80 that arrived before the write settled. At QoS 2 it is a PUBREC with a reason below 0x80. The exchange did not finish in that case, so the broker may not have released the message to subscribers. [QoS 2](qos2.md#when-the-session-ends-first) Without `resume`, the client sends nothing for the publication again. A publication that was still queued was never written and is not listed. `onSessionEnd` receives the same `uncertain` list.

To be sure that a message arrives, keep it in the application until its `publish()` fulfills, and publish it again on the next session when the call rejected with a fatal error. The broker can then have it twice, so put an identifier in the payload. The [reliable service recipe](recipes/reliable-service.md) does this.

`previous` is the end of the session reported by the previous `connected` event. Failed attempts in between do not replace it, so a publication lost before a refused CONNACK is still listed once a session connects. A publication through `currentSession()` can be lost before its session has a `connected` event. Only `onSessionEnd` lists that one.

## Resuming the session

Set `resume: true` and a `sessionExpiryInterval` of at least 1 second in the factory options to keep one MQTT session across connections.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(
  createTcpClient,
  { host: 'broker.example', clientId: 'reconnect-resume', sessionExpiryInterval: 3600, onMessage: handle },
  {
    resume: true,
    subscriptions: [{ topic: 'commands/sensor-7/#', qos: 1 }],
    onReconnect(event) {
      if (event.kind === 'connected') for (const lost of event.dropped ?? []) console.warn('Dropped', lost.topic, lost.tag);
      if ((event.kind === 'puback' || event.kind === 'pubrec') && event.reasonCode >= 0x80)
        console.warn('Refused', event.topic, event.reasonCode);
    },
  },
);
```

Until the client has accepted a CONNACK, each attempt sends the factory's `cleanStart` flag. It defaults to false for a [session file](session-file.md) and true otherwise. With `resume`, the client uses the supplied file or creates a new state in memory. Once the client has accepted a CONNACK, every later attempt sends Clean Start false until you call `resetSession()`. This also applies when that connection ended before its `connected` event. Mosquitto 2.0.22 can still [forget the session](packed-broker.md#a-session-that-mosquitto-forgets) at its first restart if it began with Clean Start true. All attempts share one session state, which holds each QoS 1 publication from its first write until its PUBACK arrives, and each QoS 2 publication until its PUBCOMP or a refusing PUBREC arrives. It also holds the Packet Identifier of each inbound QoS 2 publication that reached its handler and waits for PUBREL, and the highest QoS at which the broker can deliver to the subscriptions of the session. The client copies the payload and the Correlation Data into the state, so the caller may reuse its bytes once the publish promise settles. `createReconnectingClient` throws `ERR_MQTT_INVALID_ARGUMENT` when `resume` is set and `sessionExpiryInterval` is missing, 0 or not an integer up to 4,294,967,295. The broker can change the interval in CONNACK, and `session.connection.sessionExpiryInterval` holds the value in effect.

| CONNACK | What the client does |
| --- | --- |
| Session Present true | Before any new publication, it continues each stored exchange with its Packet Identifier. It first sends PUBREL for each QoS 2 publication that has its PUBREC, in the order the PUBRECs arrived. The broker's Receive Maximum holds no PUBREL back. It then sends each other publication again with DUP set, in the order of the first writes and within the Receive Maximum. The `connected` event lists them in `resent`, with `resumed: true`. Its `subscriptions` is empty unless the client had to subscribe, as [Sessions](#sessions) describes. After the `connected` event, a `puback` event reports the broker's answer to each QoS 1 publication, and `pubrec` and `pubcomp` events report its answers to each QoS 2 publication. New publications and subscriptions get other Packet Identifiers. |
| Session Present false | The broker lost the session. The client drops the stored publications and the inbound QoS 2 Packet Identifiers without sending anything for them, makes the `subscriptions` again and lists the [dropped publications](#dropped-publications) in the event's `dropped`. Their outcome is unknown, and `previous.uncertain` also lists those the previous session had written. |
| Session Present true, and a stored publication is larger than the new Maximum Packet Size | The client sends no PUBLISH. It writes DISCONNECT with reason 0, so the broker keeps the session and discards the Will, and the attempt fails with `ERR_MQTT_SESSION_CONFLICT`. The client keeps the stored publication and retries under the policy below. |
| Session Present true, and the broker's Maximum QoS is now below the QoS of a stored PUBLISH | The same conflict, because that PUBLISH cannot be sent again. A QoS 2 publication that has its PUBREC continues with PUBREL and has no conflict. |
| Session Present true, a stored publication is retained, and CONNACK sets Retain Available 0 | The same conflict, because the broker no longer accepts the retained publication. |
| Session Present true, and the session state holds no session | The client writes DISCONNECT with reason 0, the attempt fails with `ERR_MQTT_SESSION_MISSING`, and the client stops with reason `fatal`. Only a client whose factory options set `cleanStart: false` can get this answer. [A session that the state does not hold](#a-session-that-the-state-does-not-hold) |
| Session Present true after Clean Start true | `ERR_MQTT_PROTOCOL` with reason 0x82, as before. A refused CONNACK with Session Present true still fails decoding with `Invalid CONNACK`. |

If an attempt reads Session Present false and ends before reporting `connected`, the next `connected` event still lists the discarded publications in `dropped`, even if that connection resumes a session.

### Dropped publications

An [outbox](outbox.md#connect-the-sender) owns its queued and linked publications across session loss. They never enter `dropped`. Their other reports carry the local `outboxId`. Use the committed results in `onResults` to settle application work.

`dropped` lists the publications that the client gave up, because the broker answered Session Present false or because you called `resetSession()`. The `stopped` event has the same field for publications that no `connected` event could report. An entry has one of two forms:

| `acknowledged` | What is known | What the entry carries |
| --- | --- | --- |
| false | No answer that accepts the message arrived. The broker may have it or not. | `payload` and `options`, ready for a new `publish()` |
| true, only at QoS 2 | A PUBREC arrived, so the broker had the message. It may have lost it together with the session. | Neither, because the client drops the payload at the PUBREC |

Publish an entry again if a repeated message does no harm:

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(
  createTcpClient,
  { host: 'broker.example', clientId: 'reconnect-dropped', sessionExpiryInterval: 3600 },
  {
    resume: true,
    onReconnect(event) {
      if (event.kind !== 'connected') return;
      for (const lost of event.dropped ?? []) {
        if (!lost.acknowledged) event.session.publish(lost.topic, lost.payload, { ...lost.options, wait: true }).catch(console.error);
      }
    },
  },
);
```

Do not log a complete `connected` or `stopped` event, because `dropped` contains payloads. The bytes belong to your code. `payload` is always a `Uint8Array`, also when you published a string. `options` holds the QoS, the tag, the retain flag and the properties. It does not hold `wait` or `signal`. A Message Expiry Interval has the value of the first call, so subtract the time that has passed if it matters. An event exists only in memory. A process that ends before it handled the event loses the list, so keep a message that must arrive in [your own outbox](recipes/reliable-service.md).

### Outcome of a continued publication

The original publish promise rejected when its session ended, and the client does not settle it again. A caller reads the outcome of a continued publication from its events, which repeat its `tag`. A `puback` event ends a QoS 1 publication. A `pubrec` event with a reason of 0x80 or above ends a QoS 2 publication that the broker refused, and a `pubcomp` event ends one that the broker released. If the resumed session ends first, the publication is in `previous.uncertain` of the next `connected` event and stays stored.

`client.resetSession()` makes the next attempt start a new session. That attempt drops the stored publications, lists them in `dropped` of the next `connected` event and sends Clean Start true until the client has accepted a CONNACK, so the client makes the subscriptions again. A connected session keeps running. Call it, for example, from `onReconnect` after a `retrying` event whose error is `ERR_MQTT_SESSION_CONFLICT`. Without `resume`, it has no effect. A [session file](session-file.md) or an [outbox](outbox.md) belongs to one Client Identifier. If the `clientId` in the factory options is missing or is not that identifier, a reset stops the client with reason `fatal` and deletes nothing. Set it there even if your `create` function also supplies it.

The client writes the resends one at a time. Each resend waits until the write of the one before it settled. New publications wait until every resend was written. Stored publications count toward [`maxPendingPublishes` and `maxPendingPublishBytes`](outgoing-admission.md), so a new one can reject with `ERR_MQTT_CAPACITY` until the broker acknowledged enough of them. When more publications are stored than the broker's Receive Maximum allows at once, that wait includes the PUBACK and PUBCOMP round trips that free quota for the later resends. A new QoS 1 or QoS 2 publication stays queued in that time. It takes no Packet Identifier, is not stored and can still be withdrawn with its signal. A session that ends first rejects it without listing it in `uncertain`. A new QoS 0 publication keeps its admission reservation while it waits, and its write deadline starts only when the wait ends. A session end rejects it with the session's error. `disconnect()` drops the resends that have not started. With `drain` true, a waiting QoS 0 publication goes out before DISCONNECT once the started resends are written. It rejects with `ERR_MQTT_CLOSING`, and no resend follows, when the client writes DISCONNECT first: at once with `drain: false`, or when the drain deadline passes before the started resends are written. MQTT-3.14.4-1 forbids any packet after DISCONNECT. The publications that were not sent again stay stored for a later resume. Once the resends are written, the waiting QoS 0 publications go out first, and the queued QoS 1 and QoS 2 publications follow in their call order. A TCP or `ws` write settles once the socket took the bytes. Each resend therefore meets a drained socket buffer that no other publication shares. The write budget then refuses only a stored publication larger than `maxBufferedBytes` minus `reservedControlBytes`. Control packets such as PINGREQ and SUBSCRIBE do not wait. A browser WebSocket write settles when the WebSocket accepted the bytes, so its `bufferedAmount` can still hold earlier resends. When the budget refuses a resend, the client writes DISCONNECT with reason 0 and the connection ends with `ERR_MQTT_SESSION_CONFLICT`, whose `cause` is the budget error. The publication stays stored with its Packet Identifier, `previous.uncertain` of the next `connected` event lists it, and no new publication can take its identifier. The reconnecting client retries, and each retry sends the stored publications before the refused one again unless the broker acknowledged them. If the refusal repeats, call `resetSession()` or raise `maxBufferedBytes`.

Inbound QoS 1 messages that the broker sends again after a resume reach the handler with `dup: true`, and the client acknowledges them as any other. The [QoS 1 handler](qos1-receive.md#flow-control) can run again before its call on the earlier connection finishes, even with serial delivery. Record a unique application identifier together with the side effect so a second call can recognize the same work.

An inbound QoS 2 message that the broker sends again does not reach the handler a second time when the handler of an earlier connection fulfilled. The client answers it with PUBREC and its PUBREL with PUBCOMP. While that handler still runs, the client holds the PUBREC until the handler settles, and it calls the handler again only when that one failed. A QoS 2 PUBLISH without DUP under a stored identifier is a new message of a broker session that replaced the stored one, and it reaches the handler. [QoS 2](qos2.md#resumed-sessions) Topic Alias maps belong to one connection in MQTT 5, so none carries over. A PUBLISH must carry the full topic until an [inbound](inbound-publication-validation.md) or [outbound](outbound-topic-aliases.md) binding exists on the new connection.

Unless you use a [session file](session-file.md) on Node, a restarted process starts with no session state. [A session that the state does not hold](#a-session-that-the-state-does-not-hold) describes what happens when the broker still keeps the session of the earlier process.

### Keep the state for a manual resume

When the effective Session Expiry Interval is positive, the client keeps the session in memory or in a supplied file (MQTT-3.1.2-23). CONNACK can set the interval even if CONNECT sent none. If you did not supply a `sessionState`, the client creates one when it accepts that CONNACK, before it handles the next packet. With an effective interval of zero it creates none. A state you supply with `createSessionState()` takes precedence at any interval.

Keep the factory or its `sessionState`. The factory and the connected session expose the same object. It remains available on the factory if the connection ends after the client accepts CONNACK but before `connect()` resolves. A refused CONNACK gives the factory no state.

```ts
import { createTcpClient } from 'durable-mqtt';

const options = { host: 'broker.example', sessionExpiryInterval: 600 };
const factory = createTcpClient({ ...options, clientId: '' });
const session = await factory.connect();
await session.disconnect();

const state = factory.sessionState;
if (state?.clientId !== undefined) {
  const next = await createTcpClient({
    ...options,
    clientId: state.clientId,
    sessionState: state,
    cleanStart: false,
  }).connect();
  await next.disconnect();
}
```

The state includes the Client Identifier the broker assigned. When passing a state to a factory, give it that identifier. An empty identifier would ask the broker to assign another one. The state also holds the unfinished publications, including copies of their payloads until the broker acknowledges them. It keeps no expiry timer. Release your references when you no longer need it.

A reconnecting client's `sessionState` is available while it waits and after it stops. With `resume: true`, the client sends the assigned identifier on later attempts, including a reset. Without `resume`, it still starts a fresh session by default and exposes the latest state. Stop the client before using the state in another factory.

With `cleanStart: false`, pass `onMessage` when the session can hold a QoS 1 or QoS 2 subscription without a handler of its own. A missing `onMessage`, a missing state, a state in use or a mismatched identifier causes `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. [Inbound QoS 1](qos1-receive.md#resumed-sessions) A broker that [resumes a session the state does not hold](#a-session-that-the-state-does-not-hold) gets a normal DISCONNECT.

Read `sessionState.inFlight` before `connect()` when you need the list. A CONNACK with Session Present false empties it, and a one-shot factory reports no `puback`, `pubrec` or `pubcomp` events.

If the state held a session and a [Clean Start went unanswered](connack-agreement.md#an-unanswered-clean-start), read `sessionState.inFlight` and connect again with `cleanStart: true`, because the broker may have replaced that session.

A handler that never settles blocks the QoS 1 and QoS 2 messages after it, on this connection and on each resumed one, while the session stays open. With `handlerTimeoutMs` set, such a handler for a QoS 2 message ends its connection without DISCONNECT, so the broker publishes the Will. Each resumed connection that receives the duplicate waits for that handler and can time out again. This can continue indefinitely. A finite `maxAttempts` stops the cycle only when each session ends before `stableAfterMs`.

### A session that the state does not hold

A session state holds a session from the first CONNACK that a connection with it accepts. That is a CONNACK with Session Present false, which starts a session. A state from `createSessionState()` holds none before that, and neither does the state of a reconnecting client before its first session or after `resetSession()`. From that CONNACK on the state belongs to the Client Identifier of the connection, until a reconnecting client resets it.

A broker can keep a session that such a state does not hold. An earlier process or an earlier page load opened it under the same Client Identifier with a Session Expiry Interval, and the new one connects with `cleanStart: false`. The broker answers with Session Present true. MQTT-3.2.2-4 says what a client without session state does then. It closes the Network Connection. The client handles no messages from that session and writes DISCONNECT with reason 0. `connect()` rejects with `ERR_MQTT_SESSION_MISSING`, and the state still holds no session. The reconnecting client lets the connection finish that write or reach its deadline before closing the transport.

The broker keeps its session after that close for the Session Expiry Interval in effect, whatever interval the session had before. That is the interval of the failed CONNECT, or the one that the broker set in its CONNACK (MQTT 5 section 3.2.2.3.2). An attempt with a shorter interval shortens the life of the session. A CONNECT without an interval, or with 0, makes the broker end the session at the close (section 3.1.2.11.2), so the client does not send that one. `connect()` with `cleanStart: false`, a state that holds no session and no `sessionExpiryInterval` above 0 rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. A caller who only wants to use a session when the broker keeps none sets `cleanStart: true`. The check reads the options. It cannot see an interval that a CONNACK changes.

| Client | What follows |
| --- | --- |
| One-shot factory | `connect()` rejects. Connect again with `cleanStart: true` to replace the broker's session. |
| Reconnecting client | It stops with reason `fatal`, and `session()` rejects with the error. It does not send Clean Start true by itself, because that makes the broker discard the session with its subscriptions and the messages it queued, and the application had asked to continue that session. A stopped client stays stopped, and `resetSession()` does nothing on it. Create a new reconnecting client with `cleanStart: true`. |

A reconnecting client with `resume` gets this answer when its first attempts send Clean Start false, the default with a file. Without a file or that option its first attempts send Clean Start true, and its later attempts continue a session that its state holds. With `cleanStart: false`, a CONNACK that is lost on the way leads here too. The broker started a session for that CONNECT, the state never saw it, and the next attempt meets it.

Only the process that has the state can continue the session. On Node, a [session file](session-file.md) keeps the state for the next process. A reloaded browser page starts without one, so it connects with Clean Start true, and the broker discards the messages that it queued for the earlier page. Publish a value that such a page needs with `retain`. The broker then sends the last value of each topic when the page subscribes again, and none of the earlier ones.

No option continues a session without its state. The client would not know which Packet Identifiers the broker still holds. A new QoS 2 publication that takes one of them gets PUBREC and reaches no subscriber (MQTT-4.3.3-10), and `publish()` would report success.

The state keeps no clock and does not read the Session Expiry Interval. A session that the broker ended at its interval, which is at the close of the connection when the interval is 0, still counts as held. The broker answers the next CONNECT with Session Present false then, and the client drops what it stored. When another program opened a session under the same Client Identifier in between, the broker answers Session Present true, and the client continues that session with what it stored. Give each program its own Client Identifier.

## Retries

The delay before attempt `n + 1` is drawn from half to all of `min(maxDelayMs, initialDelayMs × 2^(n − 1))`. So `initialDelayMs` is the ceiling of the delay before the second attempt. The defaults are 1,000 and 30,000 milliseconds, and a `maxDelayMs` below `initialDelayMs` is raised to `initialDelayMs`. No delay exceeds 2,147,483,647 milliseconds, about 24.9 days, because a timer cannot run longer. One timer runs at a time, and the client arms it before it reports the `retrying` event.

Setting `initialDelayMs: 0` disables the delay for every attempt. Set a finite `maxAttempts` with it to avoid retrying without a pause throughout an outage.

By default `maxAttempts` is `Infinity`. The client keeps retrying temporary failures even if it has never connected. While the broker is unreachable, `session()` stays pending. Use a finite limit such as `maxAttempts: 10` for the previous behavior, or pass an `AbortSignal` to bound the total wait.

The client counts each attempt until a stable session ends. A session is stable once `stableAfterMs` milliseconds have passed since its `connected` event. The default is `maxDelayMs`. If the broker accepts CONNECT but never answers SUBSCRIBE, the attempt still counts and the delay grows. Even with `stableAfterMs: 0`, the client has to reach `connected` to reset the count.

When a message handler throws or rejects, the client retries with the same delay and attempt limit as for a lost connection. This applies to `onMessage` on the client or a subscription, including handlers that use `parallel`, `batch` or `respond`. The `retrying` event and `onSessionEnd` receive the same error. Look for the Error you threw, or, for a non-fatal `MqttError`, a fatal copy with your error as its `cause`. If you need to identify the handler, give its errors a distinct type. A failure that already ended the session still decides whether the client retries, even if a handler rethrows it.

| Outcome | Next step |
| --- | --- |
| A message handler ends the session by throwing or rejecting, including with a `RangeError` or any `MqttError` | Retry |
| `ERR_MQTT_TRANSPORT`, `ERR_MQTT_TIMEOUT`, `ERR_MQTT_RECEIVE_LIMIT` or `ERR_MQTT_SESSION_CONFLICT` | Retry |
| The [authentication provider](authentication.md#failures-and-retries) throws or rejects in `start` before CONNECT, or pending verification exceeds its input budget | Retry |
| The provider returns a malformed result while opening, fails a challenge or rejects the final proof | Stop with reason `fatal` |
| An error that is neither an `MqttError` nor a `RangeError` | Retry |
| CONNACK Server unavailable (0x88), Server busy (0x89), Quota exceeded (0x97) or Connection rate exceeded (0x9F) | Retry |
| CONNACK 0x86, 0x87 or 0x8C when listed in [`retryLogin`](#fresh-credentials-for-each-attempt) | Retry |
| Any other CONNACK refusal | Stop with reason `refused` |
| Broker DISCONNECT Malformed Packet (0x81), Protocol Error (0x82), Not authorized (0x87), Session taken over (0x8E), Use another server (0x9C) or Server moved (0x9D) | Stop with reason `fatal` |
| Any other broker DISCONNECT | Retry |
| Any other `MqttError` code, such as `ERR_MQTT_PROTOCOL`, `ERR_MQTT_INVALID_ARGUMENT` or `ERR_MQTT_SESSION_MISSING` | Stop with reason `fatal` |
| A `RangeError` from the client, such as the one Node throws for a port above 65,535 | Stop with reason `fatal` |
| Any error that `create` throws before it returns, or that a getter in its options throws | Stop with reason `fatal` |
| Any rejection of a promise that `create` returned, or no result within `createTimeoutMs` | Retry |
| `maxAttempts` attempts since the last stable session | Stop with reason `exhausted` |
| `client.disconnect()` or `disconnect()` on the session | Stop with reason `disconnect` |
| The `signal` in the options aborts | Stop with reason `aborted` |

A test runs every reason code of a CONNACK refusal and of a server DISCONNECT in MQTT 5 through this policy, in [`test/broker-reasons.test.ts`](../test/broker-reasons.test.ts). The client never connects to a server that the broker names with 0x9C or 0x9D. The error has the broker's text in [`serverReference`](errors.md).

After a stop, `session()` rejects with the error of the `stopped` event, or with `ERR_MQTT_CLOSING` after a disconnect. The event has an `error` for every reason except `disconnect`. In TypeScript, `event.reason !== 'disconnect'` is therefore enough to read `event.error.message`. That error is the session's error for `refused`, `fatal` and `exhausted`. An abort reason that is an Error is passed through unchanged. Any other abort reason becomes an `ERR_MQTT_ABORTED` error whose `name` is `AbortError` and whose `cause` holds the reason. A value thrown by `create` that is not an Error becomes an `ERR_MQTT_TRANSPORT` error whose `cause` holds the value. `client.disconnect()` clears the timer, abandons an attempt that is opening, and disconnects a connected session with the options you pass. It also works from inside `onReconnect`.

`client.retryNow()` starts the next attempt at once while the client waits for its timer, and clears the timer. It returns true when it started an attempt. That attempt counts toward `maxAttempts` like any other. While an attempt opens, while a session is connected and after a stop, it does nothing and returns false, so it never starts a second attempt or a second timer. In a browser, [`watchPageLifecycle`](page-lifecycle.md) calls it when the page comes back.

In Node, the retry timer keeps the process alive until the client connects or stops.

## Read the current state

`client.status()` tells what the client does right now. The events tell only what changed. Use it for a health check, a log line on a timer or a debug view.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(createTcpClient, { host: 'localhost', clientId: 'sensor-7' });

export function health() {
  const { state, failure, retryInMs, session } = client.status();
  return { ok: state === 'connected', failure, retryInMs, publishing: session?.publishing, receiving: session?.receiving };
}
```

| Field | Meaning |
| --- | --- |
| `state` | `connecting` until the subscriptions are made, `connected`, `waiting` between two attempts, or `stopped` |
| `generation` | The number of `connected` events so far |
| `attempt` | The attempt since the last stable session. While the client waits, it is the next one, as in the `retrying` event. |
| `retryInMs` | The time until the next attempt, only while the client waits |
| `failure` | The `stage` of the last failure, which is `create`, `connect` or `session`. A refused reset of a session file counts as `create`. The field also has the `code` and `reasonCode` of an [`MqttError`](errors.md). It goes away when a session connects. |
| `stopReason` | The reason of the `stopped` event |
| `session` | `session.status()` of the open session, also while its subscriptions are being made and while it disconnects |

A single session has `status()` too:

| Field | Meaning | Limit |
| --- | --- | --- |
| `state` | `active`, `closing` from the call of `disconnect()`, or `ended` | |
| `publishing.pending`, `pendingBytes` | Publications of every QoS that the client accepted and has not finished | `maxPendingPublishes`, `maxPendingPublishBytes` |
| `publishing.waiting`, `waitingBytes` | Calls with `wait: true` that wait for room | `maxWaitingPublishes`, `maxWaitingPublishBytes` |
| `publishing.activeExchanges` | QoS 1 and QoS 2 exchanges that started and have not ended | `session.connection.receiveMaximum` |
| `receiving.receiveMaximumUsed` | QoS 1 and QoS 2 messages before their PUBACK or PUBCOMP | `receiveMaximum` |
| `receiving.queued` | The messages among them whose delivery has not started. With [parallel delivery](qos1-receive.md#parallel-delivery) they wait for a free place. | |

A number that stays at its limit shows where messages pile up, but not why. With `activeExchanges` at its limit, for example, the broker, the network or your own acknowledgment traffic can be slow. After a resume, `pending` and `activeExchanges` can exceed their limits, because the client has to finish the exchanges it already started. The numbers are 0 after the session ended. [Memory limits](memory-limits.md) explains what happens at each limit.

Each call returns a new frozen object. The client counts nothing extra for it, so a call costs a few object allocations and a client that never calls it pays nothing for each message. The snapshot of this library has no topic, payload, URL, credential or error text, because those can end up in a log. If your own factory wraps the session, `session` is what the `status()` of your wrapper returns, and this promise does not cover it. The `retrying` and `stopped` events have the full error.

## Prepare for an outage

During an outage, limit how many readings the application keeps while it waits for `client.session()`. All those calls can publish at once when the session returns. With `wait: true` the default limits are 32 pending and 1,024 waiting publications, or 1 MiB of each. The client rejects the rest with `ERR_MQTT_CAPACITY`. The application has to keep or drop those messages.

This gateway allows up to 4,096 waiting readings and waits at most 1 second between attempts.

```ts
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';

const client = createReconnectingClient(
  createTcpClient,
  { host: 'broker.example', clientId: 'gateway-7', maxWaitingPublishes: 4096 },
  { maxDelayMs: 1000 },
);
await client.session();
```

On a link that drops every packet, an attempt ends only after `connectTimeoutMs`, 30 seconds by default. Set a lower value, such as 5,000, when the client should try again sooner. [Deadlines](deadlines.md)

To choose `maxWaitingPublishes`, multiply the publish rate by the longest outage plus the reconnect delay. Raise `maxWaitingPublishBytes` above 1 MiB when that many messages need more. With a short `maxDelayMs`, many clients return at almost the same moment after a broker restart, so keep the default of 30 seconds for a large fleet. While no session exists, the application holds the messages that wait for `client.session()`, and no limit of the client counts them.

[The benchmark](../test/bench/outage-recovery.ts) publishes a reading of 200 bytes at QoS 1 every 5 ms, stops the link and repairs it. The application repeats a publish that a lost session interrupted, as [the migration guide](migrate-from-mqttjs.md) shows. The five runs of each row stop the link for 5, 5.2, 5.4, 5.6 and 5.8 seconds, because a client with a fixed retry interval would otherwise meet the repair at the same moment every time. A client has caught up when each reading from before the repair was acknowledged or refused. The runs used Node 26.13.0 and Mosquitto 2.0.22 on 28 December 2026, on a laptop with an i7-7500U. MQTT.js is version 5.18.1 with its defaults and `noDelay` on its socket. Each cell shows the lowest and the highest run. [All runs](baseline/outage-recovery.jsonl)

| Outage | Client | Readings refused | Second copies | Caught up after |
| --- | --- | ---: | ---: | ---: |
| Connections drop | mqtt with the defaults | 92 to 1,382 | 0 | 0.7 to 7.0 s |
| Connections drop | mqtt with the options above | 0 | 0 | 0.2 to 0.8 s |
| Connections drop | MQTT.js | 0 | 0 to 1 | 0.5 to 1.2 s |
| No byte passes | mqtt with the defaults | 0 to 121 | 16 to 23 | 0.2 to 0.3 s |
| No byte passes | mqtt with the options above | 0 | 4 to 19 | 0.2 to 0.3 s |
| No byte passes | MQTT.js | 0 | 0 | 0.1 to 0.2 s |

- In every run, the number of missing readings equaled the number of refused ones.
- After dropped connections, most of the time to catch up is the delay before the next attempt. With the defaults, its ceiling doubles after each failure. MQTT.js waits 1 second each time.
- When no byte passes, this client ends the session after `timeoutMs`, 3 seconds by default, because the PUBACK is missing. The application then publishes every unfinished reading again, including those that still waited for a place. Up to `maxPendingPublishes` of them may already have been sent. In these runs, some of those first copies arrived too when the link worked again. MQTT.js kept its connection for these few seconds, so it had nothing to repeat. A `timeoutMs` above the length of such a pause avoids the second copies, but the client then takes longer to notice a dead connection.

Run it next to an installed package:

```sh
MQTT_TEST_PORT=18882 MQTT_TEST_OUTAGE=cut MQTT_TEST_OUTAGE_MS=5400 MQTT_TEST_TUNED=1 node bench/outage-recovery.ts
```

`MQTT_TEST_OUTAGE` is `cut` or `silent`. Without `MQTT_TEST_TUNED` the client keeps its defaults. Set `MQTT_TEST_MQTTJS` to the entry of an installed MQTT.js to measure it instead.

## Not covered yet

- Server Reference redirects, tracked in #16.

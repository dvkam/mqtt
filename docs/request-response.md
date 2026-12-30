# Request and response

`durable-mqtt/request` sends a command and waits for its answer in one call. MQTT 5 has the parts for it: a Response Topic, which says where the answer goes, and Correlation Data, which ties the answer to its request ([section 4.10](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). The broker does not know that the two messages belong together, so the client has to match them.

## Send a request

```ts
import { createReconnectingClient, createTcpClient, isMqttError } from 'durable-mqtt';
import { createRequester } from 'durable-mqtt/request';

const client = createReconnectingClient(createTcpClient, { host: 'localhost', clientId: 'control-room' });
const requester = createRequester(client, { replyTopic: 'replies/control-room' });

try {
  const reply = await requester.request('plant/7/valve', '{"open":true}', { contentType: 'application/json', timeoutMs: 2000 });
  console.log(reply.payload.toString());
} catch (error) {
  if (isMqttError(error, 'ERR_MQTT_NO_RESPONSE')) console.log('No answer. The valve can have moved.');
  else throw error;
}
```

Create one requester for each client and reuse it. All its requests share one subscription to `replyTopic`, which it makes before the first request on each connection. It works with a session and with a reconnecting client.

- **The deadline** covers everything: the wait for a connection, the subscription, the publication and the answer. A request that has not left by then is not sent.
- **The broker can deliver a request after the deadline.** The request carries the time that was left when the client accepted it for publication, rounded up to whole seconds, as its Message Expiry Interval. The broker counts from the time it receives the request ([section 3.3.2.3.3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). This limits how long the broker stores the request. If a late command does harm, put a time into the payload and let the receiver check it. You can set `messageExpiryInterval` yourself.
- **`ERR_MQTT_NO_RESPONSE`** means that no answer came in time. The receiver can still have handled the request, and its answer can have been lost. Send a command again only if a second run does no harm. With `reasonCode` 0x10 the broker reported that nobody subscribes to the topic, and the call ends at once. A broker does not have to report that, and it cannot at QoS 0.
- **`signal`** stops the wait and rejects with its reason. Like the deadline, it withdraws a request that has not left yet. It cannot stop one that has.
- **The first answer counts.** The requester drops later ones, retained messages and messages with an unknown token.

| Option of `createRequester` | Default | Meaning |
| --- | --- | --- |
| `replyTopic` | Required | The topic for the answers, without wildcards |
| `maxPending` | 32 | The most requests that wait at the same time. One more rejects with `ERR_MQTT_CAPACITY`. |
| `timeoutMs` | 5,000 | The deadline of a request that sets none |
| `correlationBytes` | 8 | Byte length of each random Correlation Data token, an integer from 4 to 64. 8 bytes provides 64 bits of entropy and saves 16 bytes per request and reply compared to 16-byte tokens. Set 16 for 128-bit tokens. |

`createRequester` needs `crypto.getRandomValues` for the tokens and throws `ERR_MQTT_INVALID_ARGUMENT` without it. Only [React Native](recipes/react-native.md#which-entries-work) lacks it among the platforms we tried.

Give each requester a topic of its own, and let the broker allow only this client to read it. The token matches an answer to its request. With the default `correlationBytes` of 8 (64 bits), the chance of a collision among 32 concurrent requests is below $3 \times 10^{-17}$, and guessing an active token has probability at most $32 / 2^{64}$ per attempt. Set `correlationBytes: 16` if your policy requires 128-bit tokens. The token does not prove who sent the answer, so also restrict who may publish to the topic.

## Answer a request

`respond` makes a message handler that publishes what your function returns.

```ts
import { createReconnectingClient, createTcpClient, type ReconnectingClient } from 'durable-mqtt';
import { respond } from 'durable-mqtt/request';

let valveOpen = false;
const client: ReconnectingClient<Buffer> = createReconnectingClient(
  createTcpClient,
  { host: 'localhost', clientId: 'plant-7' },
  {
    subscriptions: [
      {
        topic: 'plant/7/valve',
        qos: 1,
        onMessage: respond(
          () => client,
          (message) => {
            const { open } = JSON.parse(message.payload.toString());
            valveOpen = open === true;
            return { payload: JSON.stringify({ valveOpen }), contentType: 'application/json' };
          },
          {
            allow: (topic) => topic.startsWith('replies/'),
            onReplyError: (error) => console.error('Reply not sent', error),
          },
        ),
      },
    ],
  },
);
```

The function can be `async`. Return a string, bytes, an object with `payload` and properties, or `undefined` for no answer. MQTT has no field for an error, so put a failure into the payload or a User Property. An exception from your function ends the session, as with [any handler](qos1-receive.md#failure-and-close).

- **`allow` is required**, because the sender of a request chooses the topic of the answer. Without a check, anybody who may send a request could make your client publish to every topic that it may write. Your function runs in any case. To refuse the command itself, check the sender in your function and with the access rules of the broker.
- **`onReplyError` is required**, because a refused answer does not end the session. When `onReplyError` fulfills, the client acknowledges the request and the requester runs into its deadline.
- If your handler or `onReplyError` throws or rejects, the session ends without acknowledging the request. A [reconnecting client](reconnect.md#retries) retries even when your handler let `ERR_MQTT_NO_RESPONSE` escape from a request of its own. The original request can arrive again on resume.
- **The answer leaves on the connection that received the request**, or not at all. That is why the first argument returns the client and not a session. If the connection ended while your function ran, the answer is dropped and `onReplyError` is not called. An answer that was sent, but that the broker had not acknowledged, follows the usual rule. With [`resume`](reconnect.md#resuming-the-session) the client sends it again when the broker kept the session.
- **Use the handler from `respond` directly**, as `onMessage` or inside [`parallel`](qos1-receive.md#parallel-delivery). Do not call it from a [batch](qos1-receive.md#batches). It notes the connection when it starts, and a batch can start it after a reconnect. To handle several requests together, collect them inside the function that you pass to `respond`.
- **A request can arrive twice.** The client acknowledges a QoS 1 or QoS 2 request after the broker accepted the answer. If the connection ends before that and the session resumes, the broker can send a QoS 1 request again. The [reliable service recipe](recipes/reliable-service.md) shows how to answer it without a second effect.
- Do not send a command with `retain`. Every new subscriber would run it again.

## A request inside a handler

A handler for a QoS 1 or QoS 2 message can wait for a request, but the answer may not get through on the same connection. MQTT 5 allows a broker to hold back QoS 0 messages while the client has `receiveMaximum` messages without an acknowledgment ([section 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). The handler then waits for an answer that waits for the handler, until the deadline. An answer can also wait behind the handler when another subscription of the client, such as `replies/#`, matches the reply topic at QoS 1 or QoS 2.

A larger `receiveMaximum` with [parallel delivery](qos1-receive.md#parallel-delivery) makes this rarer. To rule it out, create the requester with a second client that has its own Client Identifier, or return from the handler first and send the request afterwards.

## Reconnect and restart

What happens to a request depends on how far it got when the connection ended.

- **It waited for a connection or for the reply subscription.** It goes out on the next connection.
- **It was sent at QoS 1 or QoS 2, and the broker had not acknowledged it.** The call rejects with the error that ended the connection, for example `ERR_MQTT_TRANSPORT` or `ERR_MQTT_BROKER_DISCONNECT`. The receiver can still get the request. With [`resume`](reconnect.md#resuming-the-session) the client sends it again on the next connection when the broker kept the session, as MQTT requires. Do not send the command again after such an error if a second run does harm.
- **The publication was complete.** The call keeps waiting, but the answer can be lost. The reply subscription has QoS 0, and MQTT does not require a broker to store QoS 0 messages for a client that is away, even in a session that it keeps ([section 4.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)). An answer that comes after the reconnect needs the reply subscription, so the broker must have kept the session or another request must have renewed it. Otherwise the deadline ends the call.

The requester never publishes a request twice itself. A restarted process has lost its requests. With a [session file](session-file.md), an answer to one of them goes to the `onMessage` handler of the client options until the first new request subscribes.

Do not subscribe to the reply topic yourself. A second subscription to the same filter replaces the handler of the requester.

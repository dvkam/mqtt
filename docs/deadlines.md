# Connection and operation deadlines

| Option | Default | What it limits |
| --- | --- | --- |
| `connectTimeoutMs` | 30,000 | One connection attempt: DNS, TCP, TLS and the WebSocket handshake, then CONNECT through verification of CONNACK |
| `timeoutMs` | 3,000 | One operation of an open session: a write, and the wait for the broker's answer |
| `handlerTimeoutMs` | No limit | One call of a message handler at QoS 1 or QoS 2 |

A connection over a slow link needs several round trips, so it gets more time than an operation. MQTT 5 sets no time limit for a receiver before it acknowledges a message, and a handler that writes to a database can need longer than a ping. MQTT.js, too, waits 30 seconds for a connection and as long as a handler takes. Without a limit, a handler that never settles holds back every later PUBACK and PUBREC. Even with [parallel delivery](qos1-receive.md#parallel-delivery) the receive window will eventually fill. Pings still succeed, so the session stays open and nothing reports the stall. Set `handlerTimeoutMs` when you would rather lose the connection, for example because the handler calls a service that can hang.

Each option is an integer from 1 through 2,147,483,647 milliseconds. Zero, negative values, fractions, NaN and infinities reject with `ERR_MQTT_INVALID_ARGUMENT`. Validation happens before TCP endpoint access, opening a custom transport or native WebSocket construction. A signal already aborted when the Node or native WebSocket attempt starts keeps its existing precedence.

Each supported factory captures its timeout when connect starts and uses that value through the transport-to-session handoff. The shared session keeps its own validated numeric deadline. Changing the original options afterward does not change active operation timers. This is not a promise to snapshot every other option.

When a session store commits a QoS 1 or QoS 2 publication, the commit has its own `timeoutMs`. The PUBLISH write and the wait for PUBACK or PUBREC share a fresh `timeoutMs`. At QoS 2 the PUBREC commit and the PUBREL exchange also have separate time limits.

These are relative timeout budgets. They do not guarantee exact scheduling. `connectTimeoutMs` covers a whole attempt. A QoS 2 exchange and a graceful close have several steps, and each step can use `timeoutMs`. Event-loop stalls can delay timer callbacks.

The validation review added failing-before tests for TCP endpoint access, opening a custom transport and fractional native WebSocket timeouts. It also caught a browser handoff leak introduced by revalidating caller-mutated options after opening the socket. A regression now changes timeoutMs during each adapter's handshake and checks that the original attempt completes and disconnects.

The TimeoutAdmission model abstracts valid and invalid configuration, resource acquisition, one caller mutation and one operation. It checks admission before acquisition and reuse of the accepted deadline. Concrete tests cover actual numeric boundaries and adapter handoff. The model does not prove native timer behavior, callback fairness or physical socket cleanup.

With [enhanced authentication](authentication.md), the connection deadline includes preparing credentials, answering every challenge and checking the final proof. A renewal has a single deadline for all of those steps. It uses `timeoutMs` unless the call to `reauthenticate()` sets its own limit. A renewal that times out before the first AUTH leaves the connection usable.

Every other operation timeout retires the session in its timer callback. Pending publication, subscription and ping calls reject with the first timeout error. Create a new client factory for another connection attempt. A timed-out QoS 0 write may already have reached the broker.

Once disconnect starts, `drainTimeoutMs` bounds the wait for active QoS 1 and QoS 2 publications. The DISCONNECT write then has its own operation deadline. The outgoing publications' original timers no longer govern shutdown. [Drain and delivery outcomes](qos1-publish.md#disconnect-with-active-publications)

A connection attempt has a timer of its own. An operation can start while the CONNECT write is still pending, for example the PUBCOMP for a PUBREL that arrives with CONNACK, and it keeps the shorter `timeoutMs`.

The other operations of a session share a second timer. These are SUBSCRIBE, UNSUBSCRIBE, pings, QoS 1 and QoS 2 exchanges in both directions, waits for a session state commit and the DISCONNECT write. Each one has its own expiry. When the timer fires, the client ends the session for the oldest expired operation or sets the timer for the next expiry. Once disconnect starts, a publication can pass its expiry, and the timer still covers the operations after it. The timer stays set for up to `timeoutMs` after the last operation, so the next one can use it. In that time it keeps no session reference and does not hold a Node process open. [Measurements](measurements.md#shared-operation-deadline)

QoS 0 writes share a timer, with an expiry recorded for each write. A write that settles while the oldest pending expiry is already due triggers the same retirement. An idle timer keeps no session reference and stops holding the Node process open. Session retirement clears the timer. [Measurements](measurements.md#shared-qos-0-write-deadline)

Retirement creates one forced-close request. The transport close call runs in a later microtask. A throwing transport listener cleanup does not prevent the request, and a rejected close promise is observed. Pending publish, subscribe and ping failures do not wait for that promise. Opening and disconnect still await forced cleanup. A custom byte transport must settle its forced close promptly. An adapter that leaves this promise pending indefinitely can also leave opening or disconnect pending.

A deadline does not limit how many writes can be pending before it expires. The [publication limits](outgoing-admission.md) and the [native write budget](native-write-reserve.md) do that. [Memory limits](memory-limits.md) lists every queue with its limit.

## Keep Alive

`keepAlive` is an integer from 0 through 65,535 seconds. It defaults to 60, so a client that only receives notices a dead connection. An invalid value rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. A Server Keep Alive in CONNACK replaces the CONNECT value, and a Server Keep Alive of `0` turns automatic pings off. `session.connection.keepAlive` is the value in effect. `session.connection.serverKeepAlive` is what the broker sent, `0` when it sent none.

MQTT-3.1.2-20 allows at most the Keep Alive between two packets from the client. The client sends PINGREQ at the latest once three quarters of that time passed since its last completed write, which is 45 seconds by default. The last quarter covers a late timer and a slow write. A broker closes the connection after one and a half times the Keep Alive (MQTT-3.1.2-22).

A write does not read the clock, because that would add to the cost of each message. It sets a flag, and the client looks at the flag every quarter of the Keep Alive. When the flag is set, the idle time counts from the check before, so the PINGREQ after the last message goes out between half and three quarters of the Keep Alive. A client that sends nothing pings after three quarters. The first idle time counts from the start of the CONNECT write. A write that failed sets no flag. The client waits for PINGRESP until the operation timeout, or, without other traffic, until three quarters of the Keep Alive passed since the PINGREQ was written, whichever comes first. With the default `timeoutMs` of 3,000, the Keep Alive comes first only when the Keep Alive is below 4 seconds.

The client sends no PINGREQ before CONNACK, so the Keep Alive also limits the CONNECT. If the CONNECT write has not finished or CONNACK has not arrived when `keepAlive` has passed since the start of that write, the attempt ends with `ERR_MQTT_TIMEOUT`. If CONNACK arrives while the write is still pending, a Server Keep Alive in it replaces `keepAlive` for this limit too. `connectTimeoutMs` still applies, and the shorter of the two wins. With the default `connectTimeoutMs` of 30,000, only a `keepAlive` below 30 changes anything. With the default `keepAlive` of 60, a `connectTimeoutMs` above 60,000 does not extend the wait for CONNACK. A `keepAlive` of 0 adds no limit. The time to open the connection does not count.

Choose a `keepAlive` well above the slowest answer you expect from the broker. If CONNACK takes longer than that, expect every attempt to end with `ERR_MQTT_TIMEOUT`. A CONNACK that arrives just before the late timer runs still wins. The broker may have accepted each CONNECT, so it can publish the Will each time the client gives up. When CONNACK arrives late but within the limit, the PINGREQ is already due and goes out at once. The same happens when CONNACK carries a Server Keep Alive that has passed since the CONNECT.

There is one PINGRESP slot. A manual ping can wait on an automatic ping already in progress. A second manual ping still rejects while another manual ping owns the slot. If the idle deadline expires while a response is pending, the session closes without sending another ping. Traffic keeps moving the idle deadline while the operation timeout runs. Timeout retires the session and keeps the first error. Keep Alive continues through a QoS 1 drain and stops before the DISCONNECT write. Retirement also stops the idle timer. An effective value of `0` leaves automatic pings off.

A hidden browser tab can miss the idle deadline. [Page lifecycle](page-lifecycle.md#timers-in-a-hidden-tab) names a `keepAlive` that allows for it and describes how a reconnecting client is checked when the page returns. The [MQTT 5 profile](mqtt5-profile.md) records the Keep Alive requirements ledger, and [#16](https://github.com/dvkam/mqtt/issues/16) tracks remaining negotiated MQTT features.

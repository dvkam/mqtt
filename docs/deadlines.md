# Connection and operation deadlines

The built-in and custom byte transport factories accept timeoutMs as an integer from 1 through 2,147,483,647 milliseconds. Omitting it selects 3,000 milliseconds. Zero, negative values, fractions, NaN and infinities reject with RangeError. Validation happens before TCP endpoint access, opening a custom transport or native WebSocket construction. A signal already aborted when the Node or native WebSocket attempt starts keeps its existing precedence.

Each supported factory captures its timeout when connect starts and uses that value through the transport-to-session handoff. The shared session keeps its own validated numeric deadline. Changing the original options afterward does not change active operation timers. This is not a promise to snapshot every other option.

These are relative timeout budgets. They do not guarantee exact scheduling or a single end-to-end deadline across connection, acknowledgment and graceful close. Separate stages can each use the configured budget. Event-loop stalls can delay timer callbacks.

The validation review added failing-before tests for TCP endpoint access, opening a custom transport and fractional native WebSocket timeouts. It also caught a browser handoff leak introduced by revalidating caller-mutated options after opening the socket. A regression now changes timeoutMs during each adapter's handshake and checks that the original attempt completes and disconnects.

The TimeoutAdmission model abstracts valid and invalid configuration, resource acquisition, one caller mutation and one operation. It checks admission before acquisition and reuse of the accepted deadline. Concrete tests cover actual numeric boundaries and adapter handoff. The model does not prove native timer behavior, callback fairness or physical socket cleanup.

An operation timeout retires the session in its timer callback. Pending publication, subscription and ping calls reject with the first timeout error. Create a new client factory for another connection attempt. A timed-out QoS 0 write may already have reached the broker.

Once disconnect starts, `drainTimeoutMs` bounds the wait for active QoS 1 publications. The DISCONNECT write then has its own operation deadline. The outgoing publications' original timers no longer govern shutdown. [Drain and delivery outcomes](qos1-publish.md#disconnect-with-active-publications)

QoS 0 writes share a timer, with an expiry recorded for each write. A write that settles while the oldest pending expiry is already due triggers the same retirement. An idle timer keeps no session reference and stops holding the Node process open. Session retirement clears the timer. [Measurements](measurements.md#shared-qos-0-write-deadline)

Retirement creates one forced-close request. The transport close call runs in a later microtask. A throwing transport listener cleanup does not prevent the request, and a rejected close promise is observed. Pending publish, subscribe and ping failures do not wait for that promise. Opening and disconnect still await forced cleanup. A custom byte transport must settle its forced close promptly. An adapter that leaves this promise pending indefinitely can also leave opening or disconnect pending.

Byte and operation admission before the deadline remains part of #11. This retirement policy prevents repeated timed-out retries on one session; it does not bound a burst of concurrent writes before expiry. Incoming packet limits do not bound outgoing work. See [the tracked work](https://github.com/dvkam/mqtt/issues/11) before treating the preview as a fully bounded outgoing client.

## Keep Alive

`keepAlive` is an integer from 0 through 65,535 seconds. It defaults to 60, so a client that only receives notices a dead connection. An invalid value rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. A Server Keep Alive in CONNACK replaces the CONNECT value, and a Server Keep Alive of `0` turns automatic pings off. `session.connection.keepAlive` is the value in effect. `session.connection.serverKeepAlive` is what the broker sent, `0` when it sent none.

MQTT-3.1.2-20 allows at most the Keep Alive between two packets from the client. The client sends PINGREQ at the latest once three quarters of that time passed since its last completed write, which is 45 seconds by default. The last quarter covers a late timer and a slow write. A broker closes the connection after one and a half times the Keep Alive (MQTT-3.1.2-22).

A write does not read the clock, because that would add to the cost of each message. It sets a flag, and the client looks at the flag every quarter of the Keep Alive. When the flag is set, the idle time counts from the check before, so the PINGREQ after the last message goes out between half and three quarters of the Keep Alive. A client that sends nothing pings after three quarters. The first idle time counts from the start of the CONNECT write. The client sends nothing between CONNECT and CONNACK, so a Keep Alive shorter than that wait is not met. The PINGREQ then goes out as soon as the session is active. A write that failed sets no flag. The client waits for PINGRESP until the operation timeout or the next idle deadline, whichever comes first. With the default `timeoutMs` of 3,000, the idle deadline comes first only when the Keep Alive is below 4 seconds.

There is one PINGRESP slot. A manual ping can wait on an automatic ping already in progress. A second manual ping still rejects while another manual ping owns the slot. If the idle deadline expires while a response is pending, the session closes without sending another ping. Traffic keeps moving the idle deadline while the operation timeout runs. Timeout retires the session and keeps the first error. Keep Alive continues through a QoS 1 drain and stops before the DISCONNECT write. Retirement also stops the idle timer. An effective value of `0` leaves automatic pings off.

A hidden browser tab can miss the idle deadline. [Page lifecycle](page-lifecycle.md#timers-in-a-hidden-tab) names a `keepAlive` that allows for it and describes how a reconnecting client is checked when the page returns. The [MQTT 5 profile](mqtt5-profile.md) records the Keep Alive requirements ledger, and [#16](https://github.com/dvkam/mqtt/issues/16) tracks remaining negotiated MQTT features.

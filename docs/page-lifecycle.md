# Page lifecycle in the browser

A browser can hide a page, freeze it or keep it in the back-forward cache. While the page is away, its timers run late or not at all, and its WebSocket can close or stop answering. The clients listen for no page event. `watchPageLifecycle` from `durable-mqtt/browser` is an optional adapter that checks a [reconnecting client](reconnect.md) each time the page comes back. The other entries do not export it, and a bundle that does not import it does not contain it.

```ts
import { createBrowserClient, createReconnectingClient, watchPageLifecycle } from 'durable-mqtt/browser';

const client = createReconnectingClient(createBrowserClient, { url: 'wss://broker.example/mqtt', clientId: 'dashboard-7' });
const stopWatching = watchPageLifecycle(client, {
  onReturn(event) {
    console.log(event.trigger, event.outcome, event.awayMs);
  },
});
```

## What it does

The page goes away on a `visibilitychange` to `hidden`, a `freeze` or a `pagehide`. It comes back on the first `pageshow` with `persisted` true, `resume` or `visibilitychange` that finds it visible. An event that finds the page still hidden, such as the `resume` that Chromium fires before a restored page becomes visible, does not end the absence. The adapter listens for `pagehide` and `pageshow` on `window` and for the other three on `document`. A page that is hidden when the adapter starts counts as away. A `pageshow` with `persisted` false is the first load, and the adapter ignores it.

Each return runs one check:

1. When the absence was shorter than `checkAfterMs`, the check does nothing. `checkAfterMs` defaults to 0, so every return runs the steps below.
2. When the client waits for its retry timer, the adapter calls `client.retryNow()`, which clears the timer and starts the next attempt at once. A timer of a hidden page can run minutes late, so the attempt does not wait for it.
3. While an attempt opens, the adapter does nothing more. The attempt has its own `connectTimeoutMs` limit, 30 seconds by default. A page that returns while an attempt hangs on a dead network can wait that long, so set about 5,000 to 10,000 for a page on a mobile network.
4. When a session is connected, the adapter sends one ping on it. The client's `timeoutMs`, 3,000 milliseconds by default, bounds the ping. A session that answers stays. A ping that fails ends the session, as every failed ping does, and the adapter calls `retryNow()` so the next attempt does not wait for the backoff.

So a session that stopped answering while the page was away ends when the ping of the check passes its `timeoutMs`. Until then `session()` still returns it. A check that sends no ping, as in steps 1 to 3, does not set this limit. Every publish, subscribe and ping keeps its own `timeoutMs` deadline. A hidden tab can run that deadline late, as [timers in a hidden tab](#timers-in-a-hidden-tab) describes. A frozen page runs no timer, and its overdue timers run once it resumes. In Chromium 159, the WebSocket also failed when the page resumed, both after a freeze through DevTools and after a restore from the back-forward cache. So an operation that was pending through a freeze rejects as soon as the page runs again, with `ERR_MQTT_TRANSPORT` when the WebSocket failed first and with `ERR_MQTT_TIMEOUT` otherwise.

While a ping from an earlier check is pending, a new check sends no second ping. `retryNow()` starts no attempt while one is open, so the checks never start a second attempt or a second timer.

`onReturn` receives one event for each return once its check settled, which takes at most `timeoutMs`. `trigger` names the event that ended the absence. `awayMs` holds the milliseconds of `performance.now()` from the first event of the absence to that event. The monotonic clock can leave out time the device slept. `outcome` is one of these:

| Outcome | Meaning |
| --- | --- |
| `retried` | The check started an attempt, because the client was waiting or because a failed ping ended the session |
| `answered` | The session answered the ping |
| `ended` | The ping failed and no attempt started, because the client stopped or an attempt was already open |
| `connecting` | An attempt was open, so the adapter sent no ping |
| `stopped` | The client had stopped, also when it stopped with `exhausted` or `fatal` while the page was away |
| `skipped` | The absence was shorter than `checkAfterMs`, a ping from an earlier check was pending, or the ping rejected with `ERR_MQTT_CAPACITY` because a ping from the application waits for its PINGRESP |

A thrown error or a rejection from `onReturn` is ignored. An invalid `checkAfterMs` makes `watchPageLifecycle` throw `ERR_MQTT_INVALID_ARGUMENT`.

The adapter never disconnects. The function it returns removes the five listeners and stops `onReturn`, also for a check that is still running. Without `window` and `document`, as in a server render, the adapter listens for nothing and returns a function that does nothing.

## What a check costs

A ping can end a session that is healthy but slow. When the network wakes slower than `timeoutMs`, as a mobile radio can, the ping times out and the session ends without DISCONNECT. The broker then publishes the Will if one is set, and each QoS 1 publication in flight becomes uncertain. Any publish or subscribe the application sent at that moment would end the session the same way. A check can also start an attempt early, and that attempt counts toward a finite `maxAttempts`. Switching tabs often while the broker is down can use up this limit faster. The default has no limit. Raise `checkAfterMs` to skip the check after short absences. The adapter cannot give the ping a longer deadline than `timeoutMs`, because only the session can end itself and its ping deadline is `timeoutMs`. The default of 0 keeps every return checked, because `awayMs` can leave out a sleep of the device.

## Timers in a hidden tab

Chromium runs the timers of a hidden tab at most once a second. Once the tab was hidden for 5 minutes, it runs a chain of timers at most once a minute. A timer is part of a chain when it was set from the callback of another timer, five levels deep. The retry loop of a client whose attempts time out is such a chain. So is the deadline of an operation that the application starts from a `setInterval` callback.

So while the tab is hidden, a `timeoutMs` deadline can pass up to 1 second late. In a chain, a deadline or the retry timer can pass up to 1 minute late. The adapter does not shorten these waits, because it acts only on a return. On the return, the browser runs the overdue timers, and the check does one of two things:

- When the client waits for its retry timer, `retryNow()` starts the attempt at once.
- When an attempt is open, the check does nothing and reports `connecting`. The overdue deadline ends that attempt, and the client then waits its backoff delay before the next attempt. With the default `maxDelayMs`, that delay is 30,000 milliseconds at most.

The Keep Alive timer is such a chain as well, because each run arms the next. With the default `keepAlive` of 60, a PINGREQ is due at the latest 45 seconds after the last write. If it runs 1 minute late, the gap is 105 seconds, and a broker may close the connection after 90. A page that must stay connected while hidden can set `keepAlive` to 120 or more. The PINGREQ is then due after 90 seconds and runs within 150 seconds, before the 180 seconds that the broker allows.

On a phone the browser can go further and freeze the page. In [our checks on Android](#what-we-saw-in-browsers) Chromium did so 60 seconds after the user left the page. Every longer absence there ended the session, because the WebSocket failed when the page resumed, also when the broker still had the connection open. A frozen page sends no PINGREQ, so with a `keepAlive` above 0 the broker closes the connection after one and a half times that interval. It then handles the Will as after any lost connection. [The Will guide](will-message.md) says when it publishes one. A longer `keepAlive` postpones that and cannot prevent the freeze.

Firefox and Safari throttle the timers of hidden tabs by rules of their own. No check here measured them.

## Discarded tabs

A browser can discard a hidden tab to free memory. Chromium fires `pagehide` with `persisted` false, closes the WebSocket without DISCONNECT and drops the document. The broker then publishes the Will if one is set. When the user returns, the tab loads again, and `document.wasDiscarded` is true in the new document. Nothing of the old client is left, so the adapter has no return to check. The new document creates its client and connects once. A QoS 1 publication that was in flight is lost with the old document, because the [session state](reconnect.md) lives in memory.

## Pages in the back-forward cache

On a `pagehide` with `persisted` true, the adapter leaves the connection open. A reconnecting client cannot connect again after a disconnect, so a disconnect on `pagehide` would leave nothing to restore. Chromium on a desktop keeps such a page in the back-forward cache with its WebSocket. When the page is restored, the WebSocket fails, the session ends, and the adapter starts the next attempt at once. The cached page sends no PINGREQ, so the broker closes the connection after one and a half times the Keep Alive, 90 seconds by default, and publishes the Will if one is set. With `keepAlive: 0`, the broker counts the client as connected until the page is restored or evicted.

An application that must send DISCONNECT before the page enters the cache disconnects the client in its own `pagehide` handler, then creates a new reconnecting client and a new adapter in its `pageshow` handler.

## What we saw in browsers

| Browser | Seen when the page came back |
| --- | --- |
| Chromium 159 on Linux | The WebSocket failed after a freeze and after a restore from the back-forward cache. The client reconnected about 0.1 seconds after the return. |
| Firefox 159 and WebKit 27.2 on Linux | The builds under test do not use the back-forward cache, so the page loaded again and connected once. |
| Chromium 162 on Android 11 | The page kept its session for 30 seconds in the background. After 60 seconds Chromium froze it, and the client reconnected 0.14 to 0.17 seconds after the return. |
| Safari 27.3.1 on an iPhone | Safari closed the connection about 3 seconds after the page was hidden. The client reconnected 0.2 to 0.4 seconds after the return. With `resume: true` no message was missing, and six arrived twice at QoS 1. |

The tests cover no current Android phone, no Firefox on Android and no change between two networks. [Page lifecycle checks](../engineering/page-lifecycle-checks.md) has the steps, the versions and every result.

## System sleep

A visible page can sleep with the machine without a change of visibility, a `freeze` or a DOM `resume`. In a [Linux guest](system-sleep.md) the visible Electron renderer reported `retrying` with `ERR_MQTT_TRANSPORT` during suspend, even for the short sleep that the TCP connections survived. The page stayed visible. The adapter saw no return. After wake the retry timer continued, and `connected` followed. Forwarding [the main process notification](recipes/electron.md#wake-after-sleep) let the renderer start that retry sooner.

A browser can also keep a socket that no longer gets answers. Until a page event or an explicit check, the client relies on socket errors, operation deadlines and [Keep Alive](deadlines.md#keep-alive). A timer on a clock that stops in sleep can have most of its delay left at wake.

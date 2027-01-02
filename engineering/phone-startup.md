# Time to the first echo on a phone

On a OnePlus 2, durable-mqtt connected about 21 ms later than u8-mqtt and Opifex on a first visit. Most of the difference came after the WebSocket opened and after the broker answered CONNECT. Preparing CONNECT during the handshake shortened the first of those waits. It did little for the time at which the application received its first message.

## What the page did

On 30 December 2026, Chromium 162 on Android 11 opened a fresh foreground tab for each run. The [clients and broker](../docs/client-comparison.md#in-a-browser-on-a-phone) were the same as in the measurements with Mosquitto on the phone. We checked that [1b9fa39](https://github.com/dvkam/mqtt/tree/1b9fa39575590da80aad9e34edb44031c7692af8) produced the same browser module byte for byte.

After the module began to run, the page created one client, connected, published 64 bytes at QoS 1, waited for PUBACK, subscribed, waited for SUBACK and published again. We stopped the clock when the handler received the echo. These times include the adapter for each client. The page recorded the WebSocket events and calls to `send` as well as the times when promises settled.

On a first visit each module had a fresh URL and the server sent `Cache-Control: no-store`. On repeat visits the URL stayed fixed and the browser could cache the response for six hours. Three rounds primed the cache. The server received no module requests in the measured repeat visits and the browser reported zero bytes transferred. We kept Chromium open between runs. A broker restart interrupted the last round of the hint test before its first sample. We repeated the whole round.

The page ran one client at a time in shuffled order. The table gives medians in milliseconds over 12 first visits and six repeat visits per client. Script start means the first statement of the module. It excludes fetching and compilation before that statement.

| Interval | durable-mqtt | u8-mqtt | Opifex | MQTT.js |
| --- | ---: | ---: | ---: | ---: |
| First visit, socket open to CONNECT | 18.40 | 7.58 | 7.53 | 0.84 |
| First visit, CONNACK to connected | 14.95 | 8.00 | 6.86 | 20.80 |
| First visit, client creation to connected | 67.81 | 45.89 | 45.74 | 168.02 |
| First visit, script start to first echo | 98.79 | 81.50 | 78.17 | 274.65 |
| Repeat visit, client creation to connected | 54.10 | 37.03 | 40.89 | 155.37 |
| Repeat visit, script start to first echo | 90.32 | 67.58 | 68.08 | 215.62 |

On a first visit the extra time from client creation to connection was 21.73 ms against u8-mqtt (9.31 to 36.32) and 21.19 ms against Opifex (9.92 to 38.77). On a repeat visit it was 17.08 ms (13.65 to 22.72) and 16.25 ms (11.20 to 18.88). These are medians and ranges of differences within a round. A difference between two medians can give another number.

## What Chromium compiled

In three separate traces per client we counted `V8.CompileCode` events on the page's main thread from client creation through connection. The counts include the adapter and the measurement code. The elapsed time inside the events includes the cost of tracing, so we kept the traces separate from the timings above.

| Client | Events | Median ms (range) |
| --- | ---: | ---: |
| durable-mqtt | 133 | 44.09 (43.13 to 44.18) |
| u8-mqtt | 95 | 23.98 (23.55 to 24.24) |
| Opifex | 90 | 26.97 (26.51 to 27.21) |

In a trace of a repeat visit, V8 loaded compiled code from the cache. Before the socket constructor durable-mqtt needed one compilation instead of 35. It still needed 45 between socket open and CONNECT and another 45 from CONNACK until the connection promise settled. The two counts were the same on a first visit.

## Preparing CONNECT during the handshake

A prototype started the socket, encoded CONNECT and waited for the socket to open before sending it. It checked Clean Start and Session Expiry Interval again before sending. A second version also created the packet identifier pool, publication and subscription state and topic routes during the handshake.

The first six rounds with the local broker looked promising. Preparing the packet and state saved a median 16.86 ms from creation to first echo (4.18 to 23.68). That included an unexplained 5.36 ms saving after CONNACK. We then tried a slower connection and a repeat visit. For the slower connection a relay on the laptop waited 25 ms in each direction. The median time from sending CONNECT to receiving CONNACK was 63.60 ms including the USB tunnel.

Each row gives the median and range in milliseconds for the prototype minus the unchanged client in eight paired rounds. A negative value means the prototype took less time. Each build ran twice in each position. We repeated one incomplete round in full after a page timed out.

| Setting and preparation | Socket open to CONNECT | Creation to connected | Creation to first echo | Earlier echo |
| --- | ---: | ---: | ---: | ---: |
| Slower connection, packet | −5.57 (−17.37 to −1.53) | −1.31 (−17.13 to +26.29) | +1.70 (−28.97 to +32.75) | 4/8 |
| Slower connection, packet and state | −10.77 (−24.25 to −5.27) | −8.58 (−18.34 to −0.01) | −3.85 (−21.30 to +44.23) | 4/8 |
| Repeat visit, packet | −5.14 (−7.50 to −3.72) | −4.54 (−11.41 to +6.78) | −3.07 (−11.08 to +12.38) | 5/8 |
| Repeat visit, packet and state | −6.42 (−9.44 to −2.88) | −5.96 (−18.27 to +6.60) | −4.70 (−18.59 to +13.71) | 5/8 |

On the slower connection, preparing the packet added a median 2.87 ms from socket construction to open. Preparing the state as well added 6.05 ms from connection to the first echo. Neither version brought the echo forward consistently. The browser bundle grew by 187 gzip bytes with the packet alone and 295 with both changes. We kept the original order of work.

## Compiling the client before it runs

We tried `//# allFunctionsCalledOnLoad` on the first line of a file that contained the client and little else. [V8 has supported this hint since Chrome 136](https://v8.dev/blog/explicit-compile-hints). It asks Chromium to compile every function in the file up front. Other browsers without this feature ignore the comment. Applying it to a large application can waste both time and memory. The package does not add it.

On the same phone with the local broker, we added only the comment and a newline to the finished module. It contained the client, its adapter and the small workload. We ran eight rounds on first visits and eight on repeat visits. Each build ran twice in each position. In a separate trace of each build we counted 229 main-thread compilations between script start and the first echo without the hint and seven with it.

We measured from the module's `requestStart` to include transfer, compilation before the first statement and script evaluation. Each row gives the two medians in milliseconds and the paired change with its range. A negative change means the echo arrived earlier with the hint.

| Visit and starting point | Unchanged | Hint | Paired change | Earlier echo |
| --- | ---: | ---: | ---: | ---: |
| First, module request | 158.50 | 146.35 | −2.70 (−29.72 to +8.25) | 6/8 |
| First, end of response | 138.62 | 129.76 | −8.15 (−34.55 to +9.43) | 6/8 |
| First, script start | 104.49 | 52.24 | −50.04 (−60.86 to −43.98) | 8/8 |
| Repeat, module request | 116.90 | 83.61 | −35.06 (−49.71 to −18.10) | 8/8 |
| Repeat, end of response | 101.08 | 68.15 | −37.11 (−44.01 to −24.14) | 8/8 |
| Repeat, script start | 89.36 | 44.84 | −47.05 (−52.45 to −32.64) | 8/8 |

On the first visit, measuring only from script start misses 44.21 ms of extra work between the end of the response and the first statement (26.30 to 53.42). We found no clear gain on that visit. On repeat visits the extra wait was 9.72 ms (5.06 to 13.81), and the first echo arrived earlier in all eight rounds. A second unchanged copy differed from the first by +5.98 ms from request to first echo on repeat visits (−19.04 to +20.34).

The result applies to this file on one phone. An application can try the same hint with another MQTT client, so the comparison above uses the ordinary output for all four clients.

[The browser guide](../docs/browser-client.md#compiling-the-client-at-page-load) shows how to keep the comment in a Vite build.

## Individual runs

The [times for each run](baseline/phone-startup.jsonl) are in milliseconds relative to script start. Subtract the starting column from the ending column for each interval. For example, `connect` is the call to send CONNECT and `connected` is the resolution of the connection promise. The first comparison recorded no module request or response times.

The two preliminary series also included a version that prepared only a plain CONNECT (`plain`) and, for the local broker, one that restored the usual encoder on the first write (`once`). The `resume` series used the reconnecting client with a username and a fresh client ID. The `packet` and `resources` builds prepared CONNECT alone and CONNECT with state, respectively. In the last two series `control` was another copy of durable-mqtt, `hint` added only the comment and `split` left out the broker packet encoders. Each of the four builds occupied each position twice per series.

To reproduce the paired request times for the compile hint, run this from the checkout root with Python 3.

```sh
python3 - <<'PY'
import json
from decimal import Decimal
from statistics import median

with open('engineering/baseline/phone-startup.jsonl') as source:
    runs = [json.loads(line, parse_float=Decimal) for line in source]
for series in ('bundle-first', 'bundle-repeat'):
    times = {(r['round'], r['build']): r['firstEcho'] - r['requestStart']
             for r in runs if r['series'] == series}
    changes = [times[i, 'hint'] - times[i, 'durable-mqtt'] for i in range(1, 9)]
    print(series, *(round(f(changes), 2) for f in (median, min, max)))
PY
```

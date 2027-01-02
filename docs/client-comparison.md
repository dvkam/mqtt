# Comparison with other MQTT clients

We compared durable-mqtt, MQTT.js 5.18.1, u8-mqtt 0.6.7 and Opifex 2.4.7 over TCP on Node and over WebSocket in [a phone browser](#in-a-browser-on-a-phone). We also compared durable-mqtt with MQTT.js in [React Native](#in-react-native). All of them used MQTT 5. We measured memory use on Node and in React Native. For how the behavior differs from MQTT.js, see [the migration guide](migrate-from-mqttjs.md).

## Results

On Node with Nagle's algorithm off, durable-mqtt sent more messages per second than MQTT.js in 15 of 16 rounds at QoS 0, 15 of 16 at QoS 1 and 13 of 16 at QoS 2. At QoS 1 the median advantage within a round was 5.8% against MQTT.js and 1.9% against Opifex. The throughput ranges of all three clients overlap at every QoS.

Opifex had the highest median throughput at QoS 0 and QoS 2. At QoS 0 the median of its p50 latencies was lower too, 0.053 ms against 0.061 ms, even though durable-mqtt had the lower p50 in 9 of 16 rounds. In 47 of 48 rounds durable-mqtt used less CPU time per message than Opifex. It had the lowest median CPU time and p99 latency at every QoS. At each QoS even its highest sample of bytes per message was lower than the lowest sample for any other client.

### Changes within each round

Each percentage is the median change from the other client to durable-mqtt with Nagle off. For each round we divide the result of durable-mqtt by the other client's result and subtract one. Higher throughput is better. Lower CPU time, latency and allocation are better. The parentheses count rounds where durable-mqtt did better. For an even number of runs, both tables use the lower of the two middle values.

| QoS | Other client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | MQTT.js | +17.9% (15 of 16) | -26.0% (16 of 16) | -17.9% (12 of 16) | -19.5% (15 of 16) | -58.5% (16 of 16) |
| 0 | u8-mqtt | +70.0% (16 of 16) | -57.5% (16 of 16) | -39.1% (16 of 16) | -38.3% (16 of 16) | -49.4% (16 of 16) |
| 0 | Opifex | -3.3% (5 of 16) | -23.0% (16 of 16) | -3.1% (9 of 16) | -6.8% (13 of 16) | -59.7% (16 of 16) |
| 1 | MQTT.js | +5.8% (15 of 16) | -9.1% (15 of 16) | -15.6% (14 of 16) | -6.3% (11 of 16) | -53.5% (16 of 16) |
| 1 | u8-mqtt | +93.2% (16 of 16) | -56.5% (16 of 16) | -53.3% (16 of 16) | -50.2% (16 of 16) | -50.6% (16 of 16) |
| 1 | Opifex | +1.9% (10 of 16) | -14.4% (15 of 16) | -16.8% (12 of 16) | -15.4% (11 of 16) | -56.8% (16 of 16) |
| 2 | MQTT.js | +9.9% (13 of 16) | -13.7% (16 of 16) | -43.4% (16 of 16) | -52.6% (15 of 16) | -35.5% (16 of 16) |
| 2 | Opifex | -0.8% (7 of 16) | -10.3% (16 of 16) | -29.1% (14 of 16) | -45.1% (16 of 16) | -43.6% (16 of 16) |

### Results for each client

The parentheses give the lowest and highest run. Rows with Nagle on have three runs and the rest have sixteen.

| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | durable-mqtt | 37,965 (32,097 to 44,256) | 20.7 µs | 0.061 ms | 0.100 ms | 4,398 (4,321 to 4,532) |
| 0 | MQTT.js | 32,082 (29,080 to 35,174) | 27.5 µs | 0.071 ms | 0.119 ms | 10,676 (10,475 to 10,845) |
| 0 | MQTT.js, Nagle on | 32,515 (30,552 to 34,859) | 28.2 µs | 0.076 ms | 0.123 ms | 10,623 (10,568 to 10,659) |
| 0 | u8-mqtt | 22,636 (21,435 to 25,748) | 47.3 µs | 0.097 ms | 0.155 ms | 8,697 (8,495 to 8,880) |
| 0 | u8-mqtt, Nagle on | 27,742 (25,422 to 29,562) | 39.7 µs | 0.096 ms | 0.166 ms | 8,713 (8,702 to 8,865) |
| 0 | Opifex | 39,961 (33,458 to 42,024) | 26.0 µs | 0.053 ms | 0.111 ms | 10,885 (10,761 to 11,156) |
| 0 | Opifex, Nagle on | 42,438 (38,063 to 43,092) | 24.0 µs | 0.070 ms | 0.123 ms | 11,950 (11,855 to 12,008) |
| 1 | durable-mqtt | 24,086 (22,115 to 25,661) | 40.3 µs | 0.087 ms | 0.154 ms | 7,923 (7,763 to 8,075) |
| 1 | MQTT.js | 22,343 (19,803 to 24,396) | 45.0 µs | 0.100 ms | 0.186 ms | 16,978 (16,617 to 17,333) |
| 1 | MQTT.js, Nagle on | 707 (696 to 711) | 227.2 µs | 41.146 ms | 41.962 ms | 22,108 (21,799 to 22,682) |
| 1 | u8-mqtt | 12,017 (10,306 to 13,754) | 92.7 µs | 0.174 ms | 0.305 ms | 15,706 (13,817 to 17,210) |
| 1 | u8-mqtt, Nagle on | 676 (661 to 678) | 427.0 µs | 41.997 ms | 42.599 ms | 19,844 (19,358 to 20,915) |
| 1 | Opifex | 22,544 (20,811 to 25,542) | 48.3 µs | 0.109 ms | 0.183 ms | 18,380 (18,059 to 18,568) |
| 1 | Opifex, Nagle on | 701 (697 to 702) | 226.1 µs | 41.186 ms | 42.068 ms | 22,107 (20,556 to 22,620) |
| 2 | durable-mqtt | 12,026 (10,996 to 13,479) | 80.7 µs | 0.131 ms | 0.256 ms | 18,778 (18,543 to 19,306) |
| 2 | MQTT.js | 10,905 (9,106 to 12,264) | 92.1 µs | 0.223 ms | 0.409 ms | 29,123 (28,367 to 29,898) |
| 2 | MQTT.js, Nagle on | 635 (628 to 638) | 454.7 µs | 42.250 ms | 43.074 ms | 37,038 (36,345 to 37,276) |
| 2 | Opifex | 12,076 (11,253 to 13,106) | 89.4 µs | 0.192 ms | 0.342 ms | 33,272 (32,590 to 34,215) |
| 2 | Opifex, Nagle on | 638 (633 to 639) | 437.2 µs | 42.546 ms | 43.751 ms | 37,957 (37,005 to 39,680) |

The rows with Nagle's algorithm on show how the other three clients open their socket when the application changes nothing. The algorithm holds a small packet back until the broker's delayed TCP acknowledgment arrives, which takes about 41 ms on Linux. With this workload they then exchange only about 700 messages per second at QoS 1 and 640 at QoS 2, because each burst waits for the one before it. MQTT.js and u8-mqtt let the application turn the algorithm off. Opifex has no option for it, so the script replaces its `connectMQTT` method to reach the socket. This client always turns it off.

## Why the timing changed

The [earlier run](https://github.com/dvkam/mqtt/blob/a2786ed0721dc519944884f4316adfc29657c4b0/docs/baseline/client-comparison.jsonl) put MQTT.js and Opifex ahead at QoS 1, with 20,549 and 20,293 messages per second against 17,638 for durable-mqtt. The median CPU time per message was also higher for durable-mqtt at 60.9 µs against 56.2 µs and 58.5 µs. Even then durable-mqtt beat MQTT.js on throughput in 10 of 16 rounds. A median for each client can give a different order from a median of comparisons within rounds.

That run timed bursts for half a second. In a separate check on the same laptop, we recorded ten consecutive half-seconds after the original warm-up on each of five connections per client. On the old build, median CPU time on Node's background threads fell from 14.1 µs per message in the first half-second to 4.1 µs in the fourth. It also fell for MQTT.js and Opifex.

Even in the fourth half-second the old build varied from 15,778 to 31,962 messages per second. Combining the last seven half-seconds narrowed that range to 21,083 to 26,181. With that window the [old build](https://github.com/dvkam/mqtt/tree/a2786ed0721dc519944884f4316adfc29657c4b0) and the [build tested here](https://github.com/dvkam/mqtt/tree/131178751d0abea5ce4efd11b927e8fa70dcc8df) reached medians of 24,042 and 24,334.

In a separate series of half-second runs the main thread's average clock speed ranged from 2.1 to 3.5 GHz. The earlier run did not record clock speeds or CPU time by thread, so we cannot tell how much each affected its result.

The broker limits these speeds too. In a separate QoS 1 check with 32 messages per burst, Mosquitto needed six reads and two writes for each echo with every client. With durable-mqtt, MQTT.js and Opifex the broker used about 39 µs of CPU time per message while the whole exchange took about 40 to 45 µs per message. The broker and the client can run at the same time.

## How the test works

Each client sends 64-byte messages to a topic it subscribes to. The script warms up with 700 ms of bursts, 100 ms of single messages and another 1.5 seconds of bursts. For throughput and process CPU time it then runs for 3.5 seconds in bursts of 32. The next burst starts when every publish in the last one finished and every message came back. Latencies come from one second of sending one message at a time. Because u8-mqtt 0.6.7 sends packet identifier zero when its counter wraps, its QoS 1 measurements each start on a fresh connection and stop at 60,000 publications if they reach that limit first. The largest of these samples contained 48,160 messages.

The V8 heap sampler runs for a further half-second of bursts. It covers the whole process, including the socket, both directions and the small adapter that gives every client the same interface. It can miss the storage behind byte arrays. [Memory limits](memory-limits.md) measures heap and buffers together.

The runs used Node 26.13.0 and Mosquitto 2.0.22 with `set_tcp_nodelay true`, `max_inflight_messages 0` and `max_queued_messages 0` on a two-core i7-7500U laptop. Other programs ran on it too. The script shuffles the order in each round with a fixed seed because a fixed order can give one client the slower state of the machine every time. [The raw results](baseline/client-comparison.jsonl) include the number of messages and measured burst time for each of the 200 runs.

## Starting and connecting

This matters most for a process that sends a few messages and exits, and on a slow machine. The table compares this client with MQTT.js 5.18.1 over TCP.

| Measurement | durable-mqtt | MQTT.js |
| --- | ---: | ---: |
| Import the package | 42.8 ms (39.7 to 64.0) | 45.7 ms (44.9 to 55.8) |
| First connection | 8.6 ms (8.3 to 13.1) | 67.8 ms (65.9 to 88.7) |
| Process start to the first PUBACK | 103 ms (100 to 131) | 166 ms (161 to 206) |
| CPU time until then | 121 ms (118 to 155) | 243 ms (230 to 291) |
| Memory of the process at that point | 61.1 MiB (60.8 to 61.2) | 83.7 MiB (83.0 to 84.6) |
| Connections per second, one after another | 2,787 (2,262 to 2,826) | 2,268 (2,245 to 2,290) |
| CPU time for each of them | 454 µs (444 to 553) | 522 µs (515 to 527) |
| V8 heap for each idle connection | 14.3 KiB (14.3 to 14.3) | 14.1 KiB (14.1 to 14.2) |
| Memory for each idle connection | 52.5 KiB (52.5 to 56.1) | 59.2 KiB (59.2 to 66.5) |

The first five rows come from a process that imports the client, connects once and publishes at QoS 1. The next two open 2,000 connections one after another. The last two divide the growth of a process by the 500 connections that it holds open. Every cell is a median, the lower of the two middle runs when their number is even, with the lowest and the highest run in parentheses. There were 12 starts, three runs of 2,000 connections and two idle runs for each client. The ranges for importing and for one connection after another overlap, so neither client is clearly better there. Two idle runs are too few to rank the memory of an idle connection.

This client imports its modules as separate files. One bundled file took 15 ms to import instead of 34 ms in a trial on the same laptop. The package does not do that, because it saves the time once for each process and needs a second build. [#178](https://github.com/dvkam/mqtt/issues/178)

An application waits on the event loop while a client handles messages. In a trial of three runs for each client, which has no script here, a process that received about 45,000 small QoS 0 messages per second saw a 99th percentile delay of 1.07 ms with this client and 1.06 ms with MQTT.js, measured with a timer of 1 ms.

## In a browser on a phone

With the broker on the phone, durable-mqtt handled more echoes per second than MQTT.js in all 12 rounds at every QoS. The median gains within a round were 47.8%, 68.1% and 120.4% at QoS 0, 1 and 2. Against Opifex the gains were 37.5%, 5.7% and 5.6%. At QoS 1, Opifex had the lower p99 latency in seven of the 12 rounds.

With the broker on the laptop, the USB tunnel limited all four clients to about 450 to 520 echoes per second at QoS 0. At QoS 1 durable-mqtt was about level with Opifex over USB. Its median change was -2.8% and it won five of 12 rounds. Its p99 was higher than both MQTT.js and Opifex there.

On 30 December 2026, Chromium 162 on a OnePlus 2 with Android 11 and a Snapdragon 810 ran the same [build of durable-mqtt](https://github.com/dvkam/mqtt/tree/131178751d0abea5ce4efd11b927e8fa70dcc8df) and the same versions of the other clients as the Node test. The broker was Mosquitto 2.1.4 on the phone or 2.0.22 on the laptop. The script shuffled the clients in each round. The broker ran with `max_inflight_messages 0`, which makes Mosquitto 2.1.4 log a warning for each QoS 1 and 2 message. In a separate check with 1000 instead, MQTT.js was about 3% faster in the median and durable-mqtt changed by about 1%. The Opifex adapter requested the `mqtt` WebSocket subprotocol and treated a PUBACK with no matching subscribers as a successful publish.

### Messages per second

Each cell gives the median and range of 12 runs. All phone tables average the two middle values when the count is even. The [360 runs](baseline/phone-comparison.jsonl) include rates before rounding.

| Test | QoS | durable-mqtt | MQTT.js | u8-mqtt | Opifex |
| --- | ---: | ---: | ---: | ---: | ---: |
| USB echo | 0 | 509 (490 to 520) | 486 (464 to 518) | 466 (445 to 487) | 464 (453 to 484) |
| USB echo | 1 | 1,986 (715 to 2,164) | 1,487 (426 to 1,525) | 1,487 (348 to 1,519) | 2,139 (647 to 2,250) |
| USB echo | 2 | 1,266 (382 to 1,284) | 576 (169 to 580) | n/a | 1,177 (323 to 1,214) |
| Local echo | 0 | 4,264 (2,063 to 4,560) | 2,939 (1,115 to 4,006) | 2,338 (709 to 2,579) | 3,022 (1,493 to 4,213) |
| Local echo | 1 | 2,406 (1,656 to 2,604) | 1,437 (1,056 to 1,532) | 1,471 (1,437 to 1,487) | 2,290 (1,957 to 2,330) |
| Local echo | 2 | 1,232 (1,107 to 1,274) | 558 (194 to 581) | n/a | 1,169 (639 to 1,195) |
| Local send | 0 | 29,534 (13,680 to 30,992) | 29,621 (11,033 to 30,553) | 7,002 (2,147 to 7,211) | 7,429 (2,870 to 7,628) |
| Local send | 1 | 5,525 (2,274 to 5,656) | 1,912 (725 to 2,019) | 2,929 (896 to 3,070) | 3,073 (2,191 to 4,081) |

### Changes within each echo round

After three seconds of bursts and half a second of single echoes to warm up, the page spent three seconds sending bursts of 32 numbered 64-byte messages. It waited for all publishes to finish and all echoes to arrive in order before the next burst. The p50 and p99 come from two more seconds of single echoes. As in the [Node comparison](#changes-within-each-round), each percentage is the median change from the other client to durable-mqtt. The parentheses count rounds where durable-mqtt did better.

Both CPU columns give changes in CPU time per message during bursts. The first covers the page's main thread. The second covers the full renderer and browser processes together, including that thread. The phone sometimes stopped counting CPU time when its faster cores were online. We sampled the main thread five times a second. We dropped a run's CPU readings if at least two intervals had fewer than 60% of the ticks at the 80th percentile for that run. That left 11 of 132 USB runs, 48 of 132 local echo runs and 20 of 96 send runs with `null` CPU values. Some comparisons have only three usable pairs. All runs count for throughput, and every echo run counts for latency.

| Broker | QoS | Other client | Messages per second | Main thread CPU | Renderer and browser CPU | p50 | p99 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| USB | 0 | MQTT.js | +4.1% (10 of 12) | -18.6% (12 of 12) | -8.6% (12 of 12) | -9.4% (9 of 12) | -18.4% (11 of 12) |
| USB | 0 | u8-mqtt | +8.1% (12 of 12) | -24.6% (11 of 11) | -39.1% (11 of 11) | -14.8% (12 of 12) | -23.4% (12 of 12) |
| USB | 0 | Opifex | +8.9% (12 of 12) | -7.1% (11 of 12) | -33.3% (12 of 12) | -5.1% (8 of 12) | -6.2% (8 of 12) |
| USB | 1 | MQTT.js | +36.8% (12 of 12) | -40.3% (11 of 11) | -47.2% (11 of 11) | -5.1% (11 of 12) | +13.2% (4 of 12) |
| USB | 1 | u8-mqtt | +37.4% (12 of 12) | -42.3% (9 of 9) | -30.8% (9 of 9) | -13.5% (12 of 12) | -1.5% (7 of 12) |
| USB | 1 | Opifex | -2.8% (5 of 12) | -8.2% (11 of 11) | -9.9% (10 of 11) | +1.9% (5 of 12) | +9.1% (2 of 12) |
| USB | 2 | MQTT.js | +119.8% (12 of 12) | -54.8% (9 of 9) | -56.6% (9 of 9) | -36.5% (12 of 12) | -75.8% (12 of 12) |
| USB | 2 | Opifex | +7.1% (12 of 12) | -4.1% (8 of 9) | -9.8% (9 of 9) | -43.3% (12 of 12) | -74.6% (12 of 12) |
| Local | 0 | MQTT.js | +47.8% (12 of 12) | -28.0% (11 of 11) | -20.3% (10 of 11) | -17.6% (12 of 12) | -15.9% (10 of 12) |
| Local | 0 | u8-mqtt | +84.2% (12 of 12) | -52.0% (11 of 11) | -52.6% (11 of 11) | -28.6% (12 of 12) | -18.5% (10 of 12) |
| Local | 0 | Opifex | +37.5% (12 of 12) | -35.3% (10 of 10) | -40.2% (10 of 10) | -4.0% (11 of 12) | -0.9% (7 of 12) |
| Local | 1 | MQTT.js | +68.1% (12 of 12) | -43.0% (3 of 3) | -52.6% (3 of 3) | -21.1% (10 of 12) | -21.9% (10 of 12) |
| Local | 1 | u8-mqtt | +63.9% (12 of 12) | -43.3% (5 of 5) | -37.6% (5 of 5) | -37.7% (10 of 12) | -19.0% (10 of 12) |
| Local | 1 | Opifex | +5.7% (11 of 12) | -10.5% (3 of 3) | -13.8% (3 of 3) | -3.9% (9 of 12) | +6.1% (5 of 12) |
| Local | 2 | MQTT.js | +120.4% (12 of 12) | -56.1% (3 of 3) | -58.2% (3 of 3) | -40.1% (12 of 12) | -39.4% (12 of 12) |
| Local | 2 | Opifex | +5.6% (11 of 12) | -4.0% (4 of 4) | -9.6% (4 of 4) | -37.7% (12 of 12) | -37.7% (12 of 12) |

### Sending without a subscription

At QoS 0 durable-mqtt was about level with MQTT.js on throughput, but used 18.7% more CPU time per message across the renderer and browser. It used more in all nine usable pairs. A [later build](#after-later-changes) sends faster than MQTT.js and uses less. At QoS 1 it sent more messages per second than MQTT.js and u8-mqtt in every round and more than Opifex in 11 of 12.

The broker ran on the phone. After two seconds of warmup, the page sent bursts of 32 for 3.5 seconds, starting each burst in a new task after the preceding publishes finished. At QoS 0 it also waited for a QoS 1 acknowledgment every 2,048 messages so the broker could catch up.

| QoS | Other client | Messages per second | Main thread CPU | Renderer and browser CPU |
| ---: | --- | ---: | ---: | ---: |
| 0 | MQTT.js | +1.2% (7 of 12) | -0.5% (5 of 9) | +18.7% (0 of 9) |
| 0 | u8-mqtt | +333.3% (12 of 12) | -77.6% (9 of 9) | -81.5% (9 of 9) |
| 0 | Opifex | +300.5% (12 of 12) | -61.4% (5 of 5) | -76.1% (5 of 5) |
| 1 | MQTT.js | +189.4% (12 of 12) | -67.3% (4 of 4) | -66.6% (4 of 4) |
| 1 | u8-mqtt | +88.5% (12 of 12) | -53.7% (12 of 12) | -51.1% (12 of 12) |
| 1 | Opifex | +79.9% (11 of 12) | -49.8% (11 of 12) | -48.0% (11 of 12) |

### Cold start to the first echo

From the start of script evaluation, durable-mqtt took longer than u8-mqtt and Opifex to receive its first echo and less time than MQTT.js. The clock included connecting, waiting for a QoS 1 PUBACK, subscribing and publishing the first message to that subscription. It excluded downloading the script. The script saw a new renderer process ID in 262 of 264 runs.

The table gives the median and range in milliseconds across all tested QoS levels, with 36 starts per client and broker location except for u8-mqtt, which had 24.

| Test | durable-mqtt | MQTT.js | u8-mqtt | Opifex |
| --- | ---: | ---: | ---: | ---: |
| USB echo | 264 (230 to 303) | 298 (262 to 591) | 237 (196 to 262) | 238 (181 to 289) |
| Local echo | 104 (90 to 131) | 283 (249 to 586) | 75 (64 to 100) | 74 (62 to 90) |

Pairing starts at the same QoS in the same round gives these changes in time to the first echo. The parentheses count faster starts for durable-mqtt.

| Broker | Against MQTT.js | Against u8-mqtt | Against Opifex |
| --- | ---: | ---: | ---: |
| USB | -10.4% (33 of 36) | +10.3% (1 of 24) | +12.8% (6 of 36) |
| Local | -64.5% (36 of 36) | +35.1% (1 of 24) | +37.1% (0 of 36) |

### After later changes

On 31 December 2026 the same phone compared a [later build](https://github.com/dvkam/mqtt/tree/1001f21abdca909d262af245909b0c4dcbcc2241) of durable-mqtt with the [build before it](https://github.com/dvkam/mqtt/tree/3534386) and with the same versions of the other clients. The later build encodes a QoS 0 PUBLISH and acknowledgments directly and allocates less for each message. The method is the one described above, with eight rounds for the broker on the phone and six rounds over USB. This series has no QoS 1 send test and no QoS 2 test over USB. The [212 runs](baseline/phone-comparison-1001f21.jsonl) include rates before rounding. In 28 of them the phone stopped counting CPU time, so they have `null` CPU values and only count for rates and latency.

At QoS 0 the later build sent about 40% more messages per second than the build before it, with about 29% less CPU time on the main thread. It is no longer level with MQTT.js there but ahead of it in seven of eight rounds. In that one round the phone ran durable-mqtt on its slower cores. Echoes changed little. The range covers runs on the slower and on the faster cores, so the change within each round is the better comparison.

| Test | QoS | Later build | Build before | MQTT.js | u8-mqtt | Opifex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Local send | 0 | 42,012 (17,103 to 42,430) | 29,346 (21,416 to 30,060) | 30,680 (18,578 to 31,075) | 7,146 (6,555 to 7,241) | 7,387 (2,862 to 7,460) |
| Local echo | 0 | 4,297 (2,075 to 5,626) | 4,261 (1,702 to 5,311) | 3,290 (1,104 to 4,014) | 2,624 (718 to 2,703) | 3,032 (1,468 to 4,270) |
| Local echo | 1 | 2,563 (875 to 2,735) | 2,463 (758 to 2,520) | 1,411 (442 to 1,519) | 1,462 (393 to 1,491) | 2,253 (731 to 2,342) |
| Local echo | 2 | 1,315 (406 to 1,347) | 1,242 (979 to 1,267) | 562 (406 to 572) | n/a | 1,192 (370 to 1,212) |
| USB echo | 0 | 515 (504 to 529) | 518 (504 to 534) | 477 (446 to 489) | 461 (441 to 490) | 468 (453 to 483) |
| USB echo | 1 | 746 (740 to 2,218) | 1,329 (690 to 2,084) | 466 (425 to 1,499) | 376 (343 to 1,539) | 1,402 (627 to 2,210) |

Each cell of the next table is the median change of messages per second within a round, from the other client to the later build. The parentheses count the rounds where the later build did better.

| Test | QoS | Build before | MQTT.js | u8-mqtt | Opifex |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local send | 0 | +40.1% (7 of 8) | +36.6% (7 of 8) | +488.0% (8 of 8) | +470.2% (8 of 8) |
| Local echo | 0 | +0.3% (4 of 8) | +39.4% (7 of 8) | +73.0% (7 of 8) | +39.1% (7 of 8) |
| Local echo | 1 | +3.8% (8 of 8) | +81.5% (8 of 8) | +75.3% (8 of 8) | +13.0% (8 of 8) |
| Local echo | 2 | +5.3% (5 of 8) | +133.2% (7 of 8) | n/a | +10.2% (5 of 8) |
| USB echo | 0 | -2.2% (2 of 6) | +7.7% (6 of 6) | +11.6% (6 of 6) | +11.1% (6 of 6) |
| USB echo | 1 | +4.7% (4 of 6) | +59.9% (6 of 6) | +98.5% (6 of 6) | +6.1% (4 of 6) |

The CPU time per message fell most for sending. Against the build before it, the later build took 28.6% less on the main thread and 34.6% less in the renderer and browser together, over seven usable pairs. Against MQTT.js it took 26.6% and 19.3% less over eight. For echoes at QoS 0 and 1 the main thread changed by -0.3% to -4.8% against the build before it, and the renderer and browser together by -1.9% to -3.0%. At QoS 2 only five pairs were usable. There the main thread changed by +0.9% and the renderer and browser together by +20.9%, and the later build took less in two of the five.

The cold start did not improve. The first PUBACK came after 87 ms with the broker on the phone, and after 84 ms with the build before it. Within a round the later build was 3.3% slower in the median and faster in ten of 24 starts. Over USB it was 3.8% slower and faster in five of 12. The first echo still takes longer than with u8-mqtt and Opifex.

## In React Native

On an Android phone, durable-mqtt handled more messages per second than MQTT.js in all 12 rounds of every test except one round at QoS 2. The smallest median lead was 3.2%, when both sent QoS 0 bursts on a timer over the same native socket. The other median leads ranged from 61% to more than tenfold.

We compared whole integrations, each with its client, transport and settings. durable-mqtt used [the transport from our guide](recipes/react-native.md#add-the-transport) over `react-native-nitro-websockets` 1.5.0. We tested MQTT.js 5.18.1 with React Native's built-in WebSocket and with the same Nitro module. durable-mqtt [cannot use the built-in WebSocket](support.md#react-native).

### Messages per second in React Native

The phone moves the JavaScript thread between its small and big cores, and the rate then differs by a factor of about two to three. A median over all runs would mostly show which cores a client happened to get. Each cell therefore gives the median for one kind of core and the number of runs.

| Test | QoS | Cores | durable-mqtt | MQTT.js, built-in WebSocket | MQTT.js, Nitro |
| --- | ---: | --- | ---: | ---: | ---: |
| Echo | 0 | small | 2,331 (3) | 604 (2) | 999 (3) |
| Echo | 0 | big | 4,881 (9) | 1,078 (10) | 1,780 (9) |
| Echo | 1 | small | 682 (8) | 269 (7) | 281 (8) |
| Echo | 1 | big | 2,131 (4) | 699 (5) | 859 (4) |
| Echo | 2 | small | 288 (5) | 142 (4) | 130 (5) |
| Echo | 2 | big | 887 (7) | 352 (8) | 423 (7) |
| Echo of 8,192 bytes | 1 | small | 535 (7) | 40 (8) | 294 (8) |
| Echo of 8,192 bytes | 1 | big | 1,739 (5) | 74 (4) | 823 (4) |
| Send | 0 | small | 3,704 (4) | 2,009 (5) | 2,519 (4) |
| Send | 0 | big | 9,377 (8) | 3,597 (7) | 5,123 (8) |
| Send | 1 | small | 2,414 (7) | 555 (6) | 851 (7) |
| Send | 1 | big | 5,342 (5) | 997 (6) | 1,620 (5) |
| Paced send | 0 | small | 1,741 (12) | 1,076 (12) | 1,679 (12) |

The next table compares runs within each round. Each percentage is the median change from MQTT.js to durable-mqtt, and the parentheses count the rounds in which durable-mqtt was faster.

| Test | QoS | Against the built-in WebSocket | Against Nitro |
| --- | ---: | ---: | ---: |
| Echo | 0 | +346.7% (12 of 12) | +172.2% (12 of 12) |
| Echo | 1 | +153.6% (12 of 12) | +146.7% (12 of 12) |
| Echo | 2 | +147.6% (11 of 12) | +111.1% (12 of 12) |
| Echo of 8,192 bytes | 1 | +1,273.1% (12 of 12) | +87.5% (12 of 12) |
| Send | 0 | +158.4% (12 of 12) | +83.0% (12 of 12) |
| Send | 1 | +339.7% (12 of 12) | +212.3% (12 of 12) |
| Paced send | 0 | +61.2% (12 of 12) | +3.2% (12 of 12) |

After each burst of 32, the paced test waits for a zero-delay timer. React Native schedules it on a frame boundary, so the rate includes the wait for the next frame.

### Delay, start and memory

Every cell is a median over the 12 rounds. For each startup time we first took the median of the seven tests in each round.

| Measurement | durable-mqtt | MQTT.js, built-in WebSocket | MQTT.js, Nitro |
| --- | ---: | ---: | ---: |
| One message and its echo, QoS 0 | 2.00 ms | 8.58 ms | 1.76 ms |
| One message and its echo, QoS 1 | 2.86 ms | 51.07 ms | 5.57 ms |
| One message and its echo, QoS 2 | 1.71 ms | 77.58 ms | 4.14 ms |
| Loading the client to connected | 48 ms | 558 ms | 571 ms |
| Loading the client to the first echo | 53 ms | 586 ms | 579 ms |
| Hermes heap after the QoS 1 echo | 0.80 MB | 9.46 MB | 9.50 MB |
| Hermes bytes allocated per QoS 1 echo | 5,190 | 26,701 | 22,658 |
| Process memory after the QoS 1 echo | 70.3 MiB | 88.0 MiB | 83.6 MiB |

durable-mqtt had the better value in all 12 rounds of each row, with one exception. For one message at QoS 0 it was faster than MQTT.js on Nitro in eight of 12 rounds, although its overall median is higher. That is no clear difference. At QoS 2 durable-mqtt passes a message to the application when the PUBLISH arrives, while MQTT.js waits for the PUBREL. The timer stops once the publish has completed and the application has received the echo. At QoS 2 it does not wait for the last PUBCOMP for the incoming message.

The two rows about loading start inside a running application and do not include the start of the application itself. Process memory is one reading of the proportional set size at the end of a run.

We compare CPU time only for rounds in which both clients ran on the small cores, because the counter of this phone is wrong on the big ones. For QoS 1 echoes, the median reduction in process CPU time per message was 74.5% against MQTT.js on the built-in WebSocket (seven pairs) and 58.2% against MQTT.js on Nitro (eight pairs).

### How the React Native test works

On 30 December 2026 we ran one release build with React Native 0.89.1 and Hermes on the OnePlus 2 with Android 11. Mosquitto 2.1.4 ran on the same phone with `max_inflight_messages 1000`. All clients used MQTT 5 with a Receive Maximum of 32. We disabled automatic reconnection in MQTT.js. [Commit df41ef1](https://github.com/dvkam/mqtt/tree/df41ef10085da6714ad04140c9c93d2164d0e9dd) is the build of durable-mqtt.

Each run was a new process with two seconds of warmup and 3.5 seconds of bursts of 32 messages. Messages had 64 bytes unless the table says otherwise. The echo tests with 64 bytes then sent one message at a time for at least 1.5 seconds. A random order with a recorded seed decided which test and client came next. We wrote down the measures and the wording rules before the first run. No run failed.

[The raw results](baseline/react-native-comparison.jsonl) hold all 420 runs. They include 168 runs of two identical copies of an earlier transport, which made one native call per write. [The measurements of joined writes](measurements.md#joining-writes-on-react-native) compare them with the transport of the guide. The build of the test application is not in this repository.

This is one old phone with the broker on it. We have not measured iOS, a debug build or a broker behind a mobile network.

## What the numbers leave out

- The echo tests checked that each message arrived once, in order and with its original length. No client lost a message in those tests.
- u8-mqtt has no QoS 2. Its `pub` throws a `TypeError` at QoS 0 in this version, so the script calls its internal `_send` method there.
- This client enforces a deadline for each publish and a limit on unfinished ones. MQTT.js and Opifex have neither. [Memory limits](memory-limits.md) shows what happens when the link is slower than the application.
- The package sizes are in [bundle size](bundle-size.md), and the decoders are compared in [the codec comparison](../engineering/codec-comparison.md).

## Run it

For the Node comparison, start a broker and install the packed client with the others in a new directory. The script takes about 14 minutes with the default eight rounds on this laptop. The command below uses sixteen rounds to match the tables and takes about 26 minutes.

```sh
pnpm build
work=$(mktemp -d)
printf '{"private":true,"type":"module"}\n' > "$work/package.json"
pnpm pack --pack-destination "$work"
npm install --prefix "$work" --ignore-scripts --no-audit --no-fund "$work"/*.tgz mqttjs@npm:mqtt@5.18.1 u8-mqtt@0.6.7 @seriousme/opifex@2.4.7
mkdir "$work/bench" "$work/experiments"
cp test/bench/client-comparison.ts "$work/bench/"
cp test/experiments/latencies.ts "$work/experiments/"
MQTT_PORT=1883 MQTT_TEST_ROUNDS=16 node "$work/bench/client-comparison.ts"
```

[The script](../test/bench/client-comparison.ts) runs each client in a fresh process. It prints the tables on stdout and one JSON record per run on stderr.

The table about starting and connecting comes from a second script, which takes less than a minute. Copy it to the same `bench` directory.

```sh
cp test/bench/connection-costs.ts "$work/bench/"
MQTT_PORT=1883 node "$work/bench/connection-costs.ts"
```

Each measurement has its own process and prints one line of JSON. [The script](../test/bench/connection-costs.ts)

# Measurement records

Keep workload, environment, tool versions, individual observations, summary and reproduction commands with each experiment. State what the measurement excludes. Record changed validation or ownership rules before comparing speed. Raw profiler output stays in local research files or CI artifacts unless a checked-in fixture is needed to reproduce a regression.

| Work                                   | Record                                                                                                    | Scope                                                                                                |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Pinned upstream comparison             | [Baseline data](baseline/results.jsonl) and [runner](baseline/measure.mjs)                                | Initial Node and browser reference workloads                                                         |
| Packed bundle sizes | [Measurements and limits](bundle-size.md) | Minified and gzip bytes for the browser clients, codec and Node TCP client |
| Performance gate | [Method and limits](performance-gate.md) | Throughput, p99 latency, allocation and delivery against a bare socket in CI |
| Four MQTT clients | [Speed and memory over TCP](client-comparison.md) | This client, MQTT.js, u8-mqtt and Opifex at each QoS |
| Starting and connecting | [Import, first message, repeated and idle connections](client-comparison.md#starting-and-connecting) | This client and MQTT.js over TCP |
| Starting in a phone browser | [Time to the first echo](phone-startup.md) | Compilation on first and repeat visits, preparing CONNECT and a Chromium compile hint |
| Memory under sustained pressure | [Slow link, slow reader and cut link](memory-limits.md#sustained-pressure) | Peak and remaining memory of the Node TCP client, with MQTT.js in the same scenarios |
| Recovery after an outage | [Dropped and silent links](reconnect.md#prepare-for-an-outage) | Refused and repeated QoS 1 readings and the time to catch up, with MQTT.js in the same outages |
| Portable codec                         | [Codec measurements](codec.md#initial-measurements)                                                       | Encoding and decoding a 256-byte payload; three-run medians                                          |
| Four MQTT 5 codecs | [Fixed packets, runner and observations](codec-comparison.md) | Node and Chromium throughput, adapter cost, sampled allocations and retained bytes |
| Application consumption                | [Queue comparison](message-stream-comparison.md)                                                          | Callback, iterator and Web Streams delivery; queue accounting and ownership                          |
| Fixed-rate delivery allocation         | [Burst profiles](fixed-rate-delivery-allocation.md)                                                       | Node and Chromium allocation stacks and separate unprofiled queue age                                |
| Ready message batches                  | [Batch comparison](ready-message-batches.md)                                                              | Iterator dispatch counts, allocation samples and oldest delivered age                                |
| Packed ready batches                   | [Browser network probe](packed-batch-network.md)                                                          | Oldest live backlog, control latency, dispatch and cleanup across three engines                      |
| Native TCP socket delay | [Six paired TLS observations](baseline/native-socket-delay.md) | Installed-artifact comparison of native buffering defaults; five echoes per session |
| WebSocket transport                    | [WS/WSS comparison](websocket-comparison.md)                                                              | TLS, proxy, bufferedAmount admission and close observations                                          |
| WebSocketStream | [Prototype against the browser client](websocket-comparison.md#websocketstream) | Failure outcomes, echo rate and latency, and the bytes sent to a page that takes nothing, in Chromium |
| Receive-limit validation               | [8 November observations](baseline/receive-validation-measurements.md)                                    | Individual broker smoke timings, browser delivery and fixture bundle sizes                           |
| Bounded Node framing                   | [Individual measurements](baseline/node-framing-measurements.md) and [design](node-framing-experiment.md) | Compact assembly, streaming gate and native reference                                                |
| Node parser occupancy                  | [Individual observations](baseline/node-framing-occupancy.md)                                             | Native fragment bytes/items and compact assembly capacity; no allocation or timing claim             |
| Mixed traffic preview                  | [Six observations](baseline/mixed-traffic-probe.md) and [method](mixed-traffic-probe.md)                  | QoS 0 bursts, capacity rejection, ping, subscriptions, delayed echoes and same-process metrics       |
| Property decoding | [Three runs before and after](property-decoding.md#measurements) | Node decode throughput for packets with and without properties; no allocation or browser measurement |
| Parallel delivery | [Slow handlers and control packets](#parallel-delivery) | QoS 1 deliveries with one or four handlers, and the QoS 0 mixed traffic probe |
| Bursts over TCP and TLS | [One write for the packets of one turn](#one-write-for-the-packets-of-one-turn) | Instructions for each publish at two payload sizes |
| Awaited publishes | [Each publish or groups of 32](#awaited-qos-0-publishes) | Instructions and CPU time for each publish, with MQTT.js |
| Reading and writing over TCP | [One read buffer and one promise for each write](#one-read-buffer-and-one-promise-for-each-write) | Instructions for each message and memory for each connection |
| Joined acknowledgments | [QoS 1 messages that arrive in bursts](#joined-acknowledgments) | Rate, CPU time and instructions for each received message, with MQTT.js |
| Inbound receive window | [Receive Maximum over a 20 ms link](#inbound-receive-window) | QoS 1 and QoS 2 delivery rate for five values, with MQTT.js at the same values |
| Packet identifier allocator            | [Set and bitset observations](baseline/packet-id-allocator.md)                                            | Sparse and nearly full occupancy, five repetitions per variant                                       |

The compact runner now uses the private production decoder described in [TCP packet input](tcp-packet-input.md) and [Node WebSocket packet input](websocket-packet-input.md). Historical prototype runs remain pinned in the measurement record. Decoder-only throughput excludes the input helper, session and native socket.

Local timing observations do not become CI thresholds automatically. CI fails on the limits of the [bundle size check](bundle-size.md) and the [performance gate](performance-gate.md). #56 owns portable encoder allocation profiling. #75 owns the Node framing comparison and adoption decision. A passing protocol exchange or a small bundle does not establish a general performance advantage.

The [PUBLISH encoding comparison](publish-encoding-measurements.md) records unprofiled Node and Chromium timings, V8 allocation samples, and the isolated codec bundle for the single-frame assembly.

## Packed echo and V8 profiles

Build and pack the baseline and candidate. Install each tarball and the pinned `ws` peer into its own clean directory. Start [the pinned Mosquitto fixture](../test/packed/mosquitto-container.sh) with [the benchmark configuration](../test/bench/mosquitto.conf). Use the same runtime and broker for each side. The configuration sets `set_tcp_nodelay true` so the broker's TCP Nagle delay does not dominate the two responses in a QoS 1 echo.

```sh
MQTT_TEST_PORT=18882 bash test/bench/packed-echo.sh /path/to/baseline /path/to/candidate
MQTT_TEST_PORT=18882 MQTT_TEST_QOS=1 bash test/bench/packed-echo.sh /path/to/baseline /path/to/candidate
MQTT_TEST_WS_URL=ws://127.0.0.1:18881/mqtt node test/bench/packed-browser-echo.ts /path/to/baseline /path/to/candidate
```

The TCP script runs five pairs in alternating order. Each fresh process checks inbound QoS 1, then measures 10,000 sequential echoes by default. It publishes and subscribes at QoS 0 unless `MQTT_TEST_QOS=1` selects QoS 1 for both directions. Each sample waits for the publish and checks the echoed topic, payload and QoS. At QoS 1 the client waits for the broker's PUBACK and sends its own PUBACK after the echo handler returns. Older QoS 1 results from this script used a QoS 0 subscription and are not comparable. Run both packages with the same script.

The output reports echo throughput and nearest-rank p50, p90, p95, and p99 round-trip latency. Preserve the individual observations, artifact versions, broker digest, and machine load. Compare medians and ranges. The probe includes client and broker work, and its sequential requests do not exercise burst capacity or browser delivery.

For a separate instruction count on Linux, use the same installed consumers and broker with [the optional counter](../test/bench/packed-instructions.py). It needs Python 3, `perf`, GNU `timeout` and `kernel.perf_event_paranoid` at 1 or lower. It runs outside CI.

```sh
MQTT_TEST_PORT=18882 MQTT_TEST_QOS=1 python3 test/bench/packed-instructions.py /path/to/baseline /path/to/candidate
```

The counter runs all six orders of the baseline, a copy of the baseline and the candidate. Each fresh Node process warms up with 10,000 operations. It then measures 200,000 in-memory publishes or 20,000 TCP echoes at QoS 0 or 1. `MQTT_TEST_QOS` defaults to 0 and `MQTT_TEST_ITERATIONS` overrides both measured counts. The script counts user instructions on the Node main thread during the loop, excluding the kernel, other threads and the broker. It prints each round, medians and ranges for instructions per operation and for percentage changes paired by round. Compare the candidate's change with the variation between the two identical builds.

For wire counts, copy [the TCP byte bench](../test/bench/wire-bytes.ts) into each installed consumer and run it with the same broker. It prints sent and received MQTT bytes by packet and field, checks the delivery of every payload, and excludes TCP, IP and TLS overhead. Compare the baseline with neither setting and the candidate with a cap of 3, which covers all topics in the mixed workload.

```sh
MQTT_TEST_PORT=18882 node /path/to/baseline/wire-bytes.ts
MQTT_TEST_PORT=18882 MQTT_OUTBOUND_TOPIC_ALIAS_MAXIMUM=3 node /path/to/candidate/wire-bytes.ts
```

To measure both directions, use a broker that sends Topic Aliases when the client advertises a limit, such as EMQX 6.1.1. The baseline and candidate must use the same broker. The harness fails if the option is enabled but the broker sends no compact PUBLISH.

```sh
docker run --rm -p 127.0.0.1:18884:1883 "$(bash test/packed/emqx-container.sh --image)"
MQTT_TEST_PORT=18884 node /path/to/baseline/wire-bytes.ts
MQTT_TEST_PORT=18884 MQTT_OUTBOUND_TOPIC_ALIAS_MAXIMUM=3 MQTT_INBOUND_TOPIC_ALIAS_MAXIMUM=3 node /path/to/candidate/wire-bytes.ts
```

The Chromium script opens a fresh browser per run. Its separate workload subscribes at QoS 0 for both publish levels. It serves the installed package's bundle on a cross-origin-isolated loopback page. It checks 25 fresh MQTT connects and disconnects, then checks 1,000 warmup echoes and 10,000 measured echoes per publish QoS. Set `MQTT_BROWSER_PROFILE_DIR` to run separate candidate CPU and allocation sampling instead of the paired timings. The connection timing starts before factory construction and ends after CONNACK. The disconnect timing ends when the client releases the session. With 25 samples, p99 equals the maximum in each process.

For a separate profile, copy `test/packed/broker.mjs` into the installed consumer and run the same workload with one diagnostic at a time.

```sh
MQTT_TEST_PORT=18882 MQTT_TEST_ITERATIONS=10000 node --cpu-prof --cpu-prof-dir=/path/to/profiles /path/to/candidate/broker.mjs
MQTT_TEST_PORT=18882 MQTT_TEST_ITERATIONS=10000 node --heap-prof --heap-prof-dir=/path/to/profiles /path/to/candidate/broker.mjs
MQTT_TEST_PORT=18882 MQTT_TEST_ITERATIONS=10000 node --trace-opt --trace-deopt /path/to/candidate/broker.mjs > /path/to/profiles/v8.log
```

Use the CPU or allocation profile to pick a call site before investigating object shapes or type feedback in the V8 trace. Recheck a candidate with the profiler off and the same packet validation, byte ownership and ordering. Log the result under [#178](https://github.com/dvkam/mqtt/issues/178). Open a linked issue when a measured bottleneck needs its own change.

### CONNACK, disconnect drain and WebSocket message limits

On 25 November 2026, the signed `07b9b7b` baseline and a local candidate with the fixes under #149, #147 and #150 plus the shared forced close ran on the same Xeon Platinum 8573C cloud host. The host exposed five logical CPUs with a four-CPU cgroup quota. Node was 26.13.0 with V8 14.6.202.34-node.40. Chromium was 156.0.8078.79 with V8 15.6.75.27. Mosquitto 2.0.22 used the pinned digest in the fixture and the benchmark configuration above. The load average before the paired runs was 0.60 over one minute.

Every run completed its checked echoes. TCP measured 50,000 echoes per run and publishing QoS. Chromium measured 10,000 after warmup. Each number is the median of five run results, with its range in parentheses. Each latency column is in milliseconds.

| Client and publish QoS | Package | Echoes/s | p50 | p90 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Node TCP, 0 | Baseline | 21,871 (21,124 to 23,728) | 0.039 (0.038 to 0.039) | 0.060 (0.055 to 0.063) | 0.088 (0.081 to 0.091) | 0.195 (0.188 to 0.217) |
| Node TCP, 0 | Candidate | 20,384 (16,029 to 23,515) | 0.039 (0.038 to 0.049) | 0.070 (0.055 to 0.076) | 0.105 (0.078 to 0.117) | 0.240 (0.181 to 0.500) |
| Node TCP, 1 | Baseline | 17,834 (14,128 to 19,177) | 0.043 (0.042 to 0.050) | 0.076 (0.070 to 0.087) | 0.114 (0.103 to 0.133) | 0.260 (0.253 to 0.424) |
| Node TCP, 1 | Candidate | 19,427 (17,138 to 21,091) | 0.043 (0.041 to 0.044) | 0.070 (0.064 to 0.078) | 0.103 (0.092 to 0.111) | 0.238 (0.227 to 0.255) |
| Chromium WS, 0 | Baseline | 3,821 (3,139 to 3,993) | 0.220 (0.215 to 0.270) | 0.380 (0.335 to 0.450) | 0.465 (0.410 to 0.530) | 0.815 (0.740 to 1.165) |
| Chromium WS, 0 | Candidate | 3,582 (3,290 to 3,764) | 0.230 (0.215 to 0.255) | 0.415 (0.380 to 0.425) | 0.505 (0.465 to 0.605) | 1.245 (0.865 to 1.990) |
| Chromium WS, 1 | Baseline | 2,438 (2,213 to 2,669) | 0.355 (0.310 to 0.380) | 0.580 (0.535 to 0.605) | 0.685 (0.670 to 0.775) | 1.445 (1.105 to 1.925) |
| Chromium WS, 1 | Candidate | 2,459 (2,187 to 2,628) | 0.350 (0.330 to 0.355) | 0.585 (0.560 to 0.670) | 0.695 (0.660 to 1.005) | 1.170 (0.980 to 2.335) |

The measurements overlap for each client and QoS. The variation leaves the candidate's effect on steady echo throughput and tail latency inconclusive. The browser connect medians were 110.595 ms and 110.620 ms. Browser disconnect medians were 0.630 ms and 0.775 ms. These connect and disconnect measurements used an idle session with zero active publications.

With broker defaults, a separate 50-echo Node QoS 1 calibration measured 43.989 ms p50. Setting `set_tcp_nodelay true` on the same broker image measured 0.137 ms. These two calibration runs explain why the 50,000-echo test with broker defaults reached its 60-second process deadline. The table uses the low-latency setting on both sides.

The separate 200,000-echo Node QoS 0 CPU run had 8,847 samples. Idle accounted for 4,189 and native `writeBuffer` for 2,762. `wireCodec.variable` had 67 direct samples and `validateTopic` had 44. The separate Chromium profile across QoS 0 and QoS 1 had 14,024 samples. Idle accounted for 7,416 and browser writer calls for 1,419. `validateTopic` had 221 direct samples. Chromium allocation sampling counted 14.6 MB at `validateTopic` across 42,000 checked echoes including warmup. This sampled estimate includes objects collected during the run. The Node `--heap-prof` snapshot includes surviving allocations and module startup, so it cannot estimate total bytes allocated per echo.

A separate Node optimization trace recorded 13 wrong-map deoptimizations across packet handling, encoding, stream writes, and cleanup. Topic validation, encoding, and the core send path each appeared once. The trace does not establish a repeated steady cost from shape changes. The next comparison targets the topic validation allocations identified in the browser profile.

### WebSocket bursts

On 29 December 2026, five pairs of runs compared the WebSocket clients before and after they [joined the packets of one turn](design-decisions.md#several-packets-in-one-websocket-message) into one message. Each run publishes bursts of 32 messages of 20 bytes and starts the next burst when all of them came back. The runs used Node 26.13.0, Chromium 159.0.8154.6 and the pinned Mosquitto 2.0.22 fixture on a laptop with an i7-7500U, which has two cores. The cells are medians, with the lowest and the highest run in parentheses.

| Client | QoS | One message for each packet | Joined |
| --- | ---: | ---: | ---: |
| Node, messages per second | 0 | 40,709 (37,223 to 43,052) | 48,176 (45,308 to 66,181) |
| Node, messages per second | 1 | 30,973 (29,701 to 32,012) | 33,554 (33,404 to 35,674) |
| Node, CPU time per message | 0 | 26.1 µs (25.3 to 28.5) | 21.8 µs (15.8 to 22.2) |
| Node, CPU time per message | 1 | 38.6 µs (37.4 to 39.6) | 32.3 µs (31.1 to 32.5) |
| Node, sampled bytes per message | 0 | 5,675 (5,616 to 5,733) | 4,432 (4,391 to 4,479) |
| Node, sampled bytes per message | 1 | 9,156 (9,123 to 9,174) | 8,024 (8,002 to 8,055) |
| Chromium, messages per second | 0 | 6,461 (5,647 to 7,230) | 11,083 (9,517 to 14,515) |
| Chromium, messages per second | 1 | 4,338 (4,124 to 4,375) | 5,420 (5,325 to 5,454) |

Before the change, `WebSocket.send` took 22% of the busy time of the page in a CPU profile. The broker still sends each message back in its own WebSocket message, so the receiving half costs the same.

A single publication sends the same bytes at the same moment as before. In the Node runs, one publication at a time took 62.6 µs of CPU time (60.5 to 67.9) before and 64.7 µs (60.3 to 66.6) after at QoS 0. At QoS 1 it took 80.4 µs (69.3 to 82.6) before and 72.2 µs (54.8 to 77.0) after. The runner first warms the single path up. Without that, the new version looked about 14% slower at this step, because its bursts had run the socket's send code far less often.

A further run loaded both versions and a second copy of the old one into one process and alternated between them in blocks of 500 publications, in random order. The medians were 57.5, 57.9 and 57.6 µs of CPU time at QoS 0 for the old version, the new one and the copy, and 72.7, 72.8 and 72.7 µs at QoS 1. The same comparison in one Chromium page gave round trips of 342, 343 and 342 µs at QoS 0, and 488, 489 and 484 µs at QoS 1.

```sh
MQTT_TEST_WS_URL=ws://127.0.0.1:18881/mqtt node bench/packed-websocket-burst.ts
MQTT_TEST_WS_URL=ws://127.0.0.1:18881/mqtt node test/bench/packed-browser-echo.ts /path/to/baseline /path/to/candidate
```

For Node, copy the [runner](../test/bench/packed-websocket-burst.ts) and `test/experiments/latencies.ts` to `bench` and `experiments` directories next to the installed package. The [Chromium script](../test/bench/packed-browser-echo.ts) reports the bursts after the echoes of each QoS.

### Connection loss

[The connection loss test](../test/bench/connection-loss.ts) runs two resumed sessions behind a relay. The publisher sends at QoS 1 and QoS 2, and the relay cuts connections at random, also in the middle of a packet. The test fails when an acknowledged message is missing or arrives with another QoS, when a message overtakes another one of its QoS or when a publish never settles. It counts QoS 2 messages that arrive twice and does not fail for them, because [Mosquitto](qos2.md#a-message-that-mosquitto-delivers-twice) and [EMQX](qos2.md#a-message-that-emqx-delivers-twice) can repeat them.

The broker must keep an unlimited queue for a disconnected client, because a full queue drops messages. [The configuration](../test/bench/connection-loss.conf) sets that for Mosquitto. Start the pinned image from the checkout root and leave it running.

```sh
MQTT_BROKER_DIR="$PWD/test/bench" bash test/packed/mosquitto-container.sh -c "$PWD/test/bench/connection-loss.conf"
```

[Install the tarball](../README.md#try-the-preview) in an ESM project. Copy `test/bench/connection-loss.ts` to its `bench` directory and `test/experiments/random.ts` to its `experiments` directory, then run both seeds there.

```sh
MQTT_TEST_SEED=1 node bench/connection-loss.ts
MQTT_TEST_SEED=2 node bench/connection-loss.ts
```

`MQTT_TEST_PORT` names another port than 18882. For EMQX, start the container with `EMQX_MQTT__MAX_MQUEUE_LEN=infinity`.

Two seeds of 20 seconds each, on 29 December 2026 under Node 26.13.0:

| Broker | Broken connections | Acknowledged at QoS 1 and QoS 2 | Missing | Out of order | QoS 2 messages that arrived twice |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mosquitto 2.0.22 | 302 and 262 | 107,199 and 110,921 | 0 | 0 | 0 |
| EMQX 6.1.1 | 142 and 157 | 26,156 and 31,206 | 0 | 0 | 2 and 0 |

The table gives no throughput comparison, because EMQX closed many connections itself. [EMQX 6.1.1 limitations](packed-broker.md#emqx-611-limitations)

### Inbound receive window

On 28 December 2026, one client received messages of 64 bytes through a proxy that adds 20 ms to each round trip, for five values of `receiveMaximum`. The default is 16. The runs used Node 26.13.0 and the pinned Mosquitto 2.0.22 fixture on a laptop with an i7-7500U, which has two cores. MQTT.js 5.18.1 ran the same workload with the same Receive Maximum. Each cell shows two runs in messages per second.

| Receive Maximum | QoS 1, mqtt | QoS 1, MQTT.js | QoS 2, mqtt | QoS 2, MQTT.js |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 45, 45 | 45, 45 | 23, 23 | 22, 22 |
| 8 | 362, 363 | 260, 288 | 184, 183 | 136, 133 |
| 16 | 732, 667 | 505, 583 | 357, 367 | 278, 269 |
| 64 | 2,875, 2,889 | 2,553, 2,450 | 1,474, 1,458 | 1,304, 1,276 |
| 512 | 13,398, 15,443 | 13,768, 18,304 | 9,975, 10,090 | 9,473, 8,944 |

A QoS 1 message takes one round trip and a QoS 2 message takes two. The rate at small values therefore follows the Receive Maximum divided by that time. At 512 the round trip would allow 25,600 QoS 1 messages per second, and neither client reaches it. The publisher and the proxy run in the same process as the receiver, so that row shows the limit of the machine and not of the receiver alone. The whole process used 399 and 429 µs of CPU time per QoS 1 message at 64 with this client, and 331 and 306 µs with MQTT.js.

```sh
MQTT_TEST_QOS=1 MQTT_TEST_RECEIVE_MAXIMUM=64 node bench/inbound-window.ts
```

Copy the [runner](../test/bench/inbound-window.ts) to a `bench` directory next to the installed package. The broker configuration needs `max_queued_messages 0` and `max_inflight_messages 0`. Set `MQTT_TEST_MQTTJS` to the entry of an installed MQTT.js to compare it, and `MQTT_TEST_RTT_MS` to change the round trip.

### Joined acknowledgments

On 29 December 2026 a packed TCP client received QoS 1 messages of 64 bytes from a peer in another process, which wrote each burst at once and waited for its PUBACKs. The build with [joined acknowledgments](qos1-receive.md#flow-control) at commit 19a2ba1 ran against the build before it, commit 95d1a05, and MQTT.js 5.18.1. The Receive Maximum was the length of the burst. The runs used Node 26.13.0 on loopback on a laptop with an i7-7500U, which has two cores. Other programs ran on it too. Each cell shows the median of three rotated runs and their range.

| Messages in a burst | Handler | Client | Messages/s | CPU µs per message |
| ---: | --- | --- | ---: | ---: |
| 32 | sync | before | 46,243 (37,626 to 46,721) | 23.0 (22.3 to 27.7) |
| 32 | sync | joined | 101,335 (88,211 to 144,269) | 8.3 (5.5 to 8.5) |
| 32 | sync | MQTT.js | 51,696 (51,142 to 55,912) | 18.6 (18.3 to 19.4) |
| 32 | async | before | 44,918 (36,669 to 48,418) | 23.7 (21.3 to 24.6) |
| 32 | async | joined | 94,822 (86,384 to 115,097) | 8.7 (6.9 to 9.2) |
| 32 | async | MQTT.js | 42,320 (35,939 to 45,421) | 23.0 (21.1 to 26.5) |
| 4 | sync | before | 27,903 (25,098 to 29,443) | 33.9 (29.3 to 36.2) |
| 4 | sync | joined | 38,217 (38,048 to 39,640) | 21.5 (20.9 to 21.6) |
| 4 | sync | MQTT.js | 26,980 (24,192 to 28,487) | 31.8 (30.8 to 32.8) |
| 1 | sync | before | 12,518 (12,185 to 14,523) | 58.7 (56.9 to 65.2) |
| 1 | sync | joined | 12,248 (9,254 to 14,696) | 67.3 (56.7 to 76.8) |
| 1 | sync | MQTT.js | 13,230 (12,280 to 14,104) | 59.1 (55.9 to 64.4) |

The async handler waits for one resolved promise. The ranges for single messages overlap, so the timing is inconclusive there.

Time varies on a shared machine, and the number of CPU instructions varies less. `perf stat` counted them for the whole process at two message counts, and the difference divided by the added messages leaves out the start. The table gives the medians of three runs of the same builds.

| Messages in a burst | Client | User instructions per message | Kernel instructions per message |
| ---: | --- | ---: | ---: |
| 32 | before | 25,681 | 18,119 |
| 32 | joined | 14,585 | 1,494 |
| 32 | MQTT.js | 38,003 | 17,858 |
| 1 | before | 35,948 | 33,819 |
| 1 | joined | 37,880 | 34,014 |
| 1 | MQTT.js | 50,606 | 34,174 |

A message that arrives alone costs about 3 percent more instructions than before.

The gain needs messages that arrive together. Mosquitto 2.0.22 writes each message with a system call of its own. With Mosquitto the change lowered the PUBACK writes from 1.0 to between 0.2 and 0.3 per message, and the CPU time stayed within the variation between runs. MQTT.js leaves Nagle's algorithm on. The runner turns it off for MQTT.js, because its PUBACKs otherwise wait for the peer's TCP and it received 748 messages per second.

```sh
mkdir -p "$consumer/bench"
cp test/bench/inbound-burst.ts "$consumer/bench/"
MQTT_TEST_BURST=32 node "$consumer/bench/inbound-burst.ts" peer &
MQTT_TEST_BURST=32 MQTT_TEST_HANDLER=async node "$consumer/bench/inbound-burst.ts"
perf stat -e instructions:u,instructions:k env MQTT_TEST_BURST=32 MQTT_TEST_ITERATIONS=32000 node "$consumer/bench/inbound-burst.ts"
```

Set `MQTT_TEST_MQTTJS` to the entry of an installed MQTT.js to compare it.

### Parallel delivery

On 29 December 2026 a packed TCP client received 128 QoS 1 messages from a second client through Mosquitto 2.0.22 on loopback. Each handler waited for a 10 ms timer. The receiver pinged the broker throughout the run, waiting 10 ms after each response. The table gives all three delivery rates from the start of publishing until the last handler finished, and the medians of the three per-run ping percentiles in milliseconds. Each run used Node 26.13.0 on a two-core i7-7500U.

| Receive Maximum | Concurrent deliveries | Messages/s | Ping p50 | Ping p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 91, 88, 88 | 0.74 | 1.34 |
| 8 | 1 | 93, 95, 93 | 0.61 | 1.40 |
| 8 | 4 | 367, 367, 379 | 0.38 | 2.71 |
| 64 | 1 | 93, 93, 94 | 0.64 | 0.94 |
| 64 | 4 | 370, 370, 366 | 0.48 | 1.94 |

With one handler the rate stayed close to one message per 10 ms even with a larger window. Four independent waits overlapped. This measures a timer delay and excludes database contention, CPU-intensive work and time to the last PUBACK. The shorter runs had about 32 pings each, so their p99 is the slowest ping.

The [mixed traffic probe](mixed-traffic-probe.md) uses QoS 0, which never consumes receive credit. For comparison, each TCP run below made 250 bursts, received 2,000 echoes and completed 250 pings or subscriptions. It used the same machine and runtime, with a scripted peer in the same process. The two right columns give the medians of the three per-run control latencies in milliseconds.

| Receive Maximum | Echoes/s | Control p50 | Control p99 |
| ---: | ---: | ---: | ---: |
| 1 | 697, 696, 688 | 0.59 | 3.27 |
| 8 | 686, 678, 723 | 0.69 | 3.18 |
| 64 | 693, 691, 689 | 0.64 | 3.27 |

For the first measurement use the [pinned broker](../test/bench/mosquitto.conf) with `max_queued_messages 0` and `max_inflight_messages 0`. Set `consumer` to the directory that holds the installed package. The second measurement runs against the local build and needs no broker.

```sh
mkdir -p "$consumer/bench" "$consumer/experiments"
cp test/bench/parallel-delivery.ts "$consumer/bench/"
cp test/experiments/latencies.ts "$consumer/experiments/"
MQTT_TEST_PORT=18882 node "$consumer/bench/parallel-delivery.ts"

pnpm build
pnpm exec tsc -p test/bench/tsconfig.mixed.json
for window in 1 8 64; do
  MQTT_TEST_RECEIVE_MAXIMUM=$window MQTT_MIXED_ROUNDS=250 \
    node --expose-gc .type-fixtures/mixed-probe/test/bench/mixed-traffic.js tcp 1
done
```

### Batches

On 29 December 2026 a packed TCP client stored 2,000 QoS 1 messages in a SQLite file through [`batch()`](qos1-receive.md#batches), with one transaction for each batch. The file was on a SATA SSD with `journal_mode = WAL` and `synchronous = FULL`, so each transaction waited for the disk. A second client in the same process published through Mosquitto 2.0.22 on loopback and had at most 16 publications without an acknowledgment. `receiveMaximum` and `parallel(n)` were twice `maxItems`. The table gives all three runs, from the start of publishing until the last commit. Each run checked that the file had every message once and in order.

| `maxItems` | Transactions | Messages/s |
| ---: | ---: | ---: |
| 1 | 2,000, 2,000, 2,000 | 365, 385, 388 |
| 16 | 148, 140, 138 | 5,043, 3,703, 4,406 |
| 64 | 126, 126, 126 | 5,467, 5,301, 4,934 |
| 256 | 126, 126, 126 | 5,750, 5,266, 6,116 |

The publisher's 16 open publications kept the batches at about 16 messages, so this run says nothing about larger ones. It used Node 26.13.0 on a two-core i7-7500U.

A separate loop called the batch handler directly with a handler that does nothing. In batches of 16 it took 0.17 to 0.22 microseconds of CPU time for each message, against 0.08 to 0.11 for a plain `async` handler, and about 180 more bytes of short-lived memory.

```sh
mkdir -p "$consumer/bench"
cp test/bench/batch-delivery.ts "$consumer/bench/"
MQTT_TEST_PORT=18882 node "$consumer/bench/batch-delivery.ts"
```

### Topic validation allocations

A publish topic cannot contain `+` or `#`. The first optimization checked string constraints without splitting the topic into levels. Any valid UTF-16 string of at most 21,845 code units fits in 65,535 UTF-8 bytes, so short values skipped the temporary encoding. Longer values still needed an exact byte count. The tests cover single-level and multi-level wildcards, unpaired surrogates, and the byte boundary for ASCII, two-byte, three-byte, and astral characters.

The focused comparison used the preceding candidate with and without this topic change. The installed in-memory byte writer consumed 500,000 sequential QoS 0 publications per run with a fixed 16-byte payload after 10,000 warmup writes. The fixture counted every publication and checked the full wire vector every 1,024 writes. The paired TCP workload checked 100,000 echoes per run with the same broker configuration as above. Entries are medians of five runs with the range in parentheses. Latencies are in milliseconds.

| Workload | Topic validation | Operations/s | p50 | p90 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| In-memory byte writer | Before | 193,220 (162,567 to 198,963) | 0.00348 (0.00342 to 0.00361) | 0.00504 (0.00490 to 0.00595) | 0.00684 (0.00635 to 0.00776) | 0.03413 (0.02762 to 0.04285) |
| In-memory byte writer | After | 238,129 (222,320 to 253,977) | 0.00286 (0.00284 to 0.00289) | 0.00402 (0.00385 to 0.00418) | 0.00532 (0.00503 to 0.00556) | 0.02398 (0.02033 to 0.02810) |
| TCP echo | Before | 18,020 (15,330 to 21,434) | 0.03869 (0.03777 to 0.04780) | 0.08616 (0.06142 to 0.11483) | 0.13195 (0.09286 to 0.19068) | 0.41694 (0.21800 to 0.52155) |
| TCP echo | After | 20,074 (10,776 to 21,757) | 0.03779 (0.03726 to 0.05109) | 0.07033 (0.05700 to 0.17252) | 0.10653 (0.08742 to 0.27199) | 0.24440 (0.21222 to 0.63637) |

The client-only median increased 23%. The TCP ranges overlap. The in-memory result measures the installed client with a completed write promise and no network. The packed TCP profile shows that native socket writes account for most of the active samples in that workload. [In-memory workload](../test/bench/packed-qos0.ts) · [#178](https://github.com/dvkam/mqtt/issues/178)

### Shared QoS 0 write deadline

The reviewed shared deadline replaced one timer and Promise race per QoS 0 write. Each write still has its own expiry. Retirement uses the oldest pending expiry. The final version checks this expiry before accepting a completion and drops the session reference when the timer is idle. A separate timer-count run recorded 1,000 calls before and zero after for 1,000 measured sequential writes after warmup. The operation test also checks a fresh session, which may arm its first timer once.

The baseline includes the topic validation optimization. Five pairs measured 500,000 synthetic publishes, 100,000 TCP echoes and 5,000 Chromium echoes per run. Chromium also performed 1,000 warmup echoes per QoS. Each latency column is in milliseconds. Parentheses show the range of the five runs.

| Workload | Timer | Operations/s | p50 | p90 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| In-memory QoS 0 | Per write | 218,891 (212,540 to 249,505) | 0.00288 (0.00283 to 0.00289) | 0.00408 (0.00387 to 0.00416) | 0.00540 (0.00509 to 0.00754) | 0.02962 (0.02214 to 0.03811) |
| In-memory QoS 0 | Shared | 263,223 (258,610 to 317,884) | 0.00218 (0.00214 to 0.00219) | 0.00338 (0.00313 to 0.00356) | 0.00427 (0.00393 to 0.00448) | 0.02035 (0.01359 to 0.02658) |
| TCP QoS 0 echo | Per write | 20,638 (18,729 to 21,878) | 0.03799 (0.03733 to 0.04620) | 0.06641 (0.05549 to 0.07262) | 0.09293 (0.07533 to 0.11073) | 0.22396 (0.16136 to 0.27346) |
| TCP QoS 0 echo | Shared | 20,625 (18,629 to 24,584) | 0.03729 (0.03672 to 0.03879) | 0.06796 (0.05555 to 0.07244) | 0.10524 (0.08538 to 0.11038) | 0.26434 (0.20564 to 0.27221) |
| Chromium QoS 0 echo | Per write | 3,619 (2,256 to 3,860) | 0.225 (0.210 to 0.355) | 0.405 (0.385 to 0.705) | 0.500 (0.475 to 0.945) | 0.890 (0.805 to 1.970) |
| Chromium QoS 0 echo | Shared | 3,952 (3,135 to 4,716) | 0.220 (0.180 to 0.270) | 0.390 (0.310 to 0.465) | 0.500 (0.395 to 0.575) | 0.860 (0.725 to 1.280) |

Median client-only throughput increased 20%. In five separate pairs of 200,000 publishes, V8 sampling estimated 6,345 allocated bytes per publish before (6,308 to 6,400) and 4,700 after (4,681 to 4,716). The estimate includes collected objects at a 32,768-byte sampling interval. The echo ranges overlap. Chromium QoS 1 throughput, which uses the acknowledgment deadline, also overlapped at 2,616 and 2,642 median echoes per second.

To repeat the client-only comparison, copy `test/bench/packed-qos0.ts` and `test/experiments/latencies.ts` into `bench` and `experiments` subdirectories of each consumer, preserving that relative layout. Run the commands from both consumers in alternating order.

```sh
MQTT_TEST_ITERATIONS=500000 node bench/packed-qos0.ts
MQTT_TEST_TIMER_COUNT=1 MQTT_TEST_ITERATIONS=1000 node bench/packed-qos0.ts
MQTT_QOS0_HEAP_PROFILE=/path/to/qos0.heapprofile node bench/packed-qos0.ts
```

Set `MQTT_QOS0_WORKLOAD` to `bytes` to publish the payload as a Uint8Array, or to `properties` to add a Content Type, Correlation Data and a User Property. The default is `text`. The [PUBLISH encoding comparison](publish-encoding-measurements.md) records these workloads for the single-allocation encoder.

`test/bench/packed-qos1-qos2.ts` is the counterpart for QoS 1 and QoS 2. Its writer answers each PUBLISH with PUBACK or PUBREC and each PUBREL with PUBCOMP from inside the write call, so the numbers show the client's cost for a whole exchange without a broker. Copy it into the same `bench` subdirectory and run it from both consumers in alternating order.

```sh
MQTT_TEST_QOS=1 node bench/packed-qos1-qos2.ts
MQTT_TEST_QOS=2 node bench/packed-qos1-qos2.ts
MQTT_TEST_QOS=2 MQTT_TEST_SESSION_STATE=1 node bench/packed-qos1-qos2.ts
MQTT_TEST_QOS=1 MQTT_QOS0_HEAP_PROFILE=/path/to/qos1.heapprofile node bench/packed-qos1-qos2.ts
```

`MQTT_TEST_QOS` selects the level and defaults to 1. `MQTT_TEST_SESSION_STATE=1` adds a session state, so the client also stores each publication and drops it when its exchange ends. `MQTT_TEST_ITERATIONS` defaults to 200,000 measured publishes after 10,000 warmup publishes. A run prints publications per second with the p50, p90, p95 and p99 latency. With `MQTT_QOS0_HEAP_PROFILE` it prints the sampled bytes per publish and no timings. A base without QoS 2 runs only `MQTT_TEST_QOS=1`.

The full lifecycle replay passed 43 positive models and found all 152 expected faults. The packed Chromium retirement probe observed no remaining timers or listeners after close. [Operation tests](../test/operation-timeout.test.ts) · [Deadline model](../verification/QosZeroDeadline.tla) · [#156](https://github.com/dvkam/mqtt/issues/156)

### Shared operation deadline

On 28 December 2026 one shared timer replaced a timer, an extra promise and a `Promise.race` per operation. A QoS 1 message uses one operation, and a QoS 2 message uses two. Both builds alternated in one process on a laptop with an i7-7500U and Node 26.13.0. The table shows the time per message against the build before, with a 95% interval.

| Message | New against old | Old against old |
| --- | --- | --- |
| Publish QoS 1 | 0.925 (0.903 to 0.949) | 1.007 (1.000 to 1.017) |
| Publish QoS 2 | 0.906 (0.888 to 0.926) | 1.010 (0.988 to 1.030) |
| Receive QoS 1 | 0.913 (0.904 to 0.925) | 1.010 (0.994 to 1.028) |
| Receive QoS 2 | 0.878 (0.855 to 0.902) | 0.996 (0.985 to 1.010) |

QoS 0 did not change. `packed-qos1-qos2.ts` sampled 10,057 bytes per QoS 1 publish before and 9,224 after, and 18,601 and 16,960 at QoS 2. [Deadline model](../verification/OperationDeadline.tla)

### Fewer objects per publish

On 28 December 2026 the publish path lost several short-lived objects per message. Pending QoS 0 writes form a linked list instead of a `Map`. `publish`, `send` and the QoS 1 queue return the promise they were given and are not `async`. The encoder checks the packet's fields without an array of their names, and `send` creates a function for a write only when that write waits or is the CONNECT. Both builds alternated in one process on a laptop with an i7-7500U and Node 26.13.0. The table shows the time per message against the build before, with a 95% interval.

| Message | New against old | Old against old |
| --- | --- | --- |
| Publish QoS 0 | 0.819 (0.803 to 0.832) | 1.001 (0.978 to 1.035) |
| Publish QoS 1 | 0.905 (0.882 to 0.935) | 0.998 (0.982 to 1.018) |
| Publish QoS 2 | 0.936 (0.914 to 0.961) | 1.002 (0.979 to 1.025) |
| Receive QoS 0 | 0.996 (0.987 to 1.006) | 1.003 (0.987 to 1.020) |
| Receive QoS 1 | 0.952 (0.938 to 0.969) | 0.991 (0.979 to 1.002) |
| Receive QoS 2 | 0.957 (0.945 to 0.969) | 1.003 (0.986 to 1.027) |

The packed benches sampled 3,063 bytes per QoS 0 publish before and 1,758 after, 7,958 and 6,532 at QoS 1, and 14,778 and 12,828 at QoS 2. [Write list](../src/qosZeroWrites.ts)

A prototype changed one thing at a time and measured QoS 0 publishes in the same way. The linked list took 0.887 of the time, `send` without `async` 0.921, `publish` without `async` 0.941 and the field check 1.009. The field check stays because it saves an array per packet.

A second change on the same day covers QoS 1 and QoS 2. The operations that wait for an answer form a linked list instead of a `Set`, and a publication goes out without entering the queue when nothing waits and the broker's Receive Maximum has room. The same measurement against the build with the first change:

| Message | New against old | Old against old |
| --- | --- | --- |
| Publish QoS 0 | 1.004 (0.989 to 1.022) | 0.970 (0.923 to 1.012) |
| Publish QoS 1 | 0.879 (0.852 to 0.907) | 1.012 (0.975 to 1.055) |
| Publish QoS 2 | 0.922 (0.910 to 0.937) | 1.016 (0.997 to 1.034) |
| Receive QoS 0 | 0.999 (0.992 to 1.007) | 0.999 (0.993 to 1.006) |
| Receive QoS 1 | 0.904 (0.883 to 0.923) | 0.986 (0.957 to 1.018) |
| Receive QoS 2 | 0.948 (0.921 to 0.972) | 0.996 (0.974 to 1.022) |

The packed benches sampled 6,582 bytes per QoS 1 publish before and 5,200 after, and 12,754 and 11,202 at QoS 2. [Pending operations](../src/operations.ts), [QoS 1 and QoS 2 queue](../src/outboundQosOne.ts)

On 29 December 2026 the QoS 1 and QoS 2 exchanges lost the promise that belonged to their deadline. A session that ends already rejects each exchange itself. Six alternating pairs of `packed-qos0.ts` and `packed-qos1-qos2.ts` on the same laptop gave these medians. The last column is the median of the paired throughput ratios.

| Publish | Sampled bytes before | Sampled bytes after | Throughput after against before |
| --- | ---: | ---: | ---: |
| QoS 0 | 1,754 | 1,735 | 1.011 |
| QoS 1 | 5,208 | 4,433 | 1.076 |
| QoS 2 | 11,144 | 9,731 | 0.996 |

The QoS 0 path did not change. QoS 2 saves memory and shows no clear change in throughput. A trial without any deadline for QoS 1 reached 1.257.

The table splits the sampled bytes before that change by the function that allocated them, including the promises it created. It lists the largest groups.

| Publish | Allocated by | Bytes |
| --- | --- | ---: |
| QoS 0 | Write deadline and its promise, `QosZeroWrites.run` | 767 |
| QoS 0 | Encoded packet, `encodePacket` | 306 |
| QoS 0 | Copy of the caller's options, `capturePublication` | 249 |
| QoS 0 | Place in the publish limits, `reserve` | 118 |
| QoS 1 | Queue, exchange and their promises, `enqueue` | 1,469 |
| QoS 1 | Operation deadline and its promise, `Operations.run` | 1,180 |
| QoS 1 | Incoming PUBACK bytes, `packetFramer.push` | 516 |
| QoS 1 | Encoded packet, `encodePacket` | 286 |
| QoS 2 | Exchange with its PUBREC and PUBCOMP, anonymous functions in `portable.ts` and `dispatch` | 3,668 |
| QoS 2 | Operation deadlines and their promises, `Operations.run` | 1,495 |
| QoS 2 | Writes of PUBLISH and PUBREL, `sendIdentified` | 1,056 |
| QoS 2 | Incoming PUBREC and PUBCOMP bytes, `packetFramer.push` | 1,027 |

### Callbacks for pending writes

A write and its acknowledgment can finish in either order. The client passes the same writable record to methods that update the phase, return the reservation and end the deadline. The common path reuses callbacks across writes. Giving each record its own callback would let that callback update the record without a writable parameter.

On Node 26.13.0 on Linux x64, keeping one callback that captures a record retained about 96 extra bytes per record in six runs. This small example compares retained heap after garbage collection. It isolates the cost of the closure and its context. The packed client measurements include the rest of the publication.

Run the example with `node --expose-gc`.

```js
const count = 100_000;
function entry(index, callback) {
  const state = { budget: index, flags: 1 };
  return callback ? () => { state.flags = 0; state.budget = 0; } : state;
}
function retained(callback) {
  const entries = Array.from({ length: count }, (_, index) => entry(index, callback));
  globalThis.gc();
  const used = process.memoryUsage().heapUsed;
  if (entries.length !== count) throw Error();
  return used;
}
for (let run = 0; run < 6; run++) {
  const direct = retained(false);
  console.log((retained(true) - direct) / count);
}
```

### Short acknowledgments

On 29 December 2026 the byte clients started reading PUBACK, PUBREC, PUBREL and PUBCOMP directly when the Remaining Length is 2 or 3 and the body arrives with it. These packets contain only numbers. A split body or a property section still goes through packet assembly. Both paths use the same Packet Identifier and reason code checks.

On a shared i7-7500U with Node 26.13.0, a local TCP loop sent 16,384 four-byte PUBACKs at once and checked the identifiers in order. Three decoders ran in rotation, reversing order on alternate rounds. After 12 warmup rounds the decoder from `0902277` took 0.55 µs of main thread CPU per packet (0.42 to 1.26), an identical copy took 0.57 (0.45 to 1.04) and the new decoder took 0.16 (0.11 to 0.39). It beat both controls in all 60 rounds. This trial includes both ends of a loopback socket in one process. It leaves out the broker, the session and the PUBLISH writes.

In a separate in-memory trial the Node client published 64-byte messages in bursts of 32 at QoS 1. The writer returned a settled promise and the client received all 32 PUBACKs together. In 240 alternating blocks of 1,024 publishes after 64,000 warmups per build, the median paired ratio of process CPU per publish was 0.885 against the previous build and 0.857 against the copy. The copy took 1.030 times the CPU of the previous build. The difference was harder to see over TCP. With Mosquitto 2.0.22, 48 blocks of 2,048 messages gave paired ratios of 0.956 and 0.979 for sending, and 0.992 and 1.008 for a QoS 1 echo. The local trials have no checked-in runner.

The packed in-memory [QoS 0](../test/bench/packed-qos0.ts) and [QoS 1 and 2](../test/bench/packed-qos1-qos2.ts) loops ran six alternating pairs of 60,000 publishes after 10,000 warmups and two separate pairs with allocation sampling. The table gives medians. QoS 0 serves as a control. The paired rate ratio compares throughput with the baseline in the same round.

| QoS | Build | Publishes/s | p50 µs | p99 µs | Sampled bytes/publish | Paired rate ratio |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Before | 277,748 | 2.43 | 11.87 | 1,837 | 1.000 |
| 0 | After | 287,812 | 2.28 | 12.43 | 1,796 | 1.018 |
| 1 | Before | 150,047 | 4.62 | 22.27 | 4,528 | 1.000 |
| 1 | After | 193,992 | 3.82 | 13.44 | 4,041 | 1.286 |
| 2 | Before | 95,195 | 7.54 | 34.25 | 8,879 | 1.000 |
| 2 | After | 133,540 | 5.76 | 17.45 | 7,862 | 1.457 |

The spread was wide. The paired throughput ratio ranged from 1.059 to 1.815 at QoS 1 and from 0.948 to 1.565 at QoS 2. These loops measure the client in isolation. They do not predict the speed of a round trip through a broker.

### Storage for outgoing TCP frames

On 29 December 2026 a Node 26.13.0 CPU profile of `2431139` on an i7-7500U sampled `FrameWriter` more often than any other JavaScript function. It accounted for 1,912 of 11,530 samples at QoS 0 and 2,029 of 18,504 at QoS 1. Each process published 64-byte payloads to `comparison/topic` in bursts of 32 over loopback TCP, with 32,000 warmups and 192,000 further publishes. The 80 µs sampling interval included startup. The peer answered each QoS 1 burst with one write containing all 32 PUBACKs.

The TCP client now reserves consecutive ranges in a private 4 KiB buffer for ordinary PUBLISH frames from 65 to 1,024 bytes. Each range is written once. The client starts a fresh buffer when the next frame will not fit. The public codec and custom byte transports still get separate buffers. The packed client-only benchmarks use a custom byte transport, so they cannot measure this saving.

The same peer acknowledged QoS 2 bursts with one write for PUBRECs and one for PUBCOMPs. In two runs of 12 rounds, each client process warmed up with 32,000 publishes and then sent 4,096 per round. Each round shuffled the three clients or reversed the previous order. The table shows median main thread instructions per publish, including kernel work. The last columns compare the paired counts with the baseline and count how often the new client used fewer instructions. The local peer and counter scripts are outside the repository.

| QoS | `2431139` | Identical copy | TCP with shared storage | Median paired ratio | Wins |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 16,721 | 16,788 | 15,037 | 0.889 | 24/24 |
| 1 | 26,726 | 27,863 | 25,048 | 0.922 | 20/24 |
| 2 | 41,442 | 42,746 | 40,069 | 0.959 | 19/24 |

In a local test that held the first write through 10,000 subsequent publications, its 85-byte frame kept 4,096 bytes alive. The current buffer held another 4,096 bytes. A 1 KiB buffer needed three allocations for 32 such frames. A 16 KiB buffer kept four times as much memory as the chosen size for the delayed write. A pending write can keep each older buffer it references alive. The native write budget still counts the bytes submitted to the socket.

### A single wait for a QoS 1 write and its PUBACK

On 29 December 2026 the client stopped creating a separate PUBACK promise for a new QoS 1 publication without a durable commit. The exchange tracks both the PUBLISH write and the PUBACK. It reports success once both succeed. An early PUBACK leaves the write deadline running. A PUBACK after the write queues one microtask so that the next write cannot reenter the packet callback. Resends, durable commits and QoS 2 keep their acknowledgment promises.

On an i7-7500U with Node 26.13.0, `async_hooks` counted 12 promises and 10 promise jobs per sequential QoS 1 publish over TCP in `023bb14`, and 7 promises and 5 jobs with the change. These counts include the caller’s `await`. The probe subtracted the counts for 1,024 publishes from those for 3,072 on the same connection after 1,024 warmups. The extra microtask is separate from the promise jobs.

The table gives median main thread instructions per publish, including kernel work. The baseline, an identical copy and the new client ran in separate processes in shuffled order, reversed every other round. Each sent 64-byte payloads to `comparison/topic`. In memory, the writer returned a settled promise and the client received all 32 PUBACKs together. Each process sent 8,192 messages per round after 64,000 warmups. Over TCP, the loopback peer wrote all the PUBACKs of each burst together. Two sets of processes sent 4,096 messages per round after 32,000 warmups in bursts, or 1,024 after 12,000 warmups one at a time. The last columns compare each round with the baseline. The scripts for these trials are outside the repository.

| Transport | Burst | `023bb14` | Identical copy | New exchange | Median paired ratio | Fewer instructions |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Memory | 32 | 15,071 | 15,053 | 13,436 | 0.893 | 12/12 |
| TCP | 32 | 24,850 | 24,938 | 22,149 | 0.857 | 20/24 |
| TCP | 1 | 71,855 | 71,733 | 70,053 | 0.977 | 20/20 |

The packed [QoS 1 benchmark](../test/bench/packed-qos1-qos2.ts) answers during the write. Six alternating pairs of 60,000 publishes after 10,000 warmups gave median rates of 190,159 and 197,183 publishes per second. The paired rate ratio was 1.037 (0.863 to 1.262). Two separate pairs with allocation sampling gave 4,034 and 3,349 bytes per publish. These rates exclude broker and network time.

### Checking and sizing the PUBLISH topic together

On 29 December 2026 the client combined validation of the Topic Name with counting its UTF-8 bytes. The session passes the count to admission and to the PUBLISH encoder. A queued publication keeps that count until its write. The public codec, resends and Topic Alias encoding still check their own input.

On an i7-7500U running Node 26.13.0, three separate processes published 64-byte payloads to `comparison/topic`. Each round used a shuffled order or the reverse of the preceding round. In memory, each client sent 8,192 messages per round in bursts of 32 after 64,000 warmups. The writer returned a settled promise. Over loopback TCP two sets of client processes sent 4,096 messages per round after 32,000 warmups in bursts, or 1,024 after 12,000 warmups one at a time. The peer returned the PUBACKs or PUBRECs of a burst together and did the same for PUBCOMPs.

The table gives median main thread instructions per publish including kernel work. The last columns compare the new build with `95d1a05` in the same round. The peer and the counter scripts are outside the repository.

| Transport | Burst | QoS | `95d1a05` | Identical copy | New build | Median paired ratio | Fewer instructions |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Memory | 32 | 0 | 9,124 | 9,204 | 6,988 | 0.766 | 12/12 |
| Memory | 32 | 1 | 14,342 | 14,364 | 12,203 | 0.850 | 12/12 |
| TCP | 32 | 0 | 14,875 | 14,925 | 12,891 | 0.873 | 23/24 |
| TCP | 32 | 1 | 22,000 | 22,897 | 19,984 | 0.901 | 24/24 |
| TCP | 32 | 2 | 40,113 | 40,286 | 38,846 | 0.962 | 22/24 |
| TCP | 1 | 0 | 41,420 | 42,548 | 41,418 | 0.938 | 14/20 |
| TCP | 1 | 1 | 69,836 | 70,509 | 67,901 | 0.967 | 20/20 |

The TCP instruction counts fell most consistently in bursts at QoS 0 and QoS 1. The sequential QoS 0 medians were almost identical. Throughput over TCP varied widely, including between the two unchanged builds. These counts measure work on the client thread and do not predict broker throughput.

In memory with the topic `sensor/Ä/温度/🚀`, the paired instruction ratio was 0.676 at QoS 0 and 0.776 at QoS 1. An earlier trial used a separate ASCII check and a TextEncoder fallback. With that Unicode topic and a 16-byte payload it used 17.7% more instructions than the baseline at QoS 0 and 12.6% more at QoS 1. The client uses the same loop for both kinds of topic.

### One read buffer and one promise for each write

On 29 December 2026 the TCP and TLS clients started to read into a buffer of their own through the [`onread` option](https://nodejs.org/docs/latest-v26.x/api/net.html#new-netsocketoptions) of Node. Before, Node allocated a buffer of 64 KiB for each read, shortened it and called a stream listener. The client copies what it keeps before the next read, so every read can use the same buffer. It starts with 4 KiB. The first read that fills it replaces it with one of 64 KiB, which the connection then keeps.

The same change removes the second promise of each TCP write and of each PUBACK write. An `async` function that returns a promise creates another one and needs more microtasks to settle it.

The packed client of `7f0532a` and the client with both changes ran on an i7-7500U with Node 26.13.0 against a loopback peer in another process. The messages had 64 bytes. `perf stat` counted the instructions of the whole client process at two message counts. The difference divided by the added messages leaves out the start. Each cell is the median of three runs in alternating order, with the range. The peers and the counter scripts are outside the repository.

| Work | Burst | Instructions per message before | After | Change |
| --- | ---: | ---: | ---: | ---: |
| Receive at QoS 1 | 1 | 71,639 (71,554 to 71,999) | 63,871 (63,705 to 64,798) | -10.8% |
| Receive at QoS 1 | 32 | 16,086 (16,061 to 16,089) | 14,828 (14,418 to 14,833) | -7.8% |
| Publish at QoS 1 | 1 | 64,917 (64,109 to 65,006) | 60,113 (59,542 to 61,208) | -7.4% |
| Publish at QoS 1 | 32 | 19,856 (19,843 to 26,872) | 18,962 (18,880 to 18,980) | -4.5% |
| Publish at QoS 0 | 1 | 32,134 (29,059 to 32,676) | 31,892 (31,599 to 31,921) | -0.8% |
| Publish at QoS 0 | 32 | 13,557 (13,420 to 13,878) | 13,481 (13,064 to 13,848) | -0.6% |

The QoS 0 ranges overlap. These publishes bring no answer to read, and the second promise is a small part of their cost.

A process that opened 1,000 connections and published once on each grew by 49.1 KiB for each connection before (39.7 to 49.8) and by 52.8 KiB after (52.7 to 53.0). A first version with a buffer of 64 KiB for every connection grew by 92.0 KiB, so the client starts with the small one.

### One write for the packets of one turn

On 29 December 2026 the TCP and TLS clients started to [join the packets of one turn](design-decisions.md#several-packets-in-one-websocket-message) themselves. The first packet still leaves at once. Before, the TCP client corked the socket for the rest, so Node kept an object and a callback for each packet and passed a list of buffers to `writev`. The TLS client passed each packet to Node on its own. Now the rest of the turn is usually one buffer with one callback. It takes more than one write when the packets reach 16 KiB or when the write budget needs room earlier. PUBLISH frames from 65 to 1,024 bytes [lie next to each other in memory](#storage-for-outgoing-tcp-frames) until their 4 KiB block is full. While one block holds them all, one view covers them without a copy. Otherwise the client copies the packets of the write together.

The packed client before and after the change ran on an i7-7500U with Node 26.13.0 against a loopback peer in another process. `perf stat` counted the instructions of the client process at two message counts. The difference divided by the added messages leaves out the start. The TCP cells are medians of three runs in alternating order with the range, and the TLS cells are the means of two. The peers and the counter scripts are outside the repository.

| Transport | Payload bytes | Burst | QoS | Instructions per publish before | After | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 64 | 32 | 0 | 10,886 (10,729 to 11,009) | 10,299 (9,915 to 10,343) | -5.4% |
| TCP | 64 | 32 | 1 | 16,716 (16,480 to 17,128) | 15,761 (15,669 to 16,141) | -5.7% |
| TCP | 16 | 32 | 0 | 13,526 (13,414 to 13,661) | 9,484 (9,401 to 9,573) | -29.9% |
| TCP | 16 | 32 | 1 | 19,233 (18,985 to 26,835) | 15,539 (15,472 to 15,595) | -19.2% |
| TCP | 64 | 4 | 1 | 34,875 (34,638 to 35,159) | 34,105 (33,374 to 34,442) | -2.2% |
| TCP | 64 | 1 | 1 | 60,489 (58,854 to 60,667) | 59,985 (59,833 to 60,312) | -0.8% |
| TLS | 64 | 32 | 0 | 12,083 (11,898 to 12,268) | 11,199 (10,882 to 11,515) | -7.3% |
| TLS | 64 | 32 | 1 | 25,318 (24,857 to 25,779) | 20,804 (20,687 to 20,922) | -17.8% |

Small messages gain the most. V8 keeps an array of up to 64 bytes in its own heap, and Node needs memory outside of it for each buffer that it writes. This run did not measure that step on its own. The ranges for single messages overlap.

Later that day the client started to hold back the first packet of a turn as well when the turn before it had several. The same method compared `d30f968` with that change, with 64 bytes at QoS 1 and medians of three runs.

| Burst | Instructions per publish before | After |
| ---: | ---: | ---: |
| 1 | 71,255 (71,097 to 72,495) | 71,383 (70,595 to 71,486) |
| 4 | 37,082 (36,188 to 37,089) | 27,736 (27,698 to 27,998) |
| 32 | 15,937 (15,689 to 15,967) | 14,796 (14,565 to 15,068) |

A second workload, measured on `6eb995e`, published bursts of 32 to Mosquitto 2.0.22 and waited until every message came back. One write fewer for each burst hardly shows there. At QoS 1 a message took 91,823 instructions (90,885 to 92,600) instead of 93,583 (92,440 to 94,230). At QoS 0 the ranges overlap, with 46,562 after and 46,305 before.

### When the browser sends a burst

The browser client sends the first joined WebSocket message of a turn once it holds eight chunks or reaches 16 KiB. The limit of eight chunks applies only if the broker sent something since the previous turn that wrote. A page that publishes at QoS 0 and receives nothing uses only the byte limit. Later messages in the same turn also use only the byte limit. Each publication counts as one chunk. A [group of acknowledgments](#joined-acknowledgments) also counts as one. If the broker sent something and the first publication leaves at once, a burst of 32 small publications uses three writes of 1, 8 and 23 packets. When the [first publication waits](#one-write-for-the-packets-of-one-turn), it uses two writes of 8 and 24.

The first experiment sent every group after eight chunks. On 29 and 30 December 2026 a OnePlus 2 with Android 11 and Chromium 162 published bursts of 32 over WebSocket. The page waited for every publish and all 32 echoes before starting the next burst. Each 64-byte payload included a sequence number. The comparison used the client from `4ce9615`, which has the same source as `905c979`. Each round ran the variants in random order for three seconds each after warmup. The table gives median echoes per second with the range for all eight rounds with the broker on the phone and all 12 over USB. Each percentage compares eight chunks with the earlier rule in the same round.

| Broker | QoS | Earlier rule | Eight chunks | Median change | Change in each round, % |
| --- | ---: | ---: | ---: | ---: | --- |
| Phone | 0 | 3,491 (1,844 to 4,604) | 5,148 (3,658 to 5,625) | +47.3% | +99.9, +85.5, +195.4, +17.3, +27.4, +63.2, +31.3, +20.3 |
| Laptop over USB | 1 | 1,466 (668 to 1,979) | 1,707 (691 to 2,260) | +13.6% | +27.1, +27.1, +21.5, +14.2, -0.5, +13.0, +3.0, +10.7, +7.3, -3.5, +27.9, +17.4 |
| Phone | 1 | 1,459 (764 to 2,545) | 2,357 (767 to 2,484) | +0.2% | +0.4, +8.5, -3.8, 0.0, -5.4, +219.5, +9.9, -0.1 |
| Phone | 2 | 1,191 (1,142 to 1,253) | 1,189 (661 to 1,233) | -2.8% | +2.5, -42.8, +2.9, -29.1, -0.6, -4.1, -1.4, -10.7 |

The phone sometimes turned off its faster cores. With the broker on the phone, six of the eight QoS 0 pairs had those cores on in both runs. The median gain in those pairs was 29.3%. Across all eight rounds, sending the first publication at once and joining the rest gave 5,066 echoes per second, joining 16 gave 5,107 and sending each separately gave 3,238. The same setup showed no consistent gain at QoS 1 or 2. Over USB at QoS 1 all 12 pairs matched in core state. Eight chunks gained 19.5% with the faster cores on and 5.2% with them off.

The next experiment used the same phone and a local broker with no subscription. The page published 64-byte payloads at QoS 0 for 3.5 seconds after warmup. Every 2,048 messages it waited for a QoS 1 acknowledgment so that the broker could catch up. The table gives median paired changes against the earlier rule. The copy used the identical build. Rates include all eight rounds. CPU time per publish combines the renderer and browser processes. The analysis excluded a CPU reading if the main thread reported less than 70% of its median for that build, burst size and core state. The remaining pairs give a rough estimate of the CPU cost.

| Burst | Group sent after eight chunks | Rate | Each round, % | CPU time per publish | CPU pairs |
| ---: | --- | ---: | --- | ---: | ---: |
| 32 | None, identical copy | -0.2% | +0.7, -3.3, +2.2, -1.0, 0.0, -0.4, -2.3, +3.9 | +1.4% | 5 |
| 32 | Every group | -24.9% | -25.1, -20.5, -24.8, -26.3, -25.1, -25.6, -10.4, -22.7 | +32.9% | 4 |
| 32 | First group only | -2.0% | -2.2, -4.6, -1.9, -2.8, -0.7, -3.0, -1.8, +0.2 | +13.5% | 5 |
| 256 | None, identical copy | -1.2% | -1.3, -1.2, +4.1, -1.7, -0.4, -2.6, -1.2, +2.5 | +3.2% | 5 |
| 256 | Every group | -24.6% | -23.1, -28.7, -22.8, -23.5, -23.3, -25.6, -30.2, -29.2 | +97.5% | 4 |
| 256 | First group only | +0.2% | -4.3, +4.7, +0.2, +0.2, +3.2, -3.8, -4.6, +0.4 | +9.1% | 6 |

Sending every eight chunks slowed the page in every round at both burst sizes. Sending only the first group early avoided most of that loss, although the extra write still cost CPU.

A fresh comparison on the same phone with its local broker ran all three ways of joining bursts of 32 alongside a second copy of the earlier build. Each row gives the median echoes per second with the range and the paired changes against the earlier build in all eight rounds.

| QoS | Group sent after eight chunks | Echoes/s | Median change | Each round, % |
| ---: | --- | ---: | ---: | --- |
| 0 | None, earlier build | 1,784 (1,710 to 4,924) | 0% | |
| 0 | None, identical copy | 2,810 (1,586 to 4,877) | +23.6% | -39.3, -7.3, -1.0, -62.2, +48.1, +143.7, +55.0, +69.1 |
| 0 | Every group | 4,700 (1,951 to 5,586) | +87.0% | +14.5, +14.1, +12.5, +7.1, +166.5, +159.4, +172.6, +165.3 |
| 0 | First group only | 4,227 (1,638 to 5,378) | +65.2% | -11.9, -4.2, -15.0, -13.2, +204.4, +134.5, +158.5, +142.2 |
| 1 | None, earlier build | 2,305 (782 to 2,530) | 0% | |
| 1 | None, identical copy | 2,261 (814 to 2,552) | +1.6% | +168.3, +4.2, +8.0, -0.5, +0.9, -66.3, +2.4, -5.0 |
| 1 | Every group | 2,470 (2,428 to 2,545) | +6.9% | +219.2, +3.3, +11.8, -0.5, -2.6, +4.1, +21.6, +9.8 |
| 1 | First group only | 2,435 (776 to 2,583) | +5.1% | +6.0, +2.3, +6.1, +4.2, +2.1, -67.9, +15.5, +14.6 |

At QoS 0 the earlier build and its copy often ran below 3,000 echoes per second. Sending the first group early lost the first four pairs and won the last four. The mean over the eight rounds was 2,898 for the earlier build, 2,976 for its copy, 4,053 for the first group and 4,593 for every group.

The split at 4,000 echoes per second was chosen after seeing the results. All four builds fell below it in the second round. In the other seven rounds, both ways of sending a group early exceeded 4,000 every time. The earlier build and its copy did so in five of 14 runs. In those five comparisons, sending only the first group early was 13.2% slower in the paired median and sending every group early was 12.5% faster. A pause before the first echo might let the phone move the page to a slower core. This series recorded which cores were online, so it cannot tell us which core ran the page.

At QoS 1, sending the first group early won all seven pairs where the faster cores were in the same state. At QoS 0 with bursts of 256, the paired median rate changed by +1.6% for the first group alone, -0.2% for every group and +0.1% for the identical copy in eight more rounds.

Eight more rounds on the phone compared sending only the first group early with a growing limit. The growing limit doubled the group size from 8 to 16 to 32 chunks and so on, up to 16 KiB. Before measuring, we required the growing limit to beat the first group alone in at least seven of eight QoS 0 echo rounds at 32 messages, stay within 5% of the earlier send rate at both burst sizes and keep up with the first group at QoS 1.

| QoS | Comparison at 32 | Echoes/s | Reference echoes/s | Median change | Each round, % |
| ---: | --- | ---: | ---: | ---: | --- |
| 0 | First group against earlier build | 4,350 | 2,787 | +37.4% | +249.0, +36.7, +4.6, +105.7, +9.6, +34.7, +38.1, +67.9 |
| 0 | Growing limit against first group | 4,817 | 4,350 | +8.6% | -10.6, +12.4, +2.6, +18.6, -5.9, +17.7, +4.8, +12.7 |
| 1 | First group against earlier build | 2,430 | 2,213 | +6.5% | +205.7, +18.1, +5.8, +7.3, +11.0, +4.5, +2.4, +5.3 |
| 1 | Growing limit against first group | 2,404 | 2,430 | -0.5% | -68.5, -69.8, -6.6, -1.5, +0.5, +2.7, +1.2, +1.9 |

Sending the first group early beat the earlier build in all eight rounds at each QoS. The growing limit won only six of the eight QoS 0 pairs against it, below the required seven. At QoS 0 the page’s main thread ran on a faster core in a median of 71% of samples for the earlier build and 93% for both alternatives, though the samples cannot explain the scheduler’s choice.

Without a subscription at QoS 1, sending the first group early won all eight rounds at 32 messages. Median throughput rose from 2,115 to 5,076 messages per second. The paired changes were +69.9%, +20.8%, +151.8%, +36.9%, +153.1%, +175.9%, +118.3% and +160.5%. The paired median was +135.1%, but even the identical copy gained 39.1%. In the five comparisons against the earlier build or its copy where both runs exceeded 4,000 messages per second, the median gain was 26.5%. At 256 messages the paired median was +1.5%.

On the i7-7500U, Chromium 161 ran six rounds of 2,048 echoes at each QoS against Mosquitto 2.0.22 on the same laptop. The differences between eight chunks and the earlier rule fell within the variation of an identical copy. With a limit of eight, always sending the first chunk at once changed the rate by -5.0%, +1.5% and -5.9% at QoS 0, 1 and 2. It took an extra write in repeated bursts of 32. The client keeps the [rule for the first chunk](#one-write-for-the-packets-of-one-turn).

Node 26.13.0 and Mosquitto ran on separate physical cores of the same laptop. Six randomized rounds compared no chunk limit, an identical copy and limits of 4, 8 and 16 for bursts of 8, 32 and 256 at all three QoS levels. Each run checked 4,096 echoes. At QoS 1 in bursts of 32 the median paired change with eight chunks was -12.2% on TCP and -13.9% with `ws` 8.23.4. The identical copy moved -9.4% and -0.6% respectively. The ranges overlapped. These runs do not establish a gain on either transport.

The cost of extra writes was clearer without a subscription. In six rounds of 8,192 QoS 0 publishes in bursts of 32, `perf stat` counted user and kernel instructions on the Node main thread. A limit of eight raised the paired median by 16.1% on TCP and 24.3% with `ws`. Without a limit, always sending the first chunk immediately cost 7.3% and 9.7% more instructions respectively. The identical copy moved +0.1% and +0.4%. Node keeps the byte limit alone and still joins the first chunk after a burst.

For bursts of 256 at QoS 0, two follow-up runs gave 22 randomized pairs of 16,384 messages each. With `ws`, limits of 32 and 64 raised the median paired echo rate by 12.4% and 7.5%, but lowered the rate without a subscription by 15.4% and 4.4% and raised instructions per publish there by 7.3% and 3.2%. On TCP the echo rate rose by 3.5% and 1.9% against 1.6% for the identical copy, while instructions per publish without a subscription rose by 5.1% and 2.2%.

We then tested sending only the first group of eight early on Node TCP. In eight shuffled rounds with bursts of 32, the QoS 0 echo rate rose by at least 3% in every round against an identical copy of the current build. The median gain was 11.3% against the copy and 4.1% against the original. The rule also required no loss at QoS 1. At 32 messages the median rate changed by -2.6% against the original and +0.4% against the copy. At 256 it changed by +2.9% and -0.3% respectively, so the change missed that rule.

In 24 new rounds with bursts of 32, we compared each echo rate with the mean of the original and its copy in that round. Resampling whole rounds gave a 95% bootstrap interval of 0.8% to 11.5% for the lower median gain of 9.6% at QoS 0. That met both requirements set before the run, a gain of at least 3% and a lower bound above zero. At QoS 1 the gain was 0.7% with an interval of -4.5% to +4.0%. The lower bound had to exceed -2%, so TCP still uses [one write per turn](#one-write-for-the-packets-of-one-turn) for these repeated bursts of 32.

### Awaited QoS 0 publishes

The promise of a QoS 0 publish [settles once the socket took the bytes](publishing.md#when-a-qos-0-publish-settles). MQTT.js 5.18.1 calls its callback when the packet is in the buffer of its stream, unless that buffer is full. The table compares both when a loop awaits each publish and when it awaits groups of 32. The method is the one of the section above, with medians of three runs, a payload of 64 bytes and `6eb995e`.

| Awaited | QoS | Client | Instructions per publish | Of these in the kernel | CPU time |
| --- | ---: | --- | ---: | ---: | ---: |
| Each publish | 0 | durable-mqtt | 39,891 (39,835 to 40,210) | 17,449 | 17.8 µs |
| Each publish | 0 | MQTT.js | 34,842 (34,756 to 35,328) | 804 | 4.3 µs |
| Groups of 32 | 0 | durable-mqtt | 9,946 (9,845 to 10,018) | 1,131 | 3.7 µs |
| Groups of 32 | 0 | MQTT.js | 27,837 (26,594 to 28,009) | 587 | 4.0 µs |
| Each publish | 1 | durable-mqtt | 71,666 (70,943 to 71,969) | 33,882 | 45.8 µs |
| Each publish | 1 | MQTT.js | 128,932 (125,847 to 129,999) | 35,257 | 63.7 µs |
| Groups of 32 | 1 | durable-mqtt | 16,720 (16,006 to 16,793) | 1,989 | 8.3 µs |
| Groups of 32 | 1 | MQTT.js | 70,002 (69,264 to 70,692) | 2,381 | 13.9 µs |

The first two rows measure different promises. MQTT.js puts many awaited publications into one write, and its promise does not report a write that fails afterwards.

### The first QoS 1 publish in a fresh browser

On 29 December 2026 the client separated reading the PUBLISH options from validating a nonempty property section. The encoder and the client still check the type of byte views at their boundaries. The size calculation and the copy use the checked view. The copy still checks its length again, since a getter can resize a buffer.

The comparison used an i7-7500U, headless Chromium 161.0.8219.4 and Node 26.13.0. Each round ran the branch, `6eb995e` and an identical copy of that build in separate fresh processes. The order rotated and reversed. The client published 64 bytes to `phone/baseline01/cold` at QoS 1 without properties. A loopback WebSocket peer replied with PUBACK reason code 16.

For the instruction counts, the page paused after CONNACK. The driver enabled `perf stat` on the renderer main thread and resumed the page with one DevTools command that waited for the publish promise. The count includes the command and its result. These runs used no CPU throttling. Node used the browser entry point after import and a simulated WebSocket that delivered each reply on a separate event loop turn. The scripts are outside the repository.

The table gives median main thread instructions including kernel work. The last column compares the branch with `6eb995e` in the same round and gives the median ratio and its range.

| Workload | Rounds | Main | Copy | Branch | Paired ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Chromium, first publish to PUBACK | 20 | 5,108,996 | 5,118,551 | 4,862,420 | 0.952 (0.939 to 0.960) |
| Node, first publish to PUBACK | 18 | 5,931,300 | 5,911,992 | 5,576,969 | 0.940 (0.918 to 0.963) |
| Node, client creation to first PUBACK | 12 | 31,264,642 | 31,292,421 | 30,938,080 | 0.989 (0.981 to 1.003) |

Separate Chromium traces recorded 53 V8 compilation events during the first publish on both builds. A run with u8-mqtt 0.6.7 recorded seven and used 1,378,342 median renderer instructions over 20 runs. The difference in work remains large. Instruction counts alone do not predict elapsed time to the first PUBACK.

### Client creation through the first message in a fresh browser

The client rejects CONNECT, SUBSCRIBE, UNSUBSCRIBE and PINGREQ from the broker on the first byte. Keeping their decoders in the public codec lets a browser client omit them. The client also skips the Will, password and session validators when the corresponding options are absent. Against `579bf53`, the packed Browser application fell from 113,671 to 112,453 minified bytes and from 32,153 to 31,755 gzip bytes. The standalone Codec application still decodes both directions. It grew from 26,957 to 27,076 minified bytes and from 7,829 to 7,894 gzip bytes.

On the same i7-7500U, each trial started a new headless Chromium 161.0.8219.4 process without DevTools or CPU throttling. Each round rotated or reversed the order of the two builds and an identical copy of `579bf53`. After module evaluation, a local HTTP response released the page to create a client and connect over a loopback WebSocket. The peer advertised Receive Maximum 20 and Topic Alias Maximum 10. The client supplied a client identifier, Receive Maximum 32 and a message handler.

Each row starts at that same gate. The first ends when the connection promise resolves. The publisher awaits a PUBACK with reason code 16 for a 64-byte QoS 1 publish. The subscriber instead awaits SUBACK and checks the first 64-byte QoS 1 delivery in its handler. Linux `perf stat` counted user and kernel instructions on the renderer main thread through the HTTP request reporting completion. The counts include the control requests. The scripts are outside the repository.

These are medians over nine rounds. The last column gives the median and range of the branch count divided by the main count from the same round.

| Endpoint | Main | Copy | Branch | Paired ratio |
| --- | ---: | ---: | ---: | ---: |
| CONNACK | 20,063,881 | 20,038,376 | 19,104,447 | 0.953 (0.946 to 0.962) |
| First PUBACK | 24,241,769 | 24,221,876 | 23,353,417 | 0.965 (0.958 to 0.967) |
| First delivery | 26,152,147 | 26,155,868 | 25,268,223 | 0.966 (0.958 to 0.972) |

The branch used fewer instructions than both controls in every round. A separate trial on `d30f968` that deferred every decoder except CONNACK saved work through a short PUBACK, which the framer reads directly. The saving disappeared on the first delivery. Starting the WebSocket one microtask later also looked cheaper with DevTools attached. Without DevTools it took 20.00 million instructions through CONNACK against 20.03 million for the original order. The client still starts opening the socket synchronously.

### Joining writes on React Native

The [React Native transport](recipes/react-native.md#add-the-transport) sends groups of up to eight chunks. In repeated bursts of 32 small messages, the broker can start work after eight messages and receive more as the client prepares them. The [browser writer](#when-the-browser-sends-a-burst) uses the eight-chunk limit for the first group only. A chunk over 8,192 bytes leaves immediately on React Native because two of that size cannot fit in a 16 KiB group.

On 30 December 2026 we measured the cost of the writer alone in a release build of React Native 0.89.1 with Hermes on a OnePlus 2 running Android 11. The socket reported zero waiting bytes and its `send` did nothing. For each write we read `bufferedBytes` and passed the same whole buffer. We awaited the last write of each turn. The table gives median microseconds per write and the range across two runs of five measured rounds each, after two warmup rounds per run. Each round used 200 turns of 32 writes or 3,000 turns of one write.

| Writes per turn | Wrapper awaiting the native writer | Prototype returning the writer's promise |
| --- | ---: | ---: |
| 32 of 8,270 bytes | 16.94 (16.49 to 17.11) | 5.06 (4.95 to 5.60) |
| One of 4 bytes | 27.59 (26.73 to 27.84) | 13.07 (12.88 to 13.83) |
| 32 of 70 bytes | 8.48 (8.06 to 8.82) | 5.51 (5.39 to 5.65) |

The prototype kept the same grouping and used a plain function to observe success or failure on the writer's own promise. It omitted the close and optional hook handling that the guide did not exercise. These timings show why the wrapper forwards that promise. They do not measure a broker exchange.

We then compared [commit df41ef1](https://github.com/dvkam/mqtt/tree/df41ef10085da6714ad04140c9c93d2164d0e9dd), which forwards the promise, with the earlier transport of the guide, which made one native call per write. Both used the same package and [the setup of the comparison with MQTT.js](client-comparison.md#how-the-react-native-test-works). An identical copy of the earlier transport served as the control. We fixed the rules before the first run. We checked each test over all rounds and again over pairs on the same kind of core. A median loss above 3% ruled out the wrapper unless the change fell inside the control range. The QoS 0 send and paced send also had to beat MQTT.js on Nitro overall and on each kind of core with paired runs.

| Test | QoS | Median change within a round | On small cores | On big cores | Range of the control |
| --- | ---: | ---: | ---: | ---: | ---: |
| Echo | 0 | +30.4% (11 of 12) | +88.4% (2 of 2) | +30.2% (9 of 9) | -67.7% to +3.6% |
| Echo | 1 | +25.4% (12 of 12) | +28.4% (8 of 8) | +17.8% (4 of 4) | -3.3% to +6.7% |
| Echo | 2 | +7.8% (12 of 12) | +7.5% (5 of 5) | +8.1% (7 of 7) | -1.6% to +3.6% |
| Echo of 8,192 bytes | 1 | +5.0% (9 of 12) | +5.1% (7 of 7) | -2.8% (1 of 4) | -4.9% to +249.8% |
| Send | 0 | +82.5% (12 of 12) | +132.5% (4 of 4) | +81.6% (8 of 8) | -3.7% to +2.2% |
| Send | 1 | +91.4% (12 of 12) | +96.6% (7 of 7) | +38.0% (5 of 5) | -6.0% to +5.2% |
| Paced send | 0 | +89.1% (12 of 12) | +89.1% (12 of 12) | none | -13.8% to +6.9% |

The parentheses count the rounds in which the wrapper was faster. The columns for one kind of core use only the rounds in which both runs had that kind. The widest control ranges come from rounds in which the two copies ran on different kinds. For echoes of 8,192 bytes the small and big cores disagree, so we claim no gain there.

An earlier version sent the whole burst in one group. In a trace of QoS 1 bursts on the big cores the broker then had nothing to do until all 32 messages were encoded, and a burst took 12.1 ms in two runs against 8.4 ms without the wrapper in four. In the earlier prototype that sent every eight messages, the median was 6.1 ms over five runs.

### Forwarded and async promises

`promise-function-async` asks for an `async` function wherever a function returns a promise, and `require-await` asks an `async` function to wait for something or to return a promise. [The benchmark](../test/bench/promise-forwarding.ts) measures what each form costs for a call that returns a promise it was given, which is what the QoS 0 publish path and a transport writer do. It has no client and no I/O. Three runs under Node 26.13.0 on Linux x64, 4,000,000 calls per timing and 100,000 calls per allocation reading:

| Form | Awaited call, ns | Call in a burst of 64, ns | Heap bytes per call |
| --- | ---: | ---: | ---: |
| Returns the given promise, no `async` | 31.1, 33.3, 37.7 | 1.9, 2.0, 3.0 | 0.2, 0.2, 0.2 |
| `async`, returns the given promise | 81.3, 86.8, 87.8 | 39.7, 46.2, 55.4 | 96.9, 97.2, 97.5 |
| `async`, nothing awaited | 42.7, 46.6, 54.2 | 8.6, 8.6, 8.9 | 48.0, 48.0, 48.1 |

The `async` form of a forwarding call allocates about 97 bytes more and takes 44 to 57 ns longer per awaited call in these runs. A rerun by the reviewer of the pull request measured about 41 ns. An `async` function that returns a promise costs about 49 bytes and 40 ns more than one that awaits nothing. The numbers are for the call alone and say nothing about a whole publish.

```sh
node --expose-gc --max-semi-space-size=256 test/bench/promise-forwarding.ts
```

### Payload view and payload copy

The decoder returns the payload and every binary property as a view of the packet's bytes. [The benchmark](../test/bench/payload-view.ts) measures what a copy would cost for one field. Two runs under Node 26.13.0 on Linux x64 at a load of 2, 5,000,000 calls for each timing:

| Field bytes | View, ns | Copy, ns | View, heap bytes | Copy, heap bytes |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 33.9, 35.2 | 51.0, 49.3 | 104 | 232 |
| 256 | 36.3, 40.3 | 2,844.8, 2,306.3 | 104 | 200 and the 256 bytes outside the heap |
| 1,024 | 40.8, 35.4 | 2,848.2, 1,268.8 | 104 | 200 and the 1,024 bytes outside the heap |

A copy of a 16-byte field costs about 15 ns and 128 bytes more. From 256 bytes on the copy allocates its bytes outside the heap and costs more than a microsecond. The numbers are for the field alone.

```sh
node test/bench/payload-view.ts
```

### Will codec comparison

Five paired runs before and after the Will change measured steady echo with no Will configured. They checked 50,000 TCP and 5,000 Chromium echoes per process and QoS. Values are medians, with p99 ranges in parentheses. The observed timing ranges overlap. The broker checks separately registered and observed Will messages on all three transports. [Will checks](will-message.md)

| Workload | Package | p50 ms | p90 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| TCP QoS 0 | Before | 0.037 | 0.065 | 0.097 | 0.250 (0.222 to 0.273) |
| TCP QoS 0 | Will | 0.038 | 0.067 | 0.097 | 0.245 (0.230 to 0.268) |
| TCP QoS 1 | Before | 0.042 | 0.071 | 0.102 | 0.272 (0.181 to 0.284) |
| TCP QoS 1 | Will | 0.042 | 0.071 | 0.105 | 0.285 (0.252 to 0.304) |
| Chromium QoS 0 | Before | 0.220 | 0.385 | 0.465 | 0.755 (0.680 to 0.835) |
| Chromium QoS 0 | Will | 0.185 | 0.320 | 0.395 | 0.715 (0.640 to 0.760) |
| Chromium QoS 1 | Before | 0.335 | 0.545 | 0.625 | 0.970 (0.860 to 1.105) |
| Chromium QoS 1 | Will | 0.315 | 0.505 | 0.605 | 0.930 (0.840 to 1.120) |

### TCP bursts and delayed consumers

The TCP burst experiment records socket write calls and the effect of first-write submission with a corked tail. The mixed traffic probe checks deliberate capacity refusal, delayed echoes, control traffic, event-loop delay, and post-GC memory against separately installed packages. [TCP and TLS bursts](baseline/tcp-burst.md) · [Mixed traffic method](mixed-traffic-probe.md)

### Connection and acknowledgment results

On 25 November 2026, five paired runs compared installed packages before and after adding connection and subscription results. Both packages include the TCP burst change. Node 26.13.0 with V8 14.6.202.34-node.40 ran 50,000 checked TCP echoes per process and QoS. Chromium 156.0.8078.79 with V8 15.6.75.27 ran 5,000 checked WebSocket echoes per process and QoS after 1,000 warmup echoes. Both used the pinned Mosquitto 2.0.22 fixture with `set_tcp_nodelay true`. Table entries are medians of the five runs, with the p99 range in parentheses.

| Workload | Package | Echoes/s | p50 ms | p90 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| TCP QoS 0 | Before | 18,326 | 0.041 | 0.073 | 0.108 | 0.256 (0.228 to 0.436) |
| TCP QoS 0 | Results | 19,588 | 0.039 | 0.071 | 0.111 | 0.281 (0.232 to 0.354) |
| TCP QoS 1 | Before | 16,666 | 0.051 | 0.089 | 0.137 | 0.285 (0.258 to 0.332) |
| TCP QoS 1 | Results | 16,633 | 0.043 | 0.090 | 0.136 | 0.310 (0.281 to 0.350) |
| Chromium QoS 0 | Before | 3,651 | 0.230 | 0.410 | 0.515 | 0.900 (0.750 to 1.130) |
| Chromium QoS 0 | Results | 3,502 | 0.230 | 0.415 | 0.515 | 0.930 (0.750 to 0.965) |
| Chromium QoS 1 | Before | 2,531 | 0.345 | 0.570 | 0.690 | 1.285 (0.985 to 1.870) |
| Chromium QoS 1 | Results | 2,387 | 0.355 | 0.605 | 0.730 | 1.395 (0.895 to 2.005) |

The individual-run ranges overlap for throughput and all four echo percentiles. The Chromium runner also measured 25 fresh WebSocket connects and disconnects per process. Median connection p99 was 116.765 ms before and 115.180 ms after. Disconnect p99 was 4.480 ms before and 2.250 ms after. The connection and disconnect p99 ranges overlap. [Browser runner](../test/bench/packed-browser-echo.ts) · [#152](https://github.com/dvkam/mqtt/issues/152)

Five pairs of 100 fresh connections per process also measured Node TCP and TLS lifecycle latency. TCP connect p99 was 3.620 ms before and 2.937 ms after. TLS connect p99 was 7.431 ms before and 7.072 ms after. TCP disconnect p99 was 0.828 ms before and 0.765 ms after. TLS disconnect p99 was 1.281 ms before and 0.903 ms after. The p99 ranges overlap in every comparison. TLS verified the broker against the fixture CA on every connect.

Separate profile processes used the final package. A 200,000-echo Node CPU profile recorded 9,907 samples, including 5,272 idle and 2,589 in native `writeBuffer`. The largest package self-sample counts were 80 in `encodePacket` and 70 in `variable`. A Chromium CPU profile recorded 8,297 samples, with 4,640 idle and 841 in the browser transport's `write`. The Node optimization trace recorded ten wrong-map deoptimizations. The trace identifies sites for targeted probes. The timing runs used neither profiler nor trace. The final TCP burst trace recorded four `write` calls and one `writev` for a 1,000-publish burst and its CONNECT, SUBSCRIBE and DISCONNECT.

A separate 200,000-echo Node QoS 1 CPU profile recorded 11,128 samples, including 5,550 idle and 2,586 in native `writeBuffer`. Timer insertion and removal accounted for 112 and 90 samples. Those counts include the probe's echo deadline. The QoS 1 trace recorded eleven wrong-map deoptimizations over 100,000 echoes. Each QoS 1 profile and trace completed the installed client's active cancellation check.

The browser fixture also compared the signed work base `07b9b7b` against the complete local package. Its minified entry was 58,005 bytes before and 68,995 bytes after. Gzip size rose from 14,433 to 17,257 bytes. This comparison includes all changes since the signed base. [Browser build fixture](../test/packed/browser-build.ts)

### Single-byte Remaining Length prototype

A temporary installed copy emitted a single byte directly when the variable-byte integer was below 128. Eight wire checks covered all four length widths. Five pairs of 500,000 client-only publishes measured 282,385 (244,752 to 313,746) operations per second with the final package and 289,348 (275,593 to 332,676) with the prototype. Client-only p50 moved from 0.00217 to 0.00205 ms and p99 from 0.01713 to 0.01913 ms. Five pairs of 50,000 TCP echoes measured 22,488 (18,971 to 24,882) per second with the final package and 24,659 (18,662 to 25,508) with the prototype. TCP p99 was 0.231 (0.213 to 0.257) and 0.224 (0.211 to 0.287) ms. The throughput and p99 ranges overlap, and the prototype stayed outside the package. [#178](https://github.com/dvkam/mqtt/issues/178)

### Public transport comparison

On 24 November 2026, the pinned Mosquitto 2.0.22 fixture ran on Linux x64 in a five CPU cloud machine. The compared tarballs contained `1c9fb4e` and `4e56286`. The client ran Node 26.13.0 with V8 14.6.202.34-node.40. Both sides completed 50,000 checked echoes across five runs. The figures below are medians with the ranges in parentheses.

| Revision | Echoes per second | p99 echo latency in ms |
| --- | ---: | ---: |
| `1c9fb4e` | 37,623 (34,503–61,857) | 0.113 (0.097–0.126) |
| `4e56286` | 40,968 (39,152–47,846) | 0.116 (0.098–0.125) |

The difference is smaller than the run variation. A separate 200,000-echo CPU profile of `4e56286` captured 5,369 samples, including 2,328 idle samples. Native `writeBuffer` accounted for 1,646 samples. The largest package function by self samples was `wireCodec.join` with 128, followed by `wireCodec.variable` with 89. Those are candidates for a focused encoder workload. The V8 trace also recorded wrong-map deoptimizations in `encodePacket` and the shared send path. This trace does not show a repeated steady-state cost from those deoptimizations. The profile runs are excluded from the timing table.

### Server Keep Alive comparison

The same machine compared `4e56286` and `5e3ff5a` with 50,000 TCP echoes per run. The first configuration used broker defaults. The second set `max_keepalive 4`. A raw CONNECT probe confirmed that this broker returned Server Keep Alive `4` for CONNECT Keep Alive `0`. Both configurations used the same Mosquitto image. Each of the five pairs completed all echoes.

| Broker configuration | Baseline echoes per second | Candidate echoes per second | Baseline p99 in ms | Candidate p99 in ms |
| --- | ---: | ---: | ---: | ---: |
| Default | 46,024 (39,937–62,536) | 42,917 (37,267–47,905) | 0.084 (0.077–0.093) | 0.089 (0.085–0.109) |
| `max_keepalive 4` | 41,372 (39,587–44,359) | 41,510 (34,634–53,329) | 0.094 (0.080–0.107) | 0.087 (0.074–0.106) |

The pairs varied in both directions. The results do not establish a throughput or p99 change from the override. The echo probe measures steady writes. A separate installed-client check left the connection idle and observed two PINGRESPs from Mosquitto.

### Empty property sections

The encoder used to join an empty array of properties, encode its length, then join the two buffers. A single zero byte represents an empty property section. The encoder now writes that byte directly into a fresh array.

Five fresh processes per variant encoded 600,000 QoS 0 packets after 50,000 warmup encodes. Each process checked a fixed wire vector and accumulated a checksum from the output. The packet used topic `ci/echo`, a 16 byte payload and no properties. Median time fell from 600 ms (591–618) to 439 ms (434–459), a 27% reduction in this encoder workload. In a separate comparison, `Uint8Array.of(0)` reduced the encoder median from 624 ms to 462 ms, while its packed TCP median fell from 46,095 to 42,781 echoes per second.

For the fresh array variant, five paired runs of 100,000 packed TCP echoes yielded medians of 40,778 (37,797–48,283) and 44,922 (39,554–57,777) echoes per second. Median p99 was 0.080 ms (0.068–0.094) and 0.074 ms (0.063–0.086). The ranges overlap. The measured speedup applies to the isolated encoder workload. [#178](https://github.com/dvkam/mqtt/issues/178)

| Pair | Encoder baseline in ms | Encoder candidate in ms | Packed baseline echoes per second | Packed candidate echoes per second | Packed p99 baseline and candidate in ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 590.7 | 433.6 | 45,118 | 39,554 | 0.078 / 0.086 |
| 2 | 606.1 | 459.3 | 48,283 | 48,149 | 0.068 / 0.071 |
| 3 | 593.5 | 433.9 | 40,778 | 43,665 | 0.080 / 0.082 |
| 4 | 600.4 | 443.4 | 37,797 | 57,777 | 0.094 / 0.063 |
| 5 | 618.3 | 439.4 | 40,697 | 44,922 | 0.083 / 0.074 |

To reproduce the encoder timing, save this as `encode-empty-properties.mjs` in both installed consumer directories. Run `node encode-empty-properties.mjs` in each directory for five pairs, alternating which goes first. For the packed comparison, run the paired echo command above with `MQTT_TEST_ITERATIONS=100000`.

```js
import assert from 'node:assert/strict';
import { encodePacket } from 'durable-mqtt/codec';

const packet = { cmd: 'publish', topic: 'ci/echo', payload: new Uint8Array(16).fill(0xa5), retain: false };
const expected = [0x30, 26, 0, 7, 99, 105, 47, 101, 99, 104, 111, 0, ...packet.payload];
assert.deepEqual([...encodePacket(packet)], expected);
for (let i = 0; i < 50000; i++) encodePacket(packet);
let checksum = 0;
const start = performance.now();
for (let i = 0; i < 600000; i++) {
  const encoded = encodePacket(packet);
  checksum += encoded[encoded.length - 1];
}
const ms = performance.now() - start;
assert.equal(checksum, 600000 * 0xa5);
console.log(JSON.stringify({ ms, packets: 600000, checksum }));
```

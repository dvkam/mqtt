# Comparison with other MQTT clients

This page compares the speed and memory use of four JavaScript clients over TCP: this one, MQTT.js 5.18.1, u8-mqtt 0.6.7 and Opifex 2.4.7. All of them speak MQTT 5 here. For how the behavior differs from MQTT.js, see [the migration guide](migrate-from-mqttjs.md).

## Results

The speeds of this client, MQTT.js and Opifex overlap at every QoS, so none of the three is clearly the fastest. u8-mqtt had the lowest median at QoS 0 and QoS 1.

This client had the lowest sampled bytes per message at every QoS, and its highest run stayed below the lowest run of each other client. It also had the lowest median latency for a single message at QoS 1 and QoS 2. There it was faster than MQTT.js in 10 and in 12 of the 12 rounds.

At QoS 1 it needed more CPU time per message than MQTT.js in nine of the twelve rounds, with a median difference of 14 µs, the average of the two middle rounds. The size of the difference depends on the workload. When the same bursts ran for up to three seconds in one process, the median difference of six pairs of runs was 5 to 7 µs. Single pairs ranged from 28 µs less to 39 µs more. Six other pairs called the two clients directly instead of through the adapter, with 12,000 messages before the measurement and 32,000 in it. There the result depended on the direction. Neither trial has a script here, and both used the code from before the last change to the acknowledgments.

| QoS 1, direct calls | This client | MQTT.js | Median of the paired differences |
| --- | ---: | ---: | ---: |
| Publish | 31 µs | 47 µs | 15 µs less |
| Receive | 57 µs | 52 µs | 4 µs more |
| Both | 63 µs | 73 µs | 13 µs less |

[#178](https://github.com/dvkam/mqtt/issues/178) records the work on the time and memory per message.

The rows with Nagle's algorithm on show how the other three clients open their socket when the application changes nothing. The algorithm holds a small packet back until the broker's delayed TCP acknowledgment arrives, which takes about 41 ms on Linux. With this workload they then exchange only about 700 messages per second at QoS 1 and 640 at QoS 2, because each burst waits for the one before it. MQTT.js and u8-mqtt let the application turn the algorithm off. Opifex has no option for it, so the script replaces its `connectMQTT` method to reach the socket. This client always turns it off.

| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | durable-mqtt | 25,905 (22,330 to 40,715) | 48.2 µs | 0.067 ms | 0.127 ms | 5,552 (5,384 to 5,664) |
| 0 | MQTT.js | 26,736 (25,013 to 36,204) | 46.2 µs | 0.068 ms | 0.129 ms | 10,607 (10,140 to 10,758) |
| 0 | MQTT.js, Nagle on | 18,220 (16,560 to 22,664) | 54.5 µs | 0.085 ms | 0.192 ms | 10,529 (10,345 to 10,669) |
| 0 | u8-mqtt | 16,497 (14,394 to 23,553) | 71.3 µs | 0.111 ms | 0.216 ms | 9,189 (8,967 to 9,571) |
| 0 | u8-mqtt, Nagle on | 25,389 (19,962 to 27,639) | 52.6 µs | 0.108 ms | 0.259 ms | 9,071 (9,000 to 9,152) |
| 0 | Opifex | 27,517 (12,745 to 40,703) | 49.1 µs | 0.074 ms | 0.163 ms | 10,971 (10,781 to 11,329) |
| 0 | Opifex, Nagle on | 38,225 (24,458 to 46,135) | 35.3 µs | 0.082 ms | 0.166 ms | 11,719 (11,259 to 11,821) |
| 1 | durable-mqtt | 15,789 (12,743 to 25,158) | 89.9 µs | 0.108 ms | 0.184 ms | 11,629 (11,286 to 12,102) |
| 1 | MQTT.js | 16,258 (5,898 to 25,843) | 70.1 µs | 0.138 ms | 0.231 ms | 17,188 (16,591 to 19,691) |
| 1 | MQTT.js, Nagle on | 692 (691 to 742) | 515.3 µs | 40.997 ms | 41.823 ms | 25,703 (24,942 to 27,396) |
| 1 | u8-mqtt | 9,850 (4,327 to 13,953) | 108.2 µs | 0.185 ms | 0.335 ms | 15,500 (14,952 to 16,481) |
| 1 | u8-mqtt, Nagle on | 686 (682 to 697) | 645.9 µs | 41.833 ms | 42.225 ms | 19,130 (17,353 to 20,137) |
| 1 | Opifex | 16,507 (4,596 to 25,157) | 83.7 µs | 0.126 ms | 0.260 ms | 18,657 (18,210 to 20,842) |
| 1 | Opifex, Nagle on | 708 (705 to 724) | 383.2 µs | 41.319 ms | 42.082 ms | 21,701 (19,083 to 22,389) |
| 2 | durable-mqtt | 9,303 (7,761 to 14,987) | 156.1 µs | 0.181 ms | 0.318 ms | 22,085 (21,620 to 22,648) |
| 2 | MQTT.js | 7,976 (6,051 to 13,072) | 169.1 µs | 0.247 ms | 0.432 ms | 30,348 (29,970 to 30,874) |
| 2 | MQTT.js, Nagle on | 631 (613 to 689) | 302.2 µs | 41.935 ms | 43.703 ms | 47,655 (46,381 to 49,424) |
| 2 | Opifex | 8,571 (5,178 to 14,232) | 160.6 µs | 0.221 ms | 0.424 ms | 33,925 (33,229 to 35,505) |
| 2 | Opifex, Nagle on | 645 (611 to 717) | 461.6 µs | 42.167 ms | 43.120 ms | 38,659 (38,237 to 40,883) |

Each client publishes messages of 64 bytes to a topic that it subscribes to. The messages per second and the CPU time come from bursts of 32 messages. The next burst starts when every publish of the last one finished and every message came back. The latencies come from one message at a time. Every cell is a median, the lower of the two middle runs when there are twelve, and the parentheses hold the lowest and the highest run. The rows with Nagle's algorithm on have three runs and the others twelve.

The V8 heap sampler gives the last column during further bursts. It covers the whole process: the client, the socket, both directions and the small adapter that gives every client the same interface. It can miss the storage behind byte arrays, so the column does not show the total memory of a client. [Memory limits](memory-limits.md) measures heap and buffers together.

The runs used Node 26.13.0 and Mosquitto 2.0.22 with `set_tcp_nodelay true`, `max_inflight_messages 0` and `max_queued_messages 0`, on a laptop with an i7-7500U, which has two cores. Other programs ran on it, so the speeds spread widely. [A file](baseline/client-comparison.jsonl) records the 156 runs behind the table.

## Starting and connecting

This matters most for a process that sends a few messages and exits, and on a slow machine. The table compares this client with MQTT.js 5.18.1 over TCP.

| Measurement | durable-mqtt | MQTT.js |
| --- | ---: | ---: |
| Import the package | 57.4 ms (47.8 to 72.9) | 57.8 ms (45.4 to 112.9) |
| First connection | 11.8 ms (8.9 to 15.3) | 90.6 ms (73.1 to 241.0) |
| Process start to the first PUBACK | 136 ms (105 to 221) | 212 ms (176 to 499) |
| CPU time until then | 164 ms (131 to 258) | 307 ms (263 to 551) |
| Memory of the process at that point | 59.9 MiB (59.7 to 60.3) | 82.4 MiB (81.3 to 82.9) |
| Connections per second, one after another | 1,384 (973 to 1,883) | 1,352 (1,327 to 1,735) |
| CPU time for each of them | 708 µs (612 to 966) | 737 µs (658 to 840) |
| V8 heap for each idle connection | 12.1 KiB (12.1 to 12.1) | 14.1 KiB (14.1 to 14.2) |
| Memory for each idle connection | 55.4 KiB (52.9 to 56.7) | 56.4 KiB (56.1 to 57.4) |

The first five rows come from a process that imports the client, connects once and publishes at QoS 1. The next two open 2,000 connections one after another. The last two divide the growth of a process by the 500 connections that it holds open. Every cell is a median, with the lowest and the highest run in parentheses. There were 24 starts, six runs of 2,000 connections and four idle runs for each client. Two passes of the script gave these runs. The medians for one connection after another moved by up to a fifth between the passes, and the others by less than a tenth. The ranges for importing, for one connection after another and for the memory of an idle connection overlap, so neither client is clearly better there.

This client imports its modules as separate files. One bundled file took 15 ms to import instead of 34 ms in a trial on the same laptop. The package does not do that, because it saves the time once for each process and needs a second build. [#178](https://github.com/dvkam/mqtt/issues/178)

An application waits on the event loop while a client handles messages. In a trial of three runs for each client, which has no script here, a process that received about 45,000 small QoS 0 messages per second saw a 99th percentile delay of 1.07 ms with this client and 1.06 ms with MQTT.js, measured with a timer of 1 ms.

## What the numbers leave out

- The script checks that every message arrives once, in order and with its length. No client lost a message.
- u8-mqtt has no QoS 2. Its `pub` throws a `TypeError` at QoS 0 in this version, so the script calls its internal `_send` method there.
- This client enforces a deadline for each publish and a limit on unfinished ones. MQTT.js and Opifex have neither. [Memory limits](memory-limits.md) shows what happens when the link is slower than the application.
- The package sizes are in [bundle size](bundle-size.md), and the decoders are compared in [the codec comparison](codec-comparison.md).

## Run it

Start a broker and install the packed client with the others in a new directory. The script takes about five minutes with eight runs for each client. The table has twelve, with `MQTT_TEST_ROUNDS=12`.

```sh
pnpm build
work=$(mktemp -d)
printf '{"private":true,"type":"module"}\n' > "$work/package.json"
pnpm pack --pack-destination "$work"
npm install --prefix "$work" --ignore-scripts --no-audit --no-fund "$work"/*.tgz mqttjs@npm:mqtt@5.18.1 u8-mqtt@0.6.7 @seriousme/opifex@2.4.7
mkdir "$work/bench" "$work/experiments"
cp test/bench/client-comparison.ts "$work/bench/"
cp test/experiments/latencies.ts "$work/experiments/"
MQTT_PORT=1883 node "$work/bench/client-comparison.ts"
```

Each run has its own process, and every second round goes through the clients in reverse order. The script prints each run as JSON on stderr. [The script](../test/bench/client-comparison.ts)

The table about starting and connecting comes from a second script, which takes less than a minute. Copy it to the same `bench` directory.

```sh
cp test/bench/connection-costs.ts "$work/bench/"
MQTT_PORT=1883 node "$work/bench/connection-costs.ts"
```

Each measurement has its own process and prints one line of JSON. [The script](../test/bench/connection-costs.ts)

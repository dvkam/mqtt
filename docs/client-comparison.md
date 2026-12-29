# Comparison with other MQTT clients

This page compares the speed and memory use of four JavaScript clients over TCP: this one, MQTT.js 5.18.1, u8-mqtt 0.6.7 and Opifex 2.4.7. All of them speak MQTT 5 here. For how the behavior differs from MQTT.js, see [the migration guide](migrate-from-mqttjs.md).

## Results

The speeds of this client, MQTT.js and Opifex overlap at every QoS, so none of the three is clearly the fastest. u8-mqtt had the lowest median at QoS 0 and QoS 1.

This client had the lowest sampled bytes per message at every QoS, and its highest run stayed below the lowest run of each other client. At QoS 1 it needed more CPU time per message than MQTT.js in seven of the eight rounds and more than Opifex in six. The gap was smaller in three longer runs of `measure`, with 700 ms instead of 300 for the first bursts and 2,500 ms instead of 500 for the measured ones: 49 to 52 µs for this client, 45 to 51 µs for MQTT.js and 48 to 49 µs for Opifex. [#178](https://github.com/dvkam/mqtt/issues/178) records the work on the time and memory per message.

The rows with Nagle's algorithm on show how the other three clients open their socket when the application changes nothing. The algorithm holds a small packet back until the broker's delayed TCP acknowledgment arrives, which takes about 41 ms on Linux. With this workload they then exchange only about 700 messages per second at QoS 1 and 650 at QoS 2, because each burst waits for the one before it. MQTT.js and u8-mqtt let the application turn the algorithm off. Opifex has no option for it, so the script replaces its `connectMQTT` method to reach the socket. This client always turns it off.

| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | mqtt | 27,005 (18,938 to 32,857) | 46.0 µs | 0.065 ms | 0.141 ms | 5,487 (5,408 to 5,632) |
| 0 | MQTT.js | 24,822 (23,075 to 39,004) | 50.4 µs | 0.064 ms | 0.118 ms | 10,529 (10,364 to 10,919) |
| 0 | MQTT.js, Nagle on | 25,222 (19,983 to 27,653) | 47.2 µs | 0.104 ms | 0.356 ms | 10,448 (10,377 to 10,646) |
| 0 | u8-mqtt | 15,506 (8,629 to 20,980) | 71.9 µs | 0.104 ms | 0.283 ms | 9,042 (8,774 to 9,612) |
| 0 | u8-mqtt, Nagle on | 17,885 (17,143 to 27,265) | 65.0 µs | 0.099 ms | 0.184 ms | 9,194 (8,810 to 9,200) |
| 0 | Opifex | 26,704 (23,464 to 37,121) | 48.4 µs | 0.070 ms | 0.152 ms | 10,938 (10,828 to 11,228) |
| 0 | Opifex, Nagle on | 36,177 (25,984 to 40,454) | 37.6 µs | 0.075 ms | 0.124 ms | 11,877 (11,571 to 11,983) |
| 1 | mqtt | 16,931 (13,639 to 19,441) | 82.5 µs | 0.112 ms | 0.233 ms | 13,417 (13,179 to 13,677) |
| 1 | MQTT.js | 17,352 (9,985 to 25,626) | 67.0 µs | 0.132 ms | 0.269 ms | 16,960 (16,739 to 18,043) |
| 1 | MQTT.js, Nagle on | 694 (688 to 710) | 538.4 µs | 41.330 ms | 42.088 ms | 25,775 (25,687 to 26,087) |
| 1 | u8-mqtt | 11,560 (9,631 to 14,189) | 98.3 µs | 0.168 ms | 0.302 ms | 15,289 (14,946 to 15,635) |
| 1 | u8-mqtt, Nagle on | 686 (681 to 693) | 648.1 µs | 41.936 ms | 42.997 ms | 17,713 (16,942 to 19,082) |
| 1 | Opifex | 22,047 (12,598 to 27,432) | 61.3 µs | 0.102 ms | 0.175 ms | 18,574 (18,393 to 19,162) |
| 1 | Opifex, Nagle on | 703 (698 to 706) | 379.8 µs | 41.360 ms | 42.026 ms | 22,278 (20,595 to 23,671) |
| 2 | mqtt | 10,474 (7,852 to 14,717) | 112.1 µs | 0.180 ms | 0.357 ms | 25,510 (24,925 to 26,246) |
| 2 | MQTT.js | 8,039 (6,622 to 13,013) | 105.1 µs | 0.235 ms | 0.392 ms | 30,273 (29,826 to 30,804) |
| 2 | MQTT.js, Nagle on | 621 (586 to 623) | 629.3 µs | 42.483 ms | 43.490 ms | 47,197 (45,545 to 48,798) |
| 2 | Opifex | 12,274 (8,553 to 14,775) | 98.4 µs | 0.186 ms | 0.339 ms | 33,536 (33,221 to 35,384) |
| 2 | Opifex, Nagle on | 647 (630 to 651) | 536.3 µs | 42.238 ms | 42.851 ms | 39,653 (36,724 to 41,103) |

Each client publishes messages of 64 bytes to a topic that it subscribes to. The messages per second and the CPU time come from bursts of 32 messages. The next burst starts when every publish of the last one finished and every message came back. The latencies come from one message at a time. Every cell is a median, the lower of the two middle runs when there are eight, and the parentheses hold the lowest and the highest run. The rows with Nagle's algorithm on have three runs and the others eight.

The V8 heap sampler gives the last column during further bursts. It covers the whole process: the client, the socket, both directions and the small adapter that gives every client the same interface. It can miss the storage behind byte arrays, so the column does not show the total memory of a client. [Memory limits](memory-limits.md) measures heap and buffers together.

The runs used Node 26.13.0 and Mosquitto 2.0.22 with `set_tcp_nodelay true`, `max_inflight_messages 0` and `max_queued_messages 0`, on a laptop with an i7-7500U, which has two cores. Other programs ran on it, so the speeds spread widely. [A file](baseline/client-comparison.jsonl) records the 112 runs behind the table.

## Starting and connecting

This matters most for a process that sends a few messages and exits, and on a slow machine. The table compares this client with MQTT.js 5.18.1 over TCP.

| Measurement | mqtt | MQTT.js |
| --- | ---: | ---: |
| Import the package | 48.4 ms (36.7 to 53.0) | 57.1 ms (42.8 to 100.3) |
| First connection | 11.0 ms (8.4 to 12.5) | 87.9 ms (66.8 to 162.8) |
| Process start to the first PUBACK | 125 ms (93 to 147) | 212 ms (164 to 359) |
| CPU time until then | 149 ms (113 to 178) | 302 ms (233 to 488) |
| Memory of the process at that point | 60.2 MiB (59.9 to 60.5) | 83.5 MiB (82.8 to 83.9) |
| Connections per second, one after another | 1,672 (1,364 to 1,881) | 1,354 (1,191 to 1,820) |
| CPU time for each of them | 649 µs (583 to 812) | 736 µs (611 to 830) |
| V8 heap for each idle connection | 11.7 KiB (11.7 to 11.7) | 14.2 KiB (14.2 to 14.3) |
| Memory for each idle connection | 50.4 KiB (50.4 to 53.5) | 59.6 KiB (58.2 to 62.8) |

The first five rows come from a process that imports the client, connects once and publishes at QoS 1. The next two open 2,000 connections one after another. The last two divide the growth of a process by the 500 connections that it holds open. Every cell is a median, with the lowest and the highest run in parentheses. There were 24 starts, six runs of 2,000 connections and four idle runs for each client. The times moved by a quarter between two passes of the script on this laptop, for both clients alike, and the memory did not. The ranges for one connection after another overlap, so neither client is clearly faster there.

This client imports its modules as separate files. One bundled file took 15 ms to import instead of 34 ms in a trial on the same laptop. The package does not do that, because it saves the time once for each process and needs a second build. [#178](https://github.com/dvkam/mqtt/issues/178)

An application waits on the event loop while a client handles messages. In a trial of three runs for each client, which has no script here, a process that received about 45,000 small QoS 0 messages per second saw a 99th percentile delay of 1.07 ms with this client and 1.06 ms with MQTT.js, measured with a timer of 1 ms.

## What the numbers leave out

- The script checks that every message arrives once, in order and with its length. No client lost a message.
- u8-mqtt has no QoS 2. Its `pub` throws a `TypeError` at QoS 0 in this version, so the script calls its internal `_send` method there.
- This client enforces a deadline for each publish and a limit on unfinished ones. MQTT.js and Opifex have neither. [Memory limits](memory-limits.md) shows what happens when the link is slower than the application.
- The package sizes are in [bundle size](bundle-size.md), and the decoders are compared in [the codec comparison](codec-comparison.md).

## Run it

Start a broker and install the packed client with the others in a new directory. The script takes about five minutes.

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

`MQTT_TEST_ROUNDS` sets the number of runs. Each run has its own process, and every second round goes through the clients in reverse order. The script prints each run as JSON on stderr. [The script](../test/bench/client-comparison.ts)

The table about starting and connecting comes from a second script, which takes less than a minute. Copy it to the same `bench` directory.

```sh
cp test/bench/connection-costs.ts "$work/bench/"
MQTT_PORT=1883 node "$work/bench/connection-costs.ts"
```

Each measurement has its own process and prints one line of JSON. [The script](../test/bench/connection-costs.ts)

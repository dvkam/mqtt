# Comparison with other MQTT clients

This page compares the speed and memory use of four JavaScript clients over TCP: this one, MQTT.js 5.18.1, u8-mqtt 0.6.7 and Opifex 2.4.7. All of them speak MQTT 5 here. For how the behavior differs from MQTT.js, see [the migration guide](migrate-from-mqttjs.md).

## Results

With Nagle's algorithm off, the messages per second of this client, MQTT.js and Opifex have ranges that overlap at every QoS, so none of the three is clearly the fastest. At QoS 1 the medians of MQTT.js and Opifex are higher than the median of this client, and at QoS 0 the median of Opifex is. u8-mqtt had the lowest median at QoS 0 and QoS 1.

This client had the lowest sampled bytes per message at every QoS, and its highest run stayed below the lowest run of each other client. It also had the lowest median latency for a single message at every QoS.

The next table counts the rounds in which this client did better than the other one. A count near 8 of 16 means that the two clients split the rounds about evenly. The counts do not show how large the differences were.

| QoS | Other client | More messages per second | Less CPU time | Lower p50 | Lower p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 | MQTT.js | 12 of 16 | 14 of 16 | 14 of 16 | 12 of 16 |
| 0 | u8-mqtt | 15 of 16 | 16 of 16 | 16 of 16 | 15 of 16 |
| 0 | Opifex | 7 of 16 | 10 of 16 | 14 of 16 | 12 of 16 |
| 1 | MQTT.js | 10 of 16 | 6 of 16 | 9 of 16 | 12 of 16 |
| 1 | u8-mqtt | 16 of 16 | 15 of 16 | 16 of 16 | 14 of 16 |
| 1 | Opifex | 5 of 16 | 6 of 16 | 9 of 16 | 8 of 16 |
| 2 | MQTT.js | 10 of 16 | 11 of 16 | 14 of 16 | 13 of 16 |
| 2 | Opifex | 8 of 16 | 11 of 16 | 12 of 16 | 12 of 16 |

The broker limits these speeds too. In a trial with bursts of 32 messages at QoS 1, which has no script here, the process with this client was idle for a third of the time and the process with MQTT.js for a tenth. With a small test server instead of the broker, [publishing took fewer instructions](measurements.md#awaited-qos-0-publishes) with this client than with MQTT.js, except when a loop awaits each QoS 0 publish on its own.

The rows with Nagle's algorithm on show how the other three clients open their socket when the application changes nothing. The algorithm holds a small packet back until the broker's delayed TCP acknowledgment arrives, which takes about 41 ms on Linux. With this workload they then exchange only about 690 messages per second at QoS 1 and 630 at QoS 2, because each burst waits for the one before it. MQTT.js and u8-mqtt let the application turn the algorithm off. Opifex has no option for it, so the script replaces its `connectMQTT` method to reach the socket. This client always turns it off.

| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | durable-mqtt | 32,151 (9,819 to 50,831) | 26.8 µs | 0.045 ms | 0.093 ms | 4,441 (4,342 to 4,671) |
| 0 | MQTT.js | 26,807 (24,552 to 39,404) | 34.3 µs | 0.077 ms | 0.122 ms | 10,637 (10,432 to 10,947) |
| 0 | MQTT.js, Nagle on | 32,780 (30,789 to 38,800) | 33.2 µs | 0.056 ms | 0.089 ms | 10,667 (10,592 to 10,760) |
| 0 | u8-mqtt | 17,386 (13,363 to 27,403) | 73.9 µs | 0.107 ms | 0.181 ms | 8,861 (8,480 to 9,292) |
| 0 | u8-mqtt, Nagle on | 23,076 (22,891 to 30,548) | 49.1 µs | 0.107 ms | 0.175 ms | 8,774 (8,657 to 8,798) |
| 0 | Opifex | 32,808 (21,100 to 48,775) | 32.3 µs | 0.070 ms | 0.124 ms | 10,991 (10,719 to 11,358) |
| 0 | Opifex, Nagle on | 44,736 (33,668 to 49,607) | 25.2 µs | 0.052 ms | 0.093 ms | 11,977 (11,886 to 12,001) |
| 1 | durable-mqtt | 17,638 (15,207 to 28,209) | 60.9 µs | 0.098 ms | 0.166 ms | 7,928 (7,819 to 8,231) |
| 1 | MQTT.js | 20,549 (15,414 to 26,681) | 56.2 µs | 0.128 ms | 0.214 ms | 17,008 (16,609 to 17,596) |
| 1 | MQTT.js, Nagle on | 693 (686 to 727) | 280.4 µs | 41.339 ms | 41.985 ms | 25,036 (24,717 to 28,426) |
| 1 | u8-mqtt | 9,899 (8,692 to 15,415) | 129.0 µs | 0.172 ms | 0.306 ms | 14,370 (13,809 to 15,621) |
| 1 | u8-mqtt, Nagle on | 679 (664 to 704) | 362.6 µs | 41.929 ms | 42.276 ms | 19,289 (18,300 to 20,623) |
| 1 | Opifex | 20,293 (16,698 to 27,670) | 58.5 µs | 0.104 ms | 0.179 ms | 18,476 (17,901 to 19,189) |
| 1 | Opifex, Nagle on | 705 (684 to 708) | 281.3 µs | 41.110 ms | 42.074 ms | 22,218 (22,046 to 22,930) |
| 2 | durable-mqtt | 10,703 (8,418 to 15,330) | 102.2 µs | 0.163 ms | 0.287 ms | 18,930 (18,115 to 19,569) |
| 2 | MQTT.js | 9,211 (8,039 to 14,154) | 110.4 µs | 0.201 ms | 0.394 ms | 30,400 (29,804 to 30,854) |
| 2 | MQTT.js, Nagle on | 625 (608 to 642) | 650.5 µs | 42.947 ms | 43.123 ms | 45,323 (45,055 to 49,143) |
| 2 | Opifex | 10,087 (7,198 to 14,374) | 111.3 µs | 0.212 ms | 0.349 ms | 33,843 (33,213 to 34,280) |
| 2 | Opifex, Nagle on | 640 (629 to 649) | 530.8 µs | 42.331 ms | 42.735 ms | 39,416 (35,897 to 40,999) |

Each client publishes messages of 64 bytes to a topic that it subscribes to. The messages per second and the CPU time come from bursts of 32 messages. The next burst starts when every publish of the last one finished and every message came back. The latencies come from one message at a time. Every cell is a median, the lower of the two middle runs when there are sixteen, and the parentheses hold the lowest and the highest run. The rows with Nagle's algorithm on have three runs and the others sixteen.

The V8 heap sampler gives the last column during further bursts. It covers the whole process: the client, the socket, both directions and the small adapter that gives every client the same interface. It can miss the storage behind byte arrays, so the column does not show the total memory of a client. [Memory limits](memory-limits.md) measures heap and buffers together.

The runs used Node 26.13.0 and Mosquitto 2.0.22 with `set_tcp_nodelay true`, `max_inflight_messages 0` and `max_queued_messages 0`, on a laptop with an i7-7500U, which has two cores. Other programs ran on it, so the speeds spread widely. The script shuffles the order in each round with a fixed seed, because a fixed order can give one client the slow state of the machine every time. [A file](baseline/client-comparison.jsonl) records the 200 runs behind the table.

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

## What the numbers leave out

- The script checks that every message arrives once, in order and with its length. No client lost a message.
- u8-mqtt has no QoS 2. Its `pub` throws a `TypeError` at QoS 0 in this version, so the script calls its internal `_send` method there.
- This client enforces a deadline for each publish and a limit on unfinished ones. MQTT.js and Opifex have neither. [Memory limits](memory-limits.md) shows what happens when the link is slower than the application.
- The package sizes are in [bundle size](bundle-size.md), and the decoders are compared in [the codec comparison](codec-comparison.md).

## Run it

Start a broker and install the packed client with the others in a new directory. The script takes about five minutes with eight runs for each client. The table has sixteen, with `MQTT_TEST_ROUNDS=16`.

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

Each run has its own process, and the script shuffles the order in each round with a fixed seed. The script prints each run as JSON on stderr. [The script](../test/bench/client-comparison.ts)

The table about starting and connecting comes from a second script, which takes less than a minute. Copy it to the same `bench` directory.

```sh
cp test/bench/connection-costs.ts "$work/bench/"
MQTT_PORT=1883 node "$work/bench/connection-costs.ts"
```

Each measurement has its own process and prints one line of JSON. [The script](../test/bench/connection-costs.ts)

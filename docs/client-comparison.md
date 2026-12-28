# Comparison with other MQTT clients

This page compares the speed and memory use of four JavaScript clients over TCP: this one, MQTT.js 5.18.1, u8-mqtt 0.6.7 and Opifex 2.4.7. All of them speak MQTT 5 here. For how the behavior differs from MQTT.js, see [the migration guide](migrate-from-mqttjs.md).

## Results

This client allocated the least memory per message at every QoS and sent the most QoS 0 messages per second. At QoS 1 and QoS 2 its range overlaps with those of MQTT.js and Opifex, so none of the three is clearly faster there.

As installed, the other three clients exchange only about 700 messages per second at QoS 1 and 650 at QoS 2. They leave Nagle's algorithm on. It holds a small packet back until the broker's delayed TCP acknowledgment arrives, which takes about 41 ms on Linux. Each burst here waits for the one before it, so a steady stream would lose less. MQTT.js and u8-mqtt let the application turn the algorithm off. Opifex has no option for it. This client always turns it off. Every other row has it off.

| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Allocated per message |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | mqtt | 40,772 (40,355 to 41,094) | 26.1 µs | 0.067 ms | 0.094 ms | 5,691 B |
| 0 | MQTT.js | 30,576 (29,183 to 31,211) | 34.6 µs | 0.065 ms | 0.148 ms | 10,635 B |
| 0 | MQTT.js as installed | 28,099 (26,153 to 30,477) | 39.3 µs | 0.054 ms | 0.088 ms | 10,691 B |
| 0 | u8-mqtt | 21,330 (16,147 to 21,722) | 56.7 µs | 0.107 ms | 0.219 ms | 8,963 B |
| 0 | u8-mqtt as installed | 30,519 (30,054 to 32,774) | 41.5 µs | 0.105 ms | 0.169 ms | 8,836 B |
| 0 | Opifex | 37,276 (34,957 to 39,411) | 32.5 µs | 0.071 ms | 0.109 ms | 10,932 B |
| 0 | Opifex as installed | 33,388 (33,238 to 38,610) | 38.7 µs | 0.070 ms | 0.164 ms | 11,992 B |
| 1 | mqtt | 23,364 (19,513 to 23,680) | 61.6 µs | 0.081 ms | 0.155 ms | 13,125 B |
| 1 | MQTT.js | 22,967 (20,550 to 24,161) | 50.8 µs | 0.132 ms | 0.226 ms | 16,884 B |
| 1 | MQTT.js as installed | 703 (694 to 710) | 370.7 µs | 41.128 ms | 41.879 ms | 27,936 B |
| 1 | u8-mqtt | 11,642 (11,352 to 13,953) | 99.9 µs | 0.164 ms | 0.438 ms | 13,956 B |
| 1 | u8-mqtt as installed | 684 (678 to 709) | 466.0 µs | 41.964 ms | 42.303 ms | 17,674 B |
| 1 | Opifex | 20,062 (19,137 to 27,044) | 65.5 µs | 0.080 ms | 0.164 ms | 18,391 B |
| 1 | Opifex as installed | 706 (694 to 722) | 322.3 µs | 41.318 ms | 42.027 ms | 22,199 B |
| 2 | mqtt | 14,212 (12,925 to 15,279) | 93.1 µs | 0.154 ms | 0.312 ms | 25,441 B |
| 2 | MQTT.js | 10,541 (10,109 to 13,615) | 105.6 µs | 0.246 ms | 0.419 ms | 29,505 B |
| 2 | MQTT.js as installed | 616 (615 to 647) | 593.1 µs | 42.128 ms | 42.907 ms | 48,421 B |
| 2 | Opifex | 14,006 (11,306 to 14,999) | 98.0 µs | 0.150 ms | 0.278 ms | 33,548 B |
| 2 | Opifex as installed | 645 (640 to 646) | 473.0 µs | 42.476 ms | 43.403 ms | 38,049 B |

Each client publishes messages of 64 bytes to a topic that it subscribes to. The first two result columns come from bursts of 32 messages. The next burst starts when every publish of the last one finished and every message came back. The latencies come from one message at a time. The allocation is sampled over bursts and includes the socket and the receiving side. Every cell is the median of three runs, and the parentheses hold the range of the messages per second.

The runs used Node 26.13.0 and Mosquitto 2.0.22 with `set_tcp_nodelay true`, `max_inflight_messages 0` and `max_queued_messages 0`, on a laptop with an i7-7500U, which has two cores. An earlier run on a busier machine gave medians between 21% lower and 28% higher. In that run Opifex had the highest median at QoS 1 and QoS 2, and this client at QoS 0.

## What the numbers leave out

- The script checks that every message arrives once, in order and with its length. No client lost a message.
- u8-mqtt has no QoS 2. Its `pub` throws a `TypeError` at QoS 0 in this version, so the script calls the method below it.
- This client enforces a deadline for each publish and a limit on unfinished ones. MQTT.js and Opifex have neither. [Memory limits](memory-limits.md) shows what happens when the link is slower than the application.
- The package sizes are in [bundle size](bundle-size.md), and the decoders are compared in [the codec comparison](codec-comparison.md).

## Run it

Start a broker and install the packed client with the others in a new directory. The script takes about two and a half minutes.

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

`MQTT_TEST_ROUNDS` sets the number of runs. Each run has its own process, and every second round goes through the clients in reverse order. [The script](../test/bench/client-comparison.ts)

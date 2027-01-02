# Earlier measurements

The [measurement index](../docs/measurements.md) lists the workloads that the source and CI refer to. This page keeps the other records.

| Work | Record | Scope |
| --- | --- | --- |
| Pinned upstream comparison | [Baseline data](baseline/results.jsonl) and [runner](baseline/measure.mjs) | Initial Node and browser reference workloads |
| Starting in a phone browser | [Time to the first echo](phone-startup.md) | Compilation on first and repeat visits, preparing CONNECT and a Chromium compile hint |
| Portable codec | [Codec measurements](#codec-prototype) | Encoding and decoding a 256-byte payload; three-run medians |
| Four MQTT 5 codecs | [Fixed packets, runner and observations](codec-comparison.md) | Node and Chromium throughput, adapter cost, sampled allocations and retained bytes |
| Application consumption | [Queue comparison](message-stream-comparison.md) | Callback, iterator and Web Streams delivery; queue accounting and ownership |
| Fixed-rate delivery allocation | [Burst profiles](fixed-rate-delivery-allocation.md) | Node and Chromium allocation stacks and separate unprofiled queue age |
| Ready message batches | [Batch comparison](ready-message-batches.md) | Iterator dispatch counts, allocation samples and oldest delivered age |
| Packed ready batches | [Browser network probe](packed-batch-network.md) | Oldest live backlog, control latency, dispatch and cleanup across three engines |
| Native TCP socket delay | [Six paired TLS observations](baseline/native-socket-delay.md) | Installed-artifact comparison of native buffering defaults; five echoes per session |
| WebSocket transport | [WS/WSS comparison](websocket-comparison.md) | TLS, proxy, bufferedAmount admission and close observations |
| WebSocketStream | [Prototype against the browser client](websocket-comparison.md#websocketstream) | Failure outcomes, echo rate and latency, and the bytes sent to a page that takes nothing, in Chromium |
| Receive-limit validation | [8 November observations](baseline/receive-validation-measurements.md) | Individual broker smoke timings, browser delivery and fixture bundle sizes |
| Bounded Node framing | [Individual measurements](baseline/node-framing-measurements.md) and [design](node-framing-experiment.md) | Compact assembly, streaming gate and native reference |
| Node parser occupancy | [Individual observations](baseline/node-framing-occupancy.md) | Native fragment bytes/items and compact assembly capacity; no allocation or timing claim |
| Mixed traffic preview | [Six observations](baseline/mixed-traffic-probe.md) and [method](mixed-traffic-probe.md) | QoS 0 bursts, capacity rejection, ping, subscriptions, delayed echoes and same-process metrics |
| Property decoding | [Three runs before and after](property-decoding.md#measurements) | Node decode throughput for packets with and without properties; no allocation or browser measurement |
| Packet identifier allocator | [Set and bitset observations](baseline/packet-id-allocator.md) | Sparse and nearly full occupancy, five repetitions per variant |

The compact runner now uses the private production decoder described in [TCP packet input](tcp-packet-input.md) and [Node WebSocket packet input](websocket-packet-input.md). Historical prototype runs remain pinned in the measurement record. Decoder-only throughput excludes the input helper, session and native socket.

The [PUBLISH encoding comparison](publish-encoding-measurements.md) records unprofiled Node and Chromium timings, V8 allocation samples, and the isolated codec bundle for the single-frame assembly.

## Will codec comparison

Five paired runs before and after the Will change measured steady echo with no Will configured. They checked 50,000 TCP and 5,000 Chromium echoes per process and QoS. Values are medians, with p99 ranges in parentheses. The observed timing ranges overlap. The broker checks separately registered and observed Will messages on all three transports. [Will checks](../docs/will-message.md)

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

## TCP bursts and delayed consumers

The TCP burst experiment records socket write calls and the effect of first-write submission with a corked tail. The mixed traffic probe checks deliberate capacity refusal, delayed echoes, control traffic, event-loop delay, and post-GC memory against separately installed packages. [TCP and TLS bursts](baseline/tcp-burst.md) · [Mixed traffic method](mixed-traffic-probe.md)

## Connection and acknowledgment results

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

## Single-byte Remaining Length prototype

A temporary installed copy emitted a single byte directly when the variable-byte integer was below 128. Eight wire checks covered all four length widths. Five pairs of 500,000 client-only publishes measured 282,385 (244,752 to 313,746) operations per second with the final package and 289,348 (275,593 to 332,676) with the prototype. Client-only p50 moved from 0.00217 to 0.00205 ms and p99 from 0.01713 to 0.01913 ms. Five pairs of 50,000 TCP echoes measured 22,488 (18,971 to 24,882) per second with the final package and 24,659 (18,662 to 25,508) with the prototype. TCP p99 was 0.231 (0.213 to 0.257) and 0.224 (0.211 to 0.287) ms. The throughput and p99 ranges overlap, and the prototype stayed outside the package. [#178](https://github.com/dvkam/mqtt/issues/178)

## Public transport comparison

On 24 November 2026, the pinned Mosquitto 2.0.22 fixture ran on Linux x64 in a five CPU cloud machine. The compared tarballs contained `1c9fb4e` and `4e56286`. The client ran Node 26.13.0 with V8 14.6.202.34-node.40. Both sides completed 50,000 checked echoes across five runs. The figures below are medians with the ranges in parentheses.

| Revision | Echoes per second | p99 echo latency in ms |
| --- | ---: | ---: |
| `1c9fb4e` | 37,623 (34,503–61,857) | 0.113 (0.097–0.126) |
| `4e56286` | 40,968 (39,152–47,846) | 0.116 (0.098–0.125) |

The difference is smaller than the run variation. A separate 200,000-echo CPU profile of `4e56286` captured 5,369 samples, including 2,328 idle samples. Native `writeBuffer` accounted for 1,646 samples. The largest package function by self samples was `wireCodec.join` with 128, followed by `wireCodec.variable` with 89. Those are candidates for a focused encoder workload. The V8 trace also recorded wrong-map deoptimizations in `encodePacket` and the shared send path. This trace does not show a repeated steady-state cost from those deoptimizations. The profile runs are excluded from the timing table.

## Server Keep Alive comparison

The same machine compared `4e56286` and `5e3ff5a` with 50,000 TCP echoes per run. The first configuration used broker defaults. The second set `max_keepalive 4`. A raw CONNECT probe confirmed that this broker returned Server Keep Alive `4` for CONNECT Keep Alive `0`. Both configurations used the same Mosquitto image. Each of the five pairs completed all echoes.

| Broker configuration | Baseline echoes per second | Candidate echoes per second | Baseline p99 in ms | Candidate p99 in ms |
| --- | ---: | ---: | ---: | ---: |
| Default | 46,024 (39,937–62,536) | 42,917 (37,267–47,905) | 0.084 (0.077–0.093) | 0.089 (0.085–0.109) |
| `max_keepalive 4` | 41,372 (39,587–44,359) | 41,510 (34,634–53,329) | 0.094 (0.080–0.107) | 0.087 (0.074–0.106) |

The pairs varied in both directions. The results do not establish a throughput or p99 change from the override. The echo probe measures steady writes. A separate installed-client check left the connection idle and observed two PINGRESPs from Mosquitto.

## Empty property sections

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

To reproduce the encoder timing, save this as `encode-empty-properties.mjs` in both installed consumer directories. Run `node encode-empty-properties.mjs` in each directory for five pairs, alternating which goes first. For the packed comparison, run the paired echo command from [Packed echo and V8 profiles](../docs/measurements.md#packed-echo-and-v8-profiles) with `MQTT_TEST_ITERATIONS=100000`.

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

## Codec prototype

Run `node test/bench/codec.ts` after building. The corpus is a QoS 0 PUBLISH with a 256-byte payload. Each operation has 1,000 warmup calls and 10,000 measured calls under Node 26.13.0. V8 allocation sampling runs during measurement, including objects collected by GC.

These are medians of three runs. Allocation samples include measurement overhead and are estimates rather than exact allocation counts or peak memory.

| Operation | Prototype operations/s | mqtt-packet 9.0.2 operations/s | Prototype sampled bytes | mqtt-packet sampled bytes |
| --------- | ---------------------- | ------------------------------ | ----------------------- | ------------------------- |
| Encode    | 84,770                 | 152,553                        | 33,897,800              | 23,673,872                |
| Decode    | 113,552                | 64,152                         | 25,561,384              | 51,438,720                |

Encoding is slower and allocates more in this workload. Decoding is faster with fewer sampled bytes. This corpus does not establish a general performance advantage. Keep raw measurements with the local research or CI artifacts when rerunning the benchmark.

The upstream mqtt-packet release checked for this work is v9.0.2. The v10 roadmap remains relevant to a later comparison with a published or pinned implementation. Profile expansion is tracked in #15, broader differential cases in #9, and package extraction in #111. No issue tracks randomized wire inputs. `test/node-decoder-differential.test.ts` covers fixed one-byte substitutions, deletions, insertions and truncations of valid broker packets. The packed client-and-codec test harness reports its browser bundle size in CI.

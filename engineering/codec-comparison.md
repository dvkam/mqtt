# Fixed-wire codec comparison

The public codec in this repository was the only one of the four that rejected a PUBLISH over the configured size limit as soon as its header arrived. It also kept the order of User Properties and copied the input. Opifex kept the order too, but its packet entry expects a complete frame and returns views of that frame. These differences matter if an application reuses a read buffer or a broker sends a large packet in pieces.

## Reproduce the comparison

Run the following commands at the repository root with Node 26.13.0 and the development dependencies installed. The [setup script](codec-comparison/setup.sh) needs Bash, curl, GNU tar and sha256sum. The [runner](codec-comparison/run.mjs) launches one Chromium process through Playwright. It needs no broker.

```sh
pnpm build
pnpm exec playwright install --with-deps chromium
bash engineering/codec-comparison/setup.sh
node engineering/codec-comparison/run.mjs --check
node engineering/codec-comparison/run.mjs > timings.jsonl
node engineering/codec-comparison/run.mjs --retained > retained.jsonl
```

The [fixture](codec-comparison/package-lock.json) pins mqtt-packet 9.0.2, u8-mqtt-packet 0.4.1, esbuild-wasm 0.28.2 and the browser replacements for Node's Buffer, events and process. The script verifies the archive of [Opifex at 025d247](https://github.com/seriousme/opifex/tree/025d247a9397e0dba0625a456db7b8aa50e80069/mqttPacket) and extracts only its packet code. The npm package named opifex belongs to a different project. A separate install keeps these tools and the download out of ordinary CI. The root already uses mqtt-packet. The fixture pins its dependencies separately so that both runtimes get the same versions. [MQTT.js 5.18.1](https://github.com/mqttjs/MQTT.js/blob/v5.18.1/src/lib/client.ts) uses the parser and stream writer of mqtt-packet.

The [fixed bytes and expected packets](../test/experiments/codec-vectors.ts) come from [MQTT 5](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html). The [Vitest tests](../test/codec-comparison.test.ts) exercise the local decoder at every split in CI. The [comparison](codec-comparison/workload.mjs) gives each streaming parser the whole packet and then one byte at a time on a fresh instance. Opifex gets the whole packet only. The runner compares Node and Chromium results before timing anything.

## What the decoders returned

The three streaming parsers gave the same answers under both layouts for all 19 inputs. Both runtimes agreed. "Returned" means the parser produced a packet for an invalid input. "Rejected" includes errors thrown by the library, including the TypeError for AUTH in u8-mqtt-packet. A parser error does not establish that a client sends the right MQTT reason code.

| Input | This codec | mqtt-packet | u8-mqtt-packet | Opifex |
| --- | --- | --- | --- | --- |
| PINGREQ, PINGRESP, compact PUBACK and the two timed publications with binary payloads | Exact | Exact | Exact | Exact |
| DISCONNECT with reason 0x04 and omitted Property Length | Exact | Exact | Exact | Rejected |
| Repeated User Property with an empty first value, with or without a key between the two | Exact | Lost first value | Lost first value | Exact |
| Two Subscription Identifiers in PUBLISH | Both | Both | Last only | Both |
| Non-minimal Remaining Length for 0 and 4 | Rejected | Returned | Returned | Returned |
| Five-byte Remaining Length | Rejected | Rejected | Returned | Rejected |
| Invalid UTF-8 byte in a Topic Name | Rejected | Returned | Returned | Returned |
| NUL in a Topic Name | Rejected | Returned | Returned | Rejected |
| Receive Maximum in PUBLISH or duplicate Payload Format Indicator | Rejected | Returned | Returned | Rejected |
| Subscription Identifier 0 in PUBLISH | Rejected | Returned | Returned | Returned |
| PUBACK with reason 0x84 | Rejected | Rejected | Returned | Rejected |
| AUTH without a reason code | Outside profile | Rejected | Rejected | Rejected |

MQTT 5 sections 1.5.4, 1.5.5 and 2.1.4 govern UTF-8 and Remaining Length. Sections 2.2.2 and 3.3.2.3 define which properties PUBLISH permits and which can repeat. MQTT-3.3.2-18 requires a forwarding server to preserve the order of User Properties. Section 3.4.2.1 lists the PUBACK reasons. Sections 3.14.2 and 3.15.2 define the short DISCONNECT and AUTH inputs. The tables record the version tested. The [current codec](../docs/codec.md#supported-profile) reads AUTH and rejects this input because the method is missing.

The [adapters](codec-comparison/codecs.mjs) use the local packet shape for the fields in these inputs. They preserve byte views and turn grouped properties into pairs without inventing lost data. For `k=""`, `x="a"`, `k="v"`, mqtt-packet and u8-mqtt-packet gave the adapter only `k="v"` and `x="a"`. Encoding those packets again cannot reproduce the original bytes.

The codec entries take bytes without a sender. The comparison therefore applies the same direction check to each adapted packet. Under section 2.1.2 a client sends PINGREQ and a server sends PINGRESP. Only a client sends DISCONNECT 0x04 under section 3.14.2.1. Only a server sends PUBLISH with Subscription Identifiers under MQTT-3.3.4-6. The check tests whether enough information survives decoding to distinguish these cases. It does not test a client session.

## Limits and byte ownership

The PUBLISH with Remaining Length 128 occupies 131 bytes. With `maxPacketBytes: 130`, [PacketDecoder](../src/wireCodec.ts) rejects the three header bytes before it allocates the packet. mqtt-packet and u8-mqtt-packet waited for the rest and returned the complete packet. Their parser calls here have no equivalent size setting. Opifex returned the complete packet with `maxIncomingPacketSize: 130`. An application using these entries needs to enforce its own framing limit.

The test overwrites the input after decoding a QoS 1 PUBLISH. Its payload and Correlation Data behaved alike. The split falls after the Topic Name, so both binary fields lie entirely in the second chunk.

| Decoder | Whole packet | Split packet |
| --- | --- | --- |
| This codec | Both fields kept their values | Both kept their values |
| mqtt-packet | Both changed | Both changed |
| u8-mqtt-packet | Both changed | Both kept their values |
| Opifex | Both changed | No streaming entry tested |

## Throughput and memory

The measurements used Node 26.13.0 and headless Chromium 159.0.8154.6 on Ubuntu 26.04 with an Intel Core i7-7500U. Each run used the built codec at `dc146fb`. The inputs are the following PUBLISH packets.

- A is 131 bytes at QoS 0 with 124 payload bytes.
- B is 17 bytes at QoS 1 with Packet Identifier 7, two bytes of Correlation Data and four payload bytes.
- C is 26 bytes at QoS 0 with the three interleaved User Properties and no payload.

The runner reuses a decoder and a prepared input for each timed case. mqtt-packet receives a Buffer. The others receive a Uint8Array. Split decoding cuts after byte two, inside Remaining Length for A. The adapter runs separately on a previously decoded packet. This codec already returns the target shape. The other adapters convert only the fields in these packets.

For A and B the runner checks each encoder's bytes against the fixed input. Only mqtt-packet offers a stream writer among these entries. Its six writes for A and ten for B concatenate to the same bytes as `generate`. The timed sink counts bytes without joining chunks or writing to a socket. The other three encoders return one byte array. C is left out of the write comparison because two decoded packets have lost a property.

Each case warms up for at least 200 ms and 10,000 operations. Each runtime then runs eight rounds. Every case gets one batch per round, and the order reverses in every second round. The runner checks the clock every 512 operations and stops a batch after at least 75 ms. The two runtimes run one at a time. The measurement held the machine's shared benchmark lock throughout.

The throughput tables show the median of the eight rates in thousands of operations per second. The brackets give the lowest and highest rates. The ranges describe these eight batches only. A dash means that the operation was omitted.

The runner waits until the last timing round before it starts the V8 heap sampler. It samples a separate batch of 10,000 operations, or 100,000 for the adapter, at a 1,024-byte interval with collected objects included. The sampled bytes per operation estimate allocations and can miss the backing stores of byte arrays. The [retained bytes](#bytes-retained-per-publication) include that storage.

Opifex decoded whole packet A fastest in both runtimes. It takes a complete frame and borrows the payload. This codec encoded B into a byte array fastest in both runtimes. In each of these comparisons, even the lowest rate exceeded the other codecs' highest rates. The stream writer does different work because its sink never joins the chunks. These measurements do not predict the rate over a socket.

All six comparisons for A gave a lower median for split decoding. For B and C the split median was higher in five cases. Those were this codec in Node for B and C, mqtt-packet in Chromium for B and C, and u8-mqtt-packet in Chromium for C. In each case the ranges overlap and both orders occurred across the eight rounds. For example, on B in Node this codec handled 25% more split packets than whole packets in the first round and 17% fewer in the third. The timing varies enough to reverse the comparison. These batches give no evidence of a consistent advantage for splitting the input.

### Node throughput

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 421 [347, 553] | 415 [237, 504] | Identity | 863 [646, 1,085] | - |
| A | mqtt-packet | 334 [281, 451] | 294 [204, 389] | 8,797 [5,609, 11,889] | 650 [530, 875] | 1,309 [1,189, 1,852] |
| A | u8-mqtt-packet | 104 [98, 138] | 91 [85, 122] | 7,371 [6,921, 9,362] | 109 [94, 153] | - |
| A | Opifex | 1,780 [1,717, 2,195] | - | 12,258 [11,782, 16,012] | 316 [222, 429] | - |
| B | This codec | 405 [333, 565] | 507 [343, 640] | Identity | 1,406 [1,299, 1,895] | - |
| B | mqtt-packet | 275 [175, 363] | 238 [147, 321] | 8,226 [7,150, 11,414] | 401 [387, 541] | 698 [617, 861] |
| B | u8-mqtt-packet | 38 [36, 75] | 38 [34, 59] | 6,248 [5,956, 8,890] | 65 [43, 87] | - |
| B | Opifex | 1,292 [686, 1,804] | - | 11,210 [9,419, 15,417] | 378 [325, 422] | - |
| C | This codec | 388 [367, 460] | 408 [366, 484] | Identity | - | - |
| C | mqtt-packet | 156 [154, 158] | 146 [145, 149] | 1,152 [1,091, 1,213] | - | - |
| C | u8-mqtt-packet | 35 [31, 46] | 33 [29, 47] | 1,045 [570, 1,199] | - | - |
| C | Opifex | 430 [217, 444] | - | 12,449 [1,942, 12,884] | - | - |

### Chromium throughput

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 675 [616, 942] | 648 [581, 878] | Identity | 1,029 [771, 1,282] | - |
| A | mqtt-packet | 205 [183, 255] | 179 [169, 231] | 12,479 [11,687, 16,698] | 223 [177, 309] | 694 [551, 1,098] |
| A | u8-mqtt-packet | 146 [80, 186] | 119 [113, 154] | 7,702 [6,668, 10,342] | 118 [67, 153] | - |
| A | Opifex | 1,417 [1,096, 1,761] | - | 11,732 [8,492, 16,985] | 295 [221, 394] | - |
| B | This codec | 647 [255, 739] | 576 [405, 806] | Identity | 1,920 [1,439, 2,229] | - |
| B | mqtt-packet | 153 [143, 199] | 160 [158, 185] | 10,476 [7,612, 11,947] | 117 [94, 127] | 257 [116, 278] |
| B | u8-mqtt-packet | 81 [30, 83] | 77 [63, 78] | 6,851 [2,574, 7,475] | 73 [67, 75] | - |
| B | Opifex | 1,065 [687, 1,244] | - | 10,895 [10,207, 11,713] | 287 [243, 297] | - |
| C | This codec | 538 [362, 604] | 537 [203, 587] | Identity | - | - |
| C | mqtt-packet | 79 [33, 86] | 83 [53, 86] | 1,466 [1,249, 1,732] | - | - |
| C | u8-mqtt-packet | 42 [24, 55] | 49 [46, 55] | 1,382 [1,104, 1,543] | - | - |
| C | Opifex | 333 [276, 352] | - | 12,203 [3,277, 12,964] | - | - |

### Node sampled bytes per operation

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 1,407 | 1,923 | Identity | 670 | - |
| A | mqtt-packet | 3,366 | 3,785 | 101 | 2,265 | 1,449 |
| A | u8-mqtt-packet | 2,790 | 3,266 | 102 | 2,098 | - |
| A | Opifex | 851 | - | 102 | 1,985 | - |
| B | This codec | 1,810 | 1,823 | Identity | 711 | - |
| B | mqtt-packet | 4,235 | 4,715 | 102 | 3,171 | 2,398 |
| B | u8-mqtt-packet | 4,503 | 4,531 | 99 | 4,003 | - |
| B | Opifex | 884 | - | 100 | 2,438 | - |
| C | This codec | 1,897 | 2,043 | Identity | - | - |
| C | mqtt-packet | 6,869 | 7,530 | 961 | - | - |
| C | u8-mqtt-packet | 6,043 | 6,062 | 960 | - | - |
| C | Opifex | 1,723 | - | 101 | - | - |

### Chromium sampled bytes per operation

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 808 | 817 | Identity | 343 | - |
| A | mqtt-packet | 1,801 | 2,026 | 52 | 1,975 | 1,087 |
| A | u8-mqtt-packet | 1,435 | 1,698 | 52 | 1,071 | - |
| A | Opifex | 431 | - | 51 | 853 | - |
| B | This codec | 941 | 1,006 | Identity | 357 | - |
| B | mqtt-packet | 2,317 | 2,416 | 52 | 2,950 | 1,738 |
| B | u8-mqtt-packet | 2,308 | 2,320 | 52 | 2,074 | - |
| B | Opifex | 472 | - | 52 | 1,202 | - |
| C | This codec | 1,007 | 1,119 | Identity | - | - |
| C | mqtt-packet | 4,880 | 4,988 | 499 | - | - |
| C | u8-mqtt-packet | 2,895 | 2,968 | 498 | - | - |
| C | Opifex | 917 | - | 52 | - | - |

### Bytes retained per publication

A separate run held 8,192 adapted results at once. Each decode received a fresh input. After warming up, the runner collected garbage and measured the V8 heap plus backing storage before and after the batch. It divided the change by 8,192. This includes the array of results and any input storage they keep alive. It excludes socket buffers and application queues. The numbers for C represent different amounts of information because two decoders discarded one property.

| Codec | Node A | Node B | Node C | Chromium A | Chromium B | Chromium C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| This codec | 402 | 434 | 673 | 282 | 245 | 362 |
| mqtt-packet | 356 | 355 | 624 | 300 | 247 | 324 |
| u8-mqtt-packet | 451 | 433 | 533 | 303 | 248 | 349 |
| Opifex | 444 | 433 | 633 | 299 | 245 | 382 |

The [observations](codec-comparison/results.jsonl) include the decode outcomes, the operation count and elapsed milliseconds for each of the eight batches and the before and after readings for each retention measurement. These runs exclude transport, session and broker work.

## Earlier comparison with a parser overlay

This run used Node 26.13.0 and eight fixed MQTT 5 inputs. Each streaming decoder received one whole packet and then the same bytes one at a time on a fresh instance. Both layouts produced the same outcome in all 40 streaming pairs. Opifex used its contiguous packet entry and ran once per input. The 88 observations record decode behavior. The earlier run did not measure throughput, allocations or browser size.

The references are published mqtt-packet 9.0.2, that release with only `parser.js` replaced by the file at upstream commit `dd17095bbe52ac28bc96c831e69b0db4371da5a5`, published u8-mqtt-packet 0.4.1 and Opifex at `025d247a9397e0dba0625a456db7b8aa50e80069`. The parser overlay isolates the source changes from dependency changes. [mqtt-packet source](https://github.com/mqttjs/mqtt-packet/blob/dd17095bbe52ac28bc96c831e69b0db4371da5a5/parser.js) · [u8-mqtt-packet source](https://github.com/shanewholloway/js-u8-mqtt-packet) · [Opifex source](https://github.com/seriousme/opifex/tree/025d247a9397e0dba0625a456db7b8aa50e80069/mqttPacket)

| Input | Portable | Fork Node framer | mqtt-packet 9.0.2 | Upstream parser overlay | u8-mqtt-packet 0.4.1 | Opifex |
| --- | --- | --- | --- | --- | --- | --- |
| Canonical zero, PINGRESP | Accept | Accept | Accept | Accept | Accept | Accept |
| Canonical 128, PUBLISH | Accept | Accept | Accept | Accept | Accept | Accept |
| Zero in two bytes | Reject | Reject | Accept | Accept | Accept | Accept |
| Four in three bytes | Reject | Reject | Accept | Accept | Accept | Accept |
| Zero in five bytes | Reject | Reject | Reject | Reject | Accept | Reject |
| AUTH with omitted reason | Outside profile | Parser error | Parser error | Success reason 0 | Runtime TypeError | Packet too short |
| PUBLISH with repeated key and empty first value | Keeps both, ordered pairs | Drops the empty value | Drops the empty value | Keeps both, grouped by key | Drops the empty value | Keeps both, ordered pairs |
| Same properties with another key between them | Preserves the sequence | Drops the empty value | Drops the empty value | Keeps all values, grouped by key | Drops the empty value | Preserves the sequence |

The length inputs use `d0 00`, `30 80 01` followed by the topic and property bytes `00 01 61 00` and 124 zero payload bytes, `d0 80 00`, `30 84 80 00 00 01 61 00`, and `d0 80 80 80 80 00`. MQTT 5 limits Variable Byte Integers to four bytes and requires the shortest representation. The old Node framer accepted both short non-minimal encodings. The new guard detects a redundant zero terminal digit before allocating the compact remainder. [MQTT 5 sections 1.5.5 and 2.1.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

The AUTH input is `f0 00`. The success reason may be omitted at the packet level. Sections 3.15.2.2.2 and 4.12 require an Authentication Method in the exchange. The User Property input is `30 11 00 01 61 0d 26 00 01 6b 00 00 26 00 01 6b 00 01 76`. The interleaved case uses `30 18 00 01 61 14 26 00 01 6b 00 00 26 00 01 78 00 01 61 26 00 01 6b 00 01 76`. The upstream parser overlay keeps the empty value but groups the two `k` values together, losing their position relative to `x`. [MQTT 5 sections 3.3.2.3.7 and 3.15.2.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

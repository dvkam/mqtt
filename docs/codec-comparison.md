# Fixed-wire codec comparison

The public codec in this repository was the only one of the four that rejected a PUBLISH over the configured size limit as soon as its header arrived. It also kept the order of User Properties and copied the input. Opifex kept the order too, but its packet entry expects a complete frame and returns views of that frame. These differences matter if an application reuses a read buffer or a broker sends a large packet in pieces.

## Reproduce the comparison

Run the following commands at the repository root with Node 26.13.0 and the development dependencies installed. The [setup script](codec-comparison/setup.sh) needs Bash, curl, GNU tar and sha256sum. The [runner](codec-comparison/run.mjs) launches one Chromium process through Playwright. It needs no broker.

```sh
pnpm build
pnpm exec playwright install --with-deps chromium
bash docs/codec-comparison/setup.sh
node docs/codec-comparison/run.mjs --check
node docs/codec-comparison/run.mjs > timings.jsonl
node docs/codec-comparison/run.mjs --retained > retained.jsonl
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

MQTT 5 sections 1.5.4, 1.5.5 and 2.1.4 govern UTF-8 and Remaining Length. Sections 2.2.2 and 3.3.2.3 define which properties PUBLISH permits and which can repeat. MQTT-3.3.2-18 requires a forwarding server to preserve the order of User Properties. Section 3.4.2.1 lists the PUBACK reasons. Sections 3.14.2 and 3.15.2 allow the short DISCONNECT and AUTH inputs. Enhanced authentication stays outside the [public codec profile](codec.md#supported-profile).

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

Each cell gives thousands of operations per second and sampled bytes per operation. The rate uses the median elapsed time of five batches after 5,000 warm-up operations. Each batch has 10,000 operations, or 100,000 for the adapter. A separate batch uses the V8 heap sampler at a 1,024-byte interval with collected objects included. Sampling estimates allocations and can miss the backing stores of byte arrays. Small timing differences can change between runs. A dash means that the operation was omitted.

### Node

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 332 / 1,440 | 358 / 1,459 | Identity | 608 / 349 | - |
| A | mqtt-packet | 144 / 2,800 | 282 / 3,222 | 24,064 / 100 | 531 / 2,142 | 969 / 1,388 |
| A | u8-mqtt-packet | 94 / 2,825 | 84 / 3,218 | 7,095 / 100 | 93 / 2,078 | - |
| A | Opifex | 1,317 / 736 | - | 12,548 / 100 | 249 / 1,389 | - |
| B | This codec | 771 / 1,664 | 643 / 1,801 | Identity | 870 / 403 | - |
| B | mqtt-packet | 298 / 3,914 | 264 / 4,645 | 11,355 / 100 | 333 / 3,096 | 327 / 2,341 |
| B | u8-mqtt-packet | 55 / 4,487 | 48 / 4,562 | 7,102 / 102 | 71 / 4,011 | - |
| B | Opifex | 1,353 / 783 | - | 15,971 / 101 | 397 / 1,994 | - |
| C | This codec | 429 / 1,833 | 329 / 1,967 | Identity | - | - |
| C | mqtt-packet | 144 / 6,695 | 152 / 7,050 | 1,259 / 965 | - | - |
| C | u8-mqtt-packet | 47 / 6,036 | 44 / 6,116 | 1,179 / 957 | - | - |
| C | Opifex | 281 / 1,680 | - | 11,301 / 100 | - | - |

### Chromium

| Packet | Codec | Whole decode | Split decode | Adapter | Encode | Stream write |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | This codec | 621 / 783 | 578 / 800 | Identity | 1,111 / 187 | - |
| A | mqtt-packet | 265 / 1,662 | 235 / 1,884 | 28,571 / 50 | 216 / 1,926 | 746 / 1,046 |
| A | u8-mqtt-packet | 117 / 1,424 | 151 / 1,691 | 10,204 / 52 | 131 / 1,065 | - |
| A | Opifex | 1,389 / 393 | - | 11,905 / 52 | 294 / 734 | - |
| B | This codec | 581 / 928 | 588 / 1,015 | Identity | 1,449 / 224 | - |
| B | mqtt-packet | 151 / 2,379 | 135 / 2,520 | 8,772 / 51 | 163 / 2,939 | 377 / 1,726 |
| B | u8-mqtt-packet | 80 / 2,336 | 73 / 2,333 | 8,264 / 52 | 88 / 2,088 | - |
| B | Opifex | 1,587 / 429 | - | 13,699 / 52 | 296 / 1,040 | - |
| C | This codec | 552 / 1,017 | 559 / 1,097 | Identity | - | - |
| C | mqtt-packet | 85 / 4,800 | 87 / 4,887 | 1,656 / 497 | - | - |
| C | u8-mqtt-packet | 47 / 2,930 | 48 / 2,912 | 1,490 / 498 | - | - |
| C | Opifex | 256 / 931 | - | 16,393 / 51 | - | - |

In both runtimes Opifex decoded whole packets A and B fastest. It works on a complete frame and borrows the payload. This codec decoded C fastest and kept all three User Properties. It also produced the most complete byte arrays per second for A and B. The stream writer does different work because its sink never joins the chunks. These results do not predict the rate over a socket.

### Bytes retained per publication

A separate run held 8,192 adapted results at once. Each decode received a fresh input. After warming up, the runner collected garbage and measured the V8 heap plus backing storage before and after the batch. It divided the change by 8,192. This includes the array of results and any input storage they keep alive. It excludes socket buffers and application queues. The numbers for C represent different amounts of information because two decoders discarded one property.

| Codec | Node A | Node B | Node C | Chromium A | Chromium B | Chromium C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| This codec | 395 | 434 | 674 | 282 | 245 | 362 |
| mqtt-packet | 353 | 349 | 624 | 300 | 247 | 324 |
| u8-mqtt-packet | 451 | 433 | 532 | 303 | 248 | 349 |
| Opifex | 439 | 433 | 632 | 299 | 245 | 382 |

The [observations](codec-comparison/results.jsonl) include the decode outcomes, the elapsed time in milliseconds for each of the five batches and the two memory readings per batch. These runs exclude transport, session and broker work.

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

The AUTH input is `f0 00`. The success reason may be omitted at the packet level. The preview has no enhanced-authentication exchange, so accepting this wire shape alone would not support that feature. The User Property input is `30 11 00 01 61 0d 26 00 01 6b 00 00 26 00 01 6b 00 01 76`. The interleaved case uses `30 18 00 01 61 14 26 00 01 6b 00 00 26 00 01 78 00 01 61 26 00 01 6b 00 01 76`. The upstream parser overlay keeps the empty value but groups the two `k` values together, losing their position relative to `x`. [MQTT 5 sections 3.3.2.3.7 and 3.15.2.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

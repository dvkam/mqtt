# Performance gate

The `packed-consumer` job runs [the gate](../test/bench/performance-gate.ts) against Mosquitto after the build. It fails when the client gets clearly slower, allocates more or loses a message. The job summary has the table with every result and limit.

## Why a bare socket

The speed of a CI machine changes from run to run, so a limit in messages per second would fail for the wrong reason. The gate therefore compares the client with a bare socket. The socket program is the least code that exchanges the same MQTT packets. It has no validation, no deadlines and no error handling. It does keep the broker's limit of unacknowledged QoS 1 publications, as the client does, and sends the rest of a burst when acknowledgments arrive.

The client and the socket take turns in one process and use the same broker. Each pair sends 8,000 messages of 64 bytes in bursts of 32, the default limit of unfinished publications, and waits for every echo. It then sends 1,000 messages one at a time to measure the echo latency. The gate divides the client's result by the socket's result for each pair and takes the median of seven pairs. One more pair runs first to warm up the code and does not count.

## Delivery comes first

Every payload carries its number. A run fails when a message that `publish()` accepted does not arrive, arrives twice, arrives out of order or has another length. It also fails when a message arrives that the run did not publish. A rejected publication fails the run too, because the bursts stay within the client's limit.

A client that drops messages can look fast. In each run the gate also measures a client that reports success for every second message without sending it. It also measures a client that skips the first message and sends an unknown one instead, so that the number of deliveries stays right. The gate stops with an error if it accepts either of them.

## Limits

| QoS | Measurement | Local result | Limit |
| --- | --- | ---: | ---: |
| 0 | Messages per second, client divided by socket | 0.74 to 0.89 | at least 0.50 |
| 1 | Messages per second, client divided by socket | 0.81 to 1.11 | at least 0.65 |
| 0 | p99 echo latency, client divided by socket | 0.98 to 1.62 | at most 4.00 |
| 1 | p99 echo latency, client divided by socket | 0.96 to 1.56 | at most 4.00 |
| 0 | Sampled bytes per echo | 4,572 to 4,811 | at most 5,300 |
| 1 | Sampled bytes per echo | 11,728 to 11,959 | at most 13,150 |
| 0 | Sampled bytes per publish | 1,738 to 1,771 | at most 1,850 |
| 1 | Sampled bytes per publish | 5,134 to 5,146 | at most 5,320 |
| 2 | Sampled bytes per publish | 11,165 to 11,216 | at most 11,600 |

The throughput ratios come from fifteen local runs at QoS 0 and from eight at QoS 1, all eight with the final socket program. The latency ratios come from seven runs. These runs used the client at 2f85800. The bytes come from three runs after [two changes that allocate fewer objects](measurements.md#fewer-objects-per-publish), and the limits for them went down with the results. All runs were on an Intel i7-7500U with two cores, Node 26.13.0 and Mosquitto 2.0.22. The messages per second of the client ranged from 30,490 to 46,183 at QoS 0 over these runs, a factor of 1.5. The median ratio changed by a factor of 1.2.

At QoS 1 the client keeps up with the socket because it joins the packets of a burst into fewer writes.

The time limits are wide. The gate failed a client that waited an extra 25 microseconds in each `publish()`, which about halves the QoS 0 throughput. It misses a change of a few percent. The byte limits are narrow, because sampled allocation hardly varies. The gate failed a client that allocated about 200 bytes more in each `publish()`. The bytes per publish come from [the QoS 0 loop](../test/bench/packed-qos0.ts) and [the QoS 1 and QoS 2 loop](../test/bench/packed-qos1-qos2.ts), which write to memory instead of a broker. The bytes per echo include the socket and the receiving side. For smaller changes use the paired comparisons in [the measurement records](measurements.md#packed-echo-and-v8-profiles).

## Run it

Start a broker with `set_tcp_nodelay true`. Without it, Nagle's algorithm delays the second of two small packets and hides the cost of the client.

```sh
pnpm build
MQTT_PORT=18883 node test/bench/performance-gate.ts
```

`MQTT_GATE_PAIRS` sets the number of pairs. A run with seven pairs takes about 20 seconds.

## Change a limit

If a change needs more time or memory, give the old and the new result in the pull request and explain why the client needs it. Then change the limit in the script and in the table above. A new Node version can change the sampled bytes without a change of the client. Measure the same commit with both versions before you raise a limit for that reason.

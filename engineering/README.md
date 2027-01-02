# Engineering notes

These notes are for people who change this package. They record decisions, experiments and the details of the code and its tests. If you use the package, start with the [README](../README.md) and the guides in [docs](../docs).

A note describes the code at the time it was written. If a guide says something else, the guide is right.

## Decisions and structure

- [Design decisions](design-decisions.md): choices about the public API and the package layout, with the options weighed
- [Base decision and extraction check](base-decision.md): why this repository continues an existing fork
- [Transport and session ownership](transport-ownership.md): which module owns each resource
- [Transport core](transport-core.md): the code between a byte transport and the session
- [The session state and its store](session-store.md): what a store has to do and when the client waits for it
- [Implementation notes for the guides](guide-notes.md): details, tests and models behind the guides
- [Dependency audit](dependency-audit.md): what reaches an application and how CI installs the tools
- [Baseline for the Node 26 migration](toolchain-baseline.md): toolchain measurements and the browser minimums
- [Test fixture layout](test-fixture-layout.md): where test code lives

## Received packets

- [TCP packet admission](tcp-packet-input.md): how the client checks incoming packets over TCP
- [Node WebSocket packet input](websocket-packet-input.md): message and packet limits over WebSocket
- [Property decoding](property-decoding.md): how packets are checked while they are read, and every error message

## Browsers

- [Page lifecycle checks](page-lifecycle-checks.md): what each browser did when a page was hidden, frozen or restored
- [Time to the first echo on a phone](phone-startup.md): first and repeat visits, CONNECT and the Chromium compile hint
- [WebSocket comparison](websocket-comparison.md): TLS and proxy checks in Node and browsers, and WebSocketStream

## Experiments and measurements

[Measurement records](../docs/measurements.md) lists the workloads that the source and CI refer to.

- [Earlier measurements](measurement-history.md): an index of the older records, and results without a page of their own
- [Bounded Node decoding experiment](node-framing-experiment.md): why Node input uses compact assembly
- [Node framing measurements](baseline/node-framing-measurements.md)
- [Node framing occupancy observations](baseline/node-framing-occupancy.md)
- [Fixed-wire codec comparison](codec-comparison.md)
- [PUBLISH encoding allocation and throughput](publish-encoding-measurements.md)
- [Mixed traffic preview probe](mixed-traffic-probe.md)
- [Mixed traffic observations](baseline/mixed-traffic-probe.md)
- [TCP burst writes](baseline/tcp-burst.md)
- [Native socket delay experiment](baseline/native-socket-delay.md)
- [Packet identifier allocator comparison](baseline/packet-id-allocator.md)
- [Receive-limit validation observations](baseline/receive-validation-measurements.md)
- [Bounded message consumption experiment](message-stream-comparison.md)
- [Fixed-rate message delivery allocations](fixed-rate-delivery-allocation.md)
- [Ready message batches](ready-message-batches.md)
- [Ready batches on the packed browser client](packed-batch-network.md)

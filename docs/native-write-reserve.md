# Native write admission and control reserve

The supported TCP, Node WS/WSS and browser clients reserve part of their observed native write budget for control packets. Publications can use `maxBufferedBytes - reservedControlBytes`; controls can use the full budget. The check subtracts the bytes already queued from the allowance. By default a publication that exceeds the remaining allowance rejects before the native send. A publication with [`wait: true`](outgoing-admission.md#waiting-for-the-transport) waits for room. Control packets never wait for the budget.

| Option               | Default                                                       | Accepted values                          |
| -------------------- | ------------------------------------------------------------- | ---------------------------------------- |
| maxBufferedBytes     | 1 MiB                                                         | Positive safe integer                    |
| reservedControlBytes | Smaller of 128 KiB and one quarter of the total, rounded down | Safe integer from zero through the total |

Settings are validated and captured before acquiring a socket. Later mutation of the original options does not change the active budget. Set the reserve to zero to use the full budget for publications. A reserve equal to the total excludes nonempty publication writes. Very small totals can have zero default reserve and may not fit an MQTT CONNECT.

At the standard defaults, a publication's native charge can be at most 896 KiB. The separate 1 MiB outstanding-publication allowance does not guarantee that a publication fits the native budget. Larger workloads must configure both limits where necessary.

## Accounting units

| Adapter | Observed queue        | Charge for a new application send                                |
| ------- | --------------------- | ---------------------------------------------------------------- |
| TCP and TLS | Socket writableLength | Complete generated MQTT packet bytes                             |
| Node ws | bufferedAmount        | Generated MQTT packet plus its masked WebSocket frame header     |
| Browser | Native bufferedAmount | Encoded MQTT message payload bytes, matching the browser counter |

Every adapter adds the packets of the current turn that still [wait to be joined](../engineering/design-decisions.md#several-packets-in-one-websocket-message) to the queue it observes. The Node ws adapter counts one frame header for them.

The pinned Node ws path sends uncompressed Buffer messages in one masked frame. Its header is six bytes below 126 payload bytes, eight below 65,536, and fourteen otherwise. The check includes that header for both publications and controls. Browser counters exclude WebSocket framing, so browser accounting intentionally uses different units.

These checks bound the admission projection at the time of the call. Automatic WebSocket close/pong frames, TLS records, kernel buffers, receive allocation, application references and later native activity are outside the policy. A call with `wait: true` checks the native allowance with the full topic before packet encoding. Packet encoding can allocate temporary bytes. The final check uses the encoded frame before the native send. Invalid or negative live counters reject admission.

## Ordering and outcomes

Reserved capacity means admission room, not control priority or latency. A control packet cannot overtake queued data or a partial native write. Other controls can consume the reserve. A control larger than the remaining space ends the session with `ERR_MQTT_TRANSPORT`, because the connection cannot take what the protocol needs next. A native publication budget refusal rejects with `ERR_MQTT_CAPACITY` and leaves the session usable when the adapter can establish that it refused the exact attempt before submission. A refused QoS 1 publication releases its identifier, broker quota and publication budget without waiting for PUBACK. A prior terminal failure still takes precedence.

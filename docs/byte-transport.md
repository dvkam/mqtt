# Byte transport

Write a byte transport when your bytes travel over something other than TCP or a WebSocket. `createTransportClient` from `durable-mqtt` or `durable-mqtt/portable` runs the MQTT client over it. [Using a custom transport](recipes/using-custom-transports.md) has a complete example. [Transport core](../engineering/transport-core.md) describes the code behind it, for contributors.

## Contract

A transport has a `name`, an optional `supportsSharedSubscriptions` that defaults to true, and an `open(inbound, context)` function. When `supportsSharedSubscriptions` is false, the session refuses a `$share/` filter before it writes anything. An optional `supportsPassword`, also true by default, says whether CONNECT carries the `password` option. When it is true, the client validates and copies the password before `open` runs. A string is sent as its UTF-8 bytes.

- The client creates the read side, `ByteInbound`, before it calls `open`. The transport calls `bytes(chunk)` for received bytes, `end(reason)` when the peer finished or the connection closed, and `fail(error)` when the transport broke.
- `context.signal` aborts when the client gives up on the attempt. The opener then releases its connection and rejects. An opener that awaits before it listens to the signal must check `signal.aborted` after each await, because an abort that already happened fires no event. It also aborts when `connectTimeoutMs` passed, so an opener needs no timer of its own. `context.timeoutMs` is the operation timeout, for a transport whose graceful close waits for the peer. `context.maxPacketBytes` is the validated MQTT packet limit. The built-in WebSocket adapters use it to set their default message limit, and a custom adapter can use it to size its own receive limit.
- `open` resolves with a write-only `ByteWriter`: `bufferedBytes`, an optional `frameOverhead(length)`, `write(chunk)` and `close(force)`. `write` takes the chunk before it returns, keeps the call order and rejects once the writer is closed. A writer may keep a chunk until the turn ends to join it with others, as the built-in ones do. `bufferedBytes` counts it meanwhile, and every `close`, also a forced one, hands it to the native layer first. The last PUBACK can be among these chunks. The client starts a write without waiting for the one before it. After a write that fails, the ones that follow must reject too, because the broker must not get a packet without the packets before it. A browser `WebSocket.send()` on a closing socket drops the data silently, so a browser writer has to check the state itself.

Only an end, a failure or fatal input during the open is kept for the session. A valid packet that arrives before the session listens is dropped. A broker sends nothing before CONNECT, and the session writes CONNECT after it listens.

`close(true)` must release the connection promptly and settle pending writes. The client sets no deadline for a graceful close. If the peer has to answer the close, force it yourself after `context.timeoutMs`, as the built-in WebSocket client for Node does.

## Join writes

Return `withJoinedWrites(writer)` from `open` when each write needs an expensive native call or a frame of its own. Import the function from the same entry as `createTransportClient`. The [React Native transport](recipes/react-native.md#add-the-transport) uses it to send a burst in fewer calls. A stream that already collects writes can usually skip the extra copy. The built-in TCP and WebSocket clients already join writes.

Wrap a fresh writer once per connection and use only the returned writer. The peer must accept several MQTT packets in one write. Each chunk can be a packet or a group of acknowledgments. The helper normally sends the first chunk directly. After a burst it can hold the first chunk of the next turn too.

The helper combines up to eight chunks into one `Uint8Array` of at most 16 KiB. It sends a full group immediately and the last partial group at the end of the turn. A chunk over 8,192 bytes leaves immediately because two such chunks cannot fit together. It takes any waiting chunks with it if they fit. Otherwise they go first. A lone chunk goes through without a copy.

The wrapper counts the waiting bytes in `bufferedBytes`. If the transport has `frameOverhead`, it counts one frame for the waiting group and the client budgets a separate frame for the next chunk. The two charges must cover the overhead of sending them together. For example, two small masked WebSocket frames cost 6 bytes each and their combined frame can cost 8. The check can refuse a write near the limit even if the combined frame would fit.

The wrapper hands waiting bytes to the writer before either kind of close. The writes in a group share its promise. If the writer throws or rejects, the group and subsequent writes reject. When a native call throws, let it throw synchronously so the wrapper can stop the next group immediately. A writer that learns of a failure later must itself stop and reject the writes that follow, including any it already accepted.

If the writer provides `onDrain`, the wrapper also wakes listeners when a write succeeds. A listener that throws during this notification leaves the write successful. The other listeners still run and the error surfaces in a separate microtask.

## What the client does for you

For one connection attempt the client does the following:

- It validates the options before it opens anything.
- It splits the received bytes into packets and checks them.
- It applies the write budget: `bufferedBytes`, the length of the packet and its `frameOverhead` together must fit before a write. A refused publication rejects with `ERR_MQTT_CAPACITY` and leaves the session usable. A refused control packet ends the session with `ERR_MQTT_TRANSPORT`. The message is `<name> write budget exceeded` for both, with the `name` of the transport.
- A [reconnecting client](reconnect.md#retries) reads the error that the transport passes to `fail`. It stops on a `RangeError`, because Node reports an invalid option that way. A transport that limits the size of received messages, such as one over `ws`, should therefore pass `new MqttError('ERR_MQTT_RECEIVE_LIMIT', message, { cause })` when a message is too large. The client then retries.
- It handles the caller's abort signal and force-closes the writer after a remote end, a transport failure, rejected input or an abort. It starts one forced close per writer and shares its settlement with session shutdown. It removes the signal listener when a forced close starts or a graceful close settles. A transport failure can escalate a graceful close.
- If the open rejects, it reports the first failure the transport delivered to `inbound`, and otherwise the rejection.

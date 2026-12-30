import type { ByteWriter } from './byteTransport.js';
import { joinWrites } from './joinedWrites.js';
import { MqttError } from './mqttError.js';
import { rejected } from './util/rejected.js';

/**
 * Combine a burst of writes before crossing an expensive native boundary. Wrap a fresh writer once per open.
 * It must accept several MQTT packets per write. Framing a group must cost no more than framing its parts separately.
 */
export function withJoinedWrites(writer: ByteWriter): ByteWriter {
  let closed = false;
  let failure: { reason: unknown } | undefined;
  const overhead = writer.frameOverhead?.bind(writer);
  const listen = writer.onDrain?.bind(writer);
  const listeners = new Set<() => void>();

  // The number of native calls matters here, so do not split off an early group as the browser does.
  const writes = joinWrites<Uint8Array<ArrayBuffer>>(
    async (chunk) => {
      if (failure) throw failure.reason;
      try {
        // A synchronous throw must reject the whole group, even when a microtask or close triggered the flush.
        await writer.write(chunk);
      } catch (reason) {
        failure ??= { reason };
        throw reason;
      }
      // A synchronous writer can consume the whole group without ever raising its own drain event.
      for (const wake of listeners) wake();
    },
    (chunks, size) => {
      const joined = new Uint8Array(size);
      let offset = 0;
      for (const chunk of chunks) {
        joined.set(chunk, offset);
        offset += chunk.length;
      }
      return joined;
    },
  );

  return {
    get bufferedBytes() {
      const buffered = writer.bufferedBytes;
      const held = writes.waitingBytes();
      if (held === 0 || !Number.isSafeInteger(buffered) || buffered < 0) return buffered;
      return buffered + held + (overhead?.(held) ?? 0);
    },
    frameOverhead: overhead,
    onDrain:
      listen === undefined
        ? undefined
        : (wake) => {
            const remove = listen(wake);
            listeners.add(wake);
            return () => {
              listeners.delete(wake);
              remove();
            };
          },
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method replaces the group's shared promise and costs about 49 bytes per chunk (docs/measurements.md#forwarded-and-async-promises).
    write(chunk) {
      if (failure) return rejected(failure.reason);
      if (closed) return rejected(new MqttError('ERR_MQTT_TRANSPORT', 'The writer is closed'));
      return writes.write(chunk);
    },
    async close(force) {
      // Prevent a reentrant write while flushing the last PUBACK, including on a forced close.
      closed = true;
      writes.flush();
      return writer.close(force);
    },
  };
}
